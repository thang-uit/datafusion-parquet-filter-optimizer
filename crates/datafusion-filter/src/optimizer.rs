//! A late physical optimization rule using the upstream Parquet reader unchanged.

use crate::join_statistics::{collect_join_estimates, scan_identity};
use crate::probe::{ProbeBudget, probe};
use datafusion::{
    common::{
        Result,
        config::ConfigOptions,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    physical_expr::{
        PhysicalExpr,
        expressions::{
            BinaryExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr,
            IsNullExpr, Literal, NotExpr,
        },
        utils::collect_columns,
    },
    physical_optimizer::{
        PhysicalOptimizerRule, filter_pushdown::FilterPushdown,
        projection_pushdown::ProjectionPushdown,
    },
    physical_plan::{ExecutionPlan, filter::FilterExec},
};
use datafusion_datasource::{file::FileSource, source::DataSourceExec};
use datafusion_datasource_parquet::source::ParquetSource;
use filter_cost::dynamic::{JoinFilterEstimate, choose_join_filter};
use filter_cost::{CostParameters, Decision, ScanFeatures, choose, filter_batch_rows};
use serde::Serialize;
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Instant,
};

pub type DecisionLog = Arc<Mutex<Vec<ScanDecision>>>;

#[derive(Debug, Clone, Serialize)]
pub struct ScanDecision {
    pub files: Vec<String>,
    pub predicate: String,
    pub decision: Decision,
    pub features: Option<ScanFeatures>,
    pub join_estimate: Option<JoinFilterEstimate>,
    pub selection_ms: f64,
}

#[derive(Debug)]
pub struct FilterOptimizer {
    pub parameters: CostParameters,
    pub budget: ProbeBudget,
    pub decisions: DecisionLog,
}

impl FilterOptimizer {
    pub fn new(parameters: CostParameters, decisions: DecisionLog) -> Self {
        Self {
            parameters,
            decisions,
            budget: ProbeBudget::default(),
        }
    }
}

/// Only sample expression nodes whose evaluation has no side effects. Root
/// dynamic join filters use the separate statistics route below. Unknown
/// functions and nested dynamic expressions keep upstream behavior.
fn supported(expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    let mut supported = true;
    expr.apply(|e| {
        if e.is::<DynamicFilterPhysicalExpr>() {
            return Ok(TreeNodeRecursion::Jump);
        }
        if !(e.is::<BinaryExpr>()
            || e.is::<Column>()
            || e.is::<Literal>()
            || e.is::<CastExpr>()
            || e.is::<InListExpr>()
            || e.is::<IsNullExpr>()
            || e.is::<IsNotNullExpr>()
            || e.is::<NotExpr>())
        {
            supported = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(supported)
}

impl PhysicalOptimizerRule for FilterOptimizer {
    fn name(&self) -> &str {
        "cost_based_parquet_filter"
    }
    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config_options: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = crate::batch::resize_batches(plan, &self.parameters)?;
        let join_estimates = collect_join_estimates(&plan)?;
        let mut enabled_static = false;
        let mut scan_retention = std::collections::HashMap::new();
        let plan = plan
            .transform_up(|node| {
                if let Some(filter) = node.downcast_ref::<FilterExec>() {
                    if let Some(&keep) = scan_retention.get(&scan_identity(filter.input())) {
                        let width = filter
                            .schema()
                            .fields()
                            .iter()
                            .map(|f| f.data_type().primitive_width().unwrap_or(32))
                            .sum();
                        if let Some(rows) = filter_batch_rows(width, keep, &self.parameters) {
                            return Ok(Transformed::yes(Arc::new(
                                filter.with_batch_size(rows.max(filter.batch_size()))?,
                            )
                                as Arc<dyn ExecutionPlan>));
                        }
                    }
                    return Ok(Transformed::no(node));
                }
                let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                    return Ok(Transformed::no(node));
                };
                let Some((config, source)) = scan.downcast_to_file_source::<ParquetSource>() else {
                    return Ok(Transformed::no(node));
                };
                let Some(predicate) = source.filter() else {
                    return Ok(Transformed::no(node));
                };
                // Never turn OFF an exact filter after upstream removed its residual.
                // This extension starts with upstream pushdown=false and only enables
                // an additional early filter. Only upstream's exact-filter
                // propagation may subsequently remove a redundant residual.
                if source.exact_filter().is_some()
                    || config.limit.is_some()
                    || config.object_store_url
                        != datafusion::execution::object_store::ObjectStoreUrl::local_filesystem()
                    || (!supported(&predicate)? && !predicate.is::<DynamicFilterPhysicalExpr>())
                {
                    return Ok(Transformed::no(node));
                }
                let started = Instant::now();
                let files: Vec<PathBuf> = config
                    .file_groups
                    .iter()
                    .flat_map(|g| g.iter())
                    .map(|f| PathBuf::from("/").join(f.object_meta.location.as_ref()))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let projected = source
                    .projection()
                    .map(|p| p.column_indices())
                    .unwrap_or_default();
                // Consult already available statistics before opening files again.
                // An inexact small estimate is sufficient to KEEP the upstream plan,
                // but is never used to drop data or assert a predicate is satisfied.
                let cached_small = config
                    .statistics()
                    .num_rows
                    .get_value()
                    .is_some_and(|n| (*n as u64) < self.parameters.minimum_rows);
                let filter_columns: BTreeSet<usize> = collect_columns(&predicate)
                    .into_iter()
                    .map(|column| column.index())
                    .collect();
                let no_payload = projected.iter().all(|index| filter_columns.contains(index));
                // Runtime join predicates can be ANDed with SQL predicates or
                // other runtime filters. Match their identities individually,
                // rather than rejecting the whole scan because the root is AND.
                let mut dynamic_ids = BTreeSet::new();
                let mut has_dynamic = false;
                predicate.apply(|expr| {
                    if let Some(dynamic) = expr.downcast_ref::<DynamicFilterPhysicalExpr>() {
                        has_dynamic = true;
                        if let Some(id) = dynamic.expression_id() {
                            dynamic_ids.insert(id);
                        }
                        return Ok(TreeNodeRecursion::Jump);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
                let join_estimate = dynamic_ids
                    .iter()
                    .filter_map(|id| join_estimates.get(&(*id, scan_identity(&node))))
                    .map(|estimate| {
                        let schema = source.table_schema().table_schema();
                        // Arrow primitive widths are exact type widths. The
                        // 16-byte variable-width fallback is a model assumption,
                        // not an observation of average string length.
                        let payload_bytes_per_row = projected
                            .iter()
                            .filter(|i| !filter_columns.contains(i))
                            .filter_map(|i| schema.fields().get(*i))
                            .map(|f| f.data_type().primitive_width().unwrap_or(16) as f64)
                            .sum();
                        JoinFilterEstimate {
                            build_rows: estimate.build_rows,
                            // Cost is paid for rows entering THIS scan, not the
                            // smaller output cardinality of an aggregate above it.
                            probe_rows: config
                                .statistics()
                                .num_rows
                                .get_value()
                                .map_or(estimate.probe_rows, |n| *n as f64),
                            probe_distinct_keys: estimate.probe_distinct_keys,
                            payload_bytes_per_row,
                            aggregate_stages: estimate.aggregate_stages,
                            parallelism: config.file_groups.len().max(1),
                        }
                    })
                    .min_by(|a, b| {
                        let ratio = |e: &JoinFilterEstimate| {
                            let d = choose_join_filter(e, &self.parameters);
                            d.estimated_pushdown_ns / d.estimated_post_scan_ns.max(1.0)
                        };
                        ratio(a).total_cmp(&ratio(b))
                    });
                let observation = if has_dynamic || cached_small || no_payload {
                    Err(datafusion::common::DataFusionError::Plan(
                        "cached_small_scan_or_no_payload_to_skip".into(),
                    ))
                } else {
                    probe(
                        &files,
                        Arc::clone(&predicate),
                        &projected,
                        &self.budget,
                        &self.parameters,
                        config.file_groups.len(),
                        Some(Arc::clone(source.table_schema().file_schema())),
                    )
                };
                let (decision, features) = if let Some(estimate) = &join_estimate {
                    (choose_join_filter(estimate, &self.parameters), None)
                } else {
                    match observation {
                        Ok(mut features) => {
                            let exact = source.clone().with_pushdown_filters(true).exact_filter();
                            features.residual_filter_required =
                                !exact.is_some_and(|expr| expr.eq(&predicate));
                            (choose(&features, &self.parameters), Some(features))
                        }
                        Err(error) => (
                            Decision::fallback(format!("probe_unavailable: {error}")),
                            None,
                        ),
                    }
                };
                let pushdown = decision.pushdown;
                let keep_fraction = decision.estimated_keep_fraction;
                let is_static = features.is_some();
                let record = ScanDecision {
                    files: files.iter().map(|p| p.display().to_string()).collect(),
                    predicate: predicate.to_string(),
                    decision,
                    features,
                    join_estimate,
                    selection_ms: started.elapsed().as_secs_f64() * 1000.0,
                };
                self.decisions
                    .lock()
                    .map_err(|_| {
                        datafusion::common::DataFusionError::Execution(
                            "decision log mutex poisoned".into(),
                        )
                    })?
                    .push(record);
                if !pushdown {
                    if is_static {
                        scan_retention.insert(scan_identity(&node), keep_fraction);
                    }
                    return Ok(Transformed::no(node));
                }
                enabled_static |= is_static;
                let mut updated = config.clone();
                updated.file_source = Arc::new(source.clone().with_pushdown_filters(true));
                let updated = DataSourceExec::from_data_source(updated) as Arc<dyn ExecutionPlan>;
                if is_static {
                    scan_retention.insert(scan_identity(&updated), keep_fraction);
                }
                Ok(Transformed::yes(updated))
            })?
            .data;
        if enabled_static {
            // Let upstream prove exactness and preserve projection/index
            // mappings. Never delete a residual filter manually from samples.
            // The upstream Pre phase owns removal of static FilterExec nodes.
            // Post only propagates dynamic predicates and leaves them in place.
            let plan = FilterPushdown::new().optimize(plan, config_options)?;
            ProjectionPushdown::new().optimize(plan, config_options)
        } else {
            Ok(plan)
        }
    }
}
