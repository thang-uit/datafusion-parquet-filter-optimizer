//! Match an upstream dynamic filter to its producing join using expression IDs.
//! Names/query numbers are not used, so derived/remapped filters stay identifiable.
use datafusion::{
    common::{
        Result, ScalarValue,
        tree_node::{TreeNode, TreeNodeRecursion},
    },
    physical_expr::expressions::Column,
    physical_plan::{
        ExecutionPlan,
        aggregates::{AggregateExec, AggregateMode},
        joins::HashJoinExec,
        statistics::{StatisticsArgs, StatisticsContext},
    },
};
use std::{collections::HashMap, sync::Arc};

#[derive(Debug, Clone)]
pub struct JoinConsumerEstimate {
    pub build_rows: f64,
    pub probe_rows: f64,
    pub probe_distinct_keys: f64,
    pub aggregate_stages: usize,
}

// Identity is used only during this optimization pass, never serialized or
// dereferenced. Scan Arcs stay alive and unchanged until transform_up visits them.
pub fn scan_identity(plan: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(plan) as *const () as usize
}

pub type JoinEstimates = HashMap<(u64, usize), JoinConsumerEstimate>;

/// Follow a unary probe pipeline only. Crossing another join would require
/// cardinality/column remapping, so the first implementation keeps its default.
fn record_consumers(
    node: &Arc<dyn ExecutionPlan>,
    id: u64,
    estimate: JoinConsumerEstimate,
    output: &mut JoinEstimates,
) {
    let mut estimate = estimate;
    if let Some(aggregate) = node.downcast_ref::<AggregateExec>()
        && !aggregate.group_expr().is_empty()
        && matches!(
            aggregate.mode(),
            AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
        )
    {
        estimate.aggregate_stages += 1;
        // Multiple input aggregations need intermediate cardinalities. Charging
        // each on all scan rows would exaggerate the benefit of early filtering.
        if estimate.aggregate_stages > 1 {
            return;
        }
    }
    let children = node.children();
    if children.is_empty() {
        output.insert((id, scan_identity(node)), estimate);
    } else if children.len() == 1 {
        record_consumers(children[0], id, estimate, output);
    }
}

fn ordinal(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int8(Some(v)) => Some(*v as i128),
        ScalarValue::Int16(Some(v)) => Some(*v as i128),
        ScalarValue::Int32(Some(v)) => Some(*v as i128),
        ScalarValue::Int64(Some(v)) => Some(*v as i128),
        ScalarValue::UInt32(Some(v)) => Some(*v as i128),
        ScalarValue::UInt64(Some(v)) => Some(*v as i128),
        _ => None,
    }
}

/// Use NDV when available, otherwise a bounded integer min/max-domain estimate.
/// A sparse key domain can make the latter optimistic. It is a cost estimate
/// only, never a reason to remove required rows or predicates.
pub fn collect_join_estimates(plan: &Arc<dyn ExecutionPlan>) -> Result<JoinEstimates> {
    let mut estimates = HashMap::new();
    let context = StatisticsContext::new();
    let args = StatisticsArgs::new();
    plan.apply(|node| {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let filters = join.dynamic_expressions_produced();
        let Some(filter) = filters.first() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let Some(id) = filter.expression_id() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        if join.on().len() != 1 {
            return Ok(TreeNodeRecursion::Continue);
        }
        let Some(key) = join.on()[0].1.downcast_ref::<Column>() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let (Ok(build), Ok(probe)) = (
            context.compute_arc(join.left(), &args),
            context.compute_arc(join.right(), &args),
        ) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let (Some(&build_rows), Some(&probe_rows)) =
            (build.num_rows.get_value(), probe.num_rows.get_value())
        else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let Some(column) = probe.column_statistics.get(key.index()) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let domain = column
            .distinct_count
            .get_value()
            .copied()
            .map(|n| n as f64)
            .or_else(|| {
                let min = ordinal(column.min_value.get_value()?)?;
                let max = ordinal(column.max_value.get_value()?)?;
                let size = max.checked_sub(min)?.checked_add(1)?;
                (size > 0).then_some((size as f64).min(probe_rows as f64))
            });
        if let Some(domain) = domain.filter(|v| *v > 0.0) {
            record_consumers(
                join.right(),
                id,
                JoinConsumerEstimate {
                    build_rows: build_rows as f64,
                    probe_rows: probe_rows as f64,
                    probe_distinct_keys: domain,
                    aggregate_stages: 0,
                },
                &mut estimates,
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(estimates)
}
