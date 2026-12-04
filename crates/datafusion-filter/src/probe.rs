//! Bounded local Parquet probing. Samples are observations, never a correctness
//! shortcut: every input row is still handled by the final execution plan.

use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::{
    arrow::array::{Array, BooleanArray},
    common::{DataFusionError, Result},
    physical_expr::{
        PhysicalExpr,
        utils::{collect_columns, reassign_expr_columns},
    },
};
use datafusion_datasource_parquet::{
    ParquetAccessPlan, ParquetFileMetrics, RowGroupAccessPlanFilter,
};
use datafusion_pruning::PruningPredicateBuilder;
use filter_cost::{CostParameters, ScanFeatures};
use parquet::arrow::{
    ProjectionMask,
    arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder},
};
use std::{collections::BTreeSet, fs::File, path::PathBuf, sync::Arc, time::Instant};

/// Bound file count, sampled groups, and decoded rows independently. A row limit
/// does not strictly bound compressed IO: a reader can need a complete page. The
/// estimated compressed column-chunk budget below is intentionally conservative.
#[derive(Debug, Clone)]
pub struct ProbeBudget {
    pub max_files: usize,
    pub groups: usize,
    pub rows_per_group: usize,
    pub max_compressed_bytes: u64,
}

impl Default for ProbeBudget {
    fn default() -> Self {
        Self {
            max_files: 64,
            groups: 3,
            rows_per_group: 2048,
            max_compressed_bytes: 32 * 1024 * 1024,
        }
    }
}

/// Estimate projected bytes and observe predicate selectivity on separated
/// windows. Selection is deterministic for reproducibility, not representative
/// by guarantee. Distribution shifts are evaluated on held-out data.
pub fn probe(
    files: &[PathBuf],
    predicate: Arc<dyn PhysicalExpr>,
    projected: &[usize],
    budget: &ProbeBudget,
    parameters: &CostParameters,
) -> Result<ScanFeatures> {
    let started = Instant::now();
    if files.is_empty()
        || files.len() > budget.max_files
        || budget.groups == 0
        || budget.rows_per_group == 0
    {
        return Err(DataFusionError::Plan("probe_budget_or_file_count".into()));
    }
    let filter_names: BTreeSet<String> = collect_columns(&predicate)
        .into_iter()
        .map(|c| c.name().to_owned())
        .collect();
    if filter_names.is_empty() {
        return Err(DataFusionError::Plan("constant_or_dynamic_filter".into()));
    }
    let mut rows = 0_u64;
    let mut filter_bytes = 0_u64;
    let mut payload_bytes = 0_u64;
    let mut groups = Vec::new();
    let mut metadata = Vec::new();
    for (file_id, path) in files.iter().enumerate() {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        // Reject schema adaptation and nested/virtual columns in this first
        // version. Guessing index correspondence could corrupt the estimate.
        let schema = reader.schema();
        let filter_indices: BTreeSet<usize> = filter_names
            .iter()
            .map(|n| schema.index_of(n))
            .collect::<std::result::Result<_, _>>()?;
        if reader.parquet_schema().num_columns() != schema.fields().len() {
            return Err(DataFusionError::Plan("nested_schema_not_probed".into()));
        }
        let required: BTreeSet<usize> = projected
            .iter()
            .copied()
            .chain(filter_indices.iter().copied())
            .collect();
        if required.iter().any(|i| *i >= schema.fields().len()) {
            return Err(DataFusionError::Plan("schema_adaptation_not_probed".into()));
        }
        // Reuse upstream's public pruner, including its rules for trustworthy
        // min/max ordering. The cost model must not charge rows that metadata
        // pruning already removes, or sample groups that will never be scanned.
        let pruning = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(schema))
            .try_build(reassign_expr_columns(
                Arc::clone(&predicate),
                schema.as_ref(),
            )?)?;
        let mut access = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(
            reader.metadata().num_row_groups(),
        ));
        let metrics =
            ParquetFileMetrics::new(0, "cost_model_probe", &ExecutionPlanMetricsSet::new());
        access.prune_by_statistics_with_metadata(
            schema.as_ref(),
            reader.metadata(),
            &pruning,
            &metrics,
        );
        let eligible: BTreeSet<usize> = access.row_group_indexes().collect();
        for (group_id, group) in reader.metadata().row_groups().iter().enumerate() {
            if !eligible.contains(&group_id) {
                continue;
            }
            rows += group.num_rows() as u64;
            for &column in &required {
                let size = group.column(column).uncompressed_size().max(0) as u64;
                if filter_indices.contains(&column) {
                    filter_bytes += size;
                } else {
                    payload_bytes += size;
                }
            }
            let compressed: u64 = filter_indices
                .iter()
                .map(|&i| group.column(i).compressed_size().max(0) as u64)
                .sum();
            groups.push((file_id, group_id, group.num_rows() as usize, compressed));
        }
        metadata.push((
            Arc::clone(reader.metadata()),
            filter_indices.into_iter().collect::<Vec<_>>(),
        ));
    }
    if rows < parameters.minimum_rows || payload_bytes == 0 {
        return Err(DataFusionError::Plan(
            "small_scan_or_no_payload_to_skip".into(),
        ));
    }
    // Even a perfect selection cannot repay a probe if the largest possible
    // payload saving is below selection management + the sampling budget floor.
    // This screen uses metadata already loaded above, never executes both plans.
    let optimistic_saving = payload_bytes as f64 * parameters.decode_ns_per_byte
        - rows as f64 * parameters.selection_ns_per_row;
    if optimistic_saving <= parameters.minimum_probe_ns {
        return Err(DataFusionError::Plan(
            "probe_cannot_repay_optimistic_cost".into(),
        ));
    }
    // Only decode predicate columns. Decoding payload merely to predict whether
    // to skip it destroys the benefit of late materialization on short scans.
    // Payload cost is inferred from metadata and the observed predicate-column
    // decoding rate. Different encodings can make this approximation inaccurate.
    // No sample or decision cache is hidden between benchmark executions.
    let count = budget.groups.min(groups.len());
    if count == 0 {
        return Err(DataFusionError::Plan("empty_files".into()));
    }
    let selected: Vec<_> = (0..count)
        .map(|i| {
            let index = if count == 1 {
                groups.len() / 2
            } else {
                i * (groups.len() - 1) / (count - 1)
            };
            groups[index]
        })
        .collect();
    if selected.iter().map(|v| v.3).sum::<u64>() > budget.max_compressed_bytes {
        return Err(DataFusionError::Plan(
            "compressed_probe_budget_exceeded".into(),
        ));
    }
    let mut sample_rows = 0_u64;
    let mut matches = 0_u64;
    let mut transitions = 0_u64;
    let mut adjacent_pairs = 0_u64;
    let mut decoded_bytes = 0_usize;
    let mut decode_ns = 0_u128;
    let mut eval_ns = 0_u128;
    for (window, &(file_id, group_id, group_rows, _)) in selected.iter().enumerate() {
        let (meta, required) = &metadata[file_id];
        let options =
            ArrowReaderMetadata::try_new(Arc::clone(meta), ArrowReaderOptions::default())?;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            File::open(&files[file_id])?,
            options,
        );
        let mask = ProjectionMask::roots(builder.parquet_schema(), required.iter().copied());
        let take = group_rows.min(budget.rows_per_group);
        // Spread windows within groups as well, instead of always probing the
        // first records (which can be sorted and systematically misleading).
        let offset = (group_rows - take) * (window + 1) / (count + 1);
        let mut t = Instant::now();
        let mut reader = builder
            .with_row_groups(vec![group_id])
            .with_projection(mask)
            .with_offset(offset)
            .with_limit(take)
            .with_batch_size(take.max(1))
            .build()?;
        for batch in &mut reader {
            let batch = batch?;
            decode_ns += t.elapsed().as_nanos();
            decoded_bytes += batch.get_array_memory_size();
            let expr = reassign_expr_columns(Arc::clone(&predicate), batch.schema().as_ref())?;
            let eval = Instant::now();
            let array = expr.evaluate(&batch)?.into_array(batch.num_rows())?;
            let boolean = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| DataFusionError::Plan("predicate_is_not_boolean".into()))?;
            eval_ns += eval.elapsed().as_nanos();
            let mut previous = None;
            for i in 0..boolean.len() {
                // SQL WHERE retains TRUE only: NULL is not a match.
                let keep = boolean.is_valid(i) && boolean.value(i);
                matches += u64::from(keep);
                if let Some(last) = previous {
                    adjacent_pairs += 1;
                    transitions += u64::from(last != keep);
                }
                previous = Some(keep);
            }
            sample_rows += batch.num_rows() as u64;
            t = Instant::now();
        }
    }
    Ok(ScanFeatures {
        rows,
        filter_bytes,
        payload_bytes,
        sample_rows,
        sample_matches: matches,
        transition_fraction: transitions as f64 / adjacent_pairs.max(1) as f64,
        decode_ns_per_byte: decode_ns as f64 / decoded_bytes.max(1) as f64,
        predicate_ns_per_row: eval_ns as f64 / sample_rows.max(1) as f64,
        probe_ns: started.elapsed().as_nanos() as f64,
    })
}
