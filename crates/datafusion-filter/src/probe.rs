//! Bounded local Parquet probing. Samples are observations, never a correctness
//! shortcut: every input row is still handled by the final execution plan.

use crate::metadata_estimate::{MetadataPredicate, temporal_locality};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::{
    arrow::{
        array::{Array, BooleanArray},
        datatypes::SchemaRef,
    },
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
            groups: 1,
            rows_per_group: 512,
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
    scan_partitions: usize,
    schema_hint: Option<SchemaRef>,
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
    let mut metadata_matches = Some(0.0);
    let mut metadata_kind = None;
    let mut temporal_ranges = Vec::new();
    for (file_id, path) in files.iter().enumerate() {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        // Reject schema adaptation and nested/virtual columns in this first
        // version. Guessing index correspondence could corrupt the estimate.
        let schema = reader.schema();
        let metadata_predicate = MetadataPredicate::from_expr(&predicate, schema);
        metadata_kind = metadata_predicate.as_ref().map(|p| p.kind().to_owned());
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
            if let Some(range) = metadata_predicate
                .as_ref()
                .and_then(|p| p.temporal_range(group))
            {
                temporal_ranges.push(range);
            }
            metadata_matches = metadata_matches
                .zip(metadata_predicate.as_ref().and_then(|p| p.matches(group)))
                .map(|(sum, matched)| sum + matched);
            for &column in &required {
                let encoded = group.column(column).uncompressed_size().max(0) as u64;
                // Parquet's uncompressed_size is still ENCODED data. A column
                // of repeated numbers can occupy a tiny RLE/dictionary stream
                // but materialize a full primitive Arrow array. Using encoded
                // bytes alone severely understates its decoding/materialization
                // work. This proxy is not an IO-byte prediction.
                let materialized = schema
                    .field(column)
                    .data_type()
                    .primitive_width()
                    .map_or(0, |width| {
                        (group.num_rows() as u64).saturating_mul(width as u64)
                    });
                let size = encoded.max(materialized);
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
    let parallelism = scan_partitions.min(groups.len()).max(1);
    if metadata_kind.as_deref() == Some("temporal_interpolation")
        && !temporal_locality(&temporal_ranges)
    {
        metadata_matches = None;
    }
    if let Some(matches) = metadata_matches {
        let keep = matches / rows.max(1) as f64;
        return Ok(ScanFeatures {
            rows,
            parallelism,
            filter_bytes,
            payload_bytes,
            sample_rows: 0,
            sample_matches: 0,
            transition_fraction: if metadata_kind.as_deref() == Some("integer_domain_uniform") {
                2.0 * keep * (1.0 - keep)
            } else {
                0.0
            },
            decode_ns_per_byte: parameters.decode_ns_per_byte,
            predicate_ns_per_row: 1.0,
            probe_ns: started.elapsed().as_nanos() as f64,
            residual_filter_required: true,
            metadata_keep_fraction: Some(keep),
            metadata_kind,
        });
    }
    let workers = parallelism as f64;
    let optimistic_saving = (payload_bytes as f64 * parameters.decode_ns_per_byte
        - rows as f64 * parameters.selection_ns_per_row / 64.0)
        / workers;
    let baseline_floor =
        (filter_bytes + payload_bytes) as f64 * parameters.decode_ns_per_byte / workers;
    // A tiny row limit still needs a compressed page/chunk. Charge that work
    // before deciding to probe, rather than treating 512 rows as 512 cheap reads.
    let planned_groups = budget.groups.min(groups.len());
    let compressed_work: u64 = (0..planned_groups)
        .map(|i| {
            let index = if planned_groups == 1 {
                groups.len() / 2
            } else {
                i * (groups.len() - 1) / (planned_groups - 1)
            };
            groups[index].3
        })
        .sum();
    let probe_floor = parameters.minimum_probe_ns
        + started.elapsed().as_nanos() as f64
        + compressed_work as f64 * parameters.probe_ns_per_compressed_byte
            / parallelism.min(planned_groups).max(1) as f64;
    if optimistic_saving - probe_floor
        <= baseline_floor * parameters.minimum_gain_fraction.clamp(0.0, 1.0)
    {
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
    // Sample disjoint windows concurrently, within the scan's worker budget.
    // Readers/arrays are local to each worker. Only immutable metadata and the
    // side-effect-free expression are shared. Scope joins every worker on error.
    #[derive(Default)]
    struct Observation {
        sample_rows: u64,
        matches: u64,
        transitions: u64,
        adjacent_pairs: u64,
        decoded_bytes: usize,
        decode_ns: u128,
        eval_ns: u128,
    }
    let observe = |_window: usize,
                   (file_id, group_id, group_rows, _): (usize, usize, usize, u64)|
     -> Result<Observation> {
        let mut observed = Observation::default();
        let (meta, required) = &metadata[file_id];
        // Use the same logical Arrow types as DataFusion. In particular,
        // Utf8View literals must not be evaluated against Utf8 sample arrays.
        let mut reader_options = ArrowReaderOptions::default();
        if let Some(schema) = &schema_hint {
            reader_options = reader_options.with_schema(Arc::clone(schema));
        }
        let options = ArrowReaderMetadata::try_new(Arc::clone(meta), reader_options)?;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            File::open(&files[file_id])?,
            options,
        );
        let mask = ProjectionMask::roots(builder.parquet_schema(), required.iter().copied());
        let take = group_rows.min(budget.rows_per_group);
        // Prefix windows avoid decoding/skipping the earlier pages merely to
        // reach a pilot. Groups remain stratified across the file. Ordered or
        // clustered prefixes can bias the prediction: this affects speed only,
        // never SQL correctness, and must be reported in validation.
        let offset = 0;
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
            observed.decode_ns += t.elapsed().as_nanos();
            observed.decoded_bytes += batch.get_array_memory_size();
            let expr = reassign_expr_columns(Arc::clone(&predicate), batch.schema().as_ref())?;
            let eval = Instant::now();
            let array = expr.evaluate(&batch)?.into_array(batch.num_rows())?;
            let boolean = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| DataFusionError::Plan("predicate_is_not_boolean".into()))?;
            observed.eval_ns += eval.elapsed().as_nanos();
            let mut previous = None;
            for i in 0..boolean.len() {
                // SQL WHERE retains TRUE only: NULL is not a match.
                let keep = boolean.is_valid(i) && boolean.value(i);
                observed.matches += u64::from(keep);
                if let Some(last) = previous {
                    observed.adjacent_pairs += 1;
                    observed.transitions += u64::from(last != keep);
                }
                previous = Some(keep);
            }
            observed.sample_rows += batch.num_rows() as u64;
            t = Instant::now();
        }
        Ok(observed)
    };
    let workers = parallelism.min(count);
    let observations =
        if workers == 1 {
            selected
                .iter()
                .enumerate()
                .map(|(i, &group)| observe(i, group))
                .collect::<Result<Vec<_>>>()?
        } else {
            std::thread::scope(|scope| -> Result<Vec<Observation>> {
                let chunk_size = count.div_ceil(workers);
                let handles: Vec<_> = selected
                    .chunks(chunk_size)
                    .enumerate()
                    .map(|(chunk_id, chunk)| {
                        let observe = &observe;
                        scope.spawn(move || {
                            chunk
                                .iter()
                                .enumerate()
                                .map(|(i, &group)| observe(chunk_id * chunk_size + i, group))
                                .collect::<Result<Vec<_>>>()
                        })
                    })
                    .collect();
                let mut observations = Vec::with_capacity(count);
                for handle in handles {
                    observations.extend(handle.join().map_err(|_| {
                        DataFusionError::Execution("probe worker panicked".into())
                    })??);
                }
                Ok(observations)
            })?
        };
    let total = observations
        .into_iter()
        .fold(Observation::default(), |mut total, item| {
            total.sample_rows += item.sample_rows;
            total.matches += item.matches;
            total.transitions += item.transitions;
            total.adjacent_pairs += item.adjacent_pairs;
            total.decoded_bytes += item.decoded_bytes;
            total.decode_ns += item.decode_ns;
            total.eval_ns += item.eval_ns;
            total
        });
    Ok(ScanFeatures {
        rows,
        parallelism,
        filter_bytes,
        payload_bytes,
        sample_rows: total.sample_rows,
        sample_matches: total.matches,
        transition_fraction: total.transitions as f64 / total.adjacent_pairs.max(1) as f64,
        decode_ns_per_byte: total.decode_ns as f64 / total.decoded_bytes.max(1) as f64,
        predicate_ns_per_row: total.eval_ns as f64 / total.sample_rows.max(1) as f64,
        probe_ns: started.elapsed().as_nanos() as f64,
        residual_filter_required: true,
        metadata_keep_fraction: None,
        metadata_kind: None,
    })
}
