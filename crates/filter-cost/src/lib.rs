//! A conservative, engine-independent model for choosing Parquet row filtering.
//!
//! This model predicts a decision; it does not know benchmark query IDs or timings.
//! All time estimates use nanoseconds. Coefficients are explicit assumptions which
//! can be replaced by calibration on a training workload, never the evaluation set.

use serde::{Deserialize, Serialize};
pub mod dynamic;

/// Probe observations plus CPU-work estimates from metadata and Arrow widths.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanFeatures {
    pub rows: u64,
    /// Independent scan partitions, bounded by the eligible row-group count.
    #[serde(default = "one_partition")]
    pub parallelism: usize,
    /// Work-byte proxy: max(encoded uncompressed bytes, primitive Arrow bytes).
    /// These values must not be interpreted as actual disk bytes read.
    pub filter_bytes: u64,
    pub payload_bytes: u64,
    pub sample_rows: u64,
    pub sample_matches: u64,
    /// Fraction of adjacent sampled rows at which the selection changes.
    pub transition_fraction: f64,
    /// Observed decoder cost, including reading the sampled column pages.
    pub decode_ns_per_byte: f64,
    pub predicate_ns_per_row: f64,
    /// Metadata + sampling cost already paid by this decision.
    pub probe_ns: f64,
    /// False only when the integration has verified that upstream can apply
    /// the complete predicate exactly and remove the redundant FilterExec.
    #[serde(default = "requires_residual")]
    pub residual_filter_required: bool,
    /// Metadata-based estimates are not samples or binomial observations.
    #[serde(default)]
    pub metadata_keep_fraction: Option<f64>,
    #[serde(default)]
    pub metadata_kind: Option<String>,
}

fn requires_residual() -> bool {
    true
}

fn one_partition() -> usize {
    1
}

/// These parameters are research assumptions, not claims about optimal settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CostParameters {
    /// Legacy config name: v4 charges this coefficient per 64-bit bitmap word,
    /// and charges selection_run_ns separately per observed transition.
    pub selection_ns_per_row: f64,
    /// Cost per selection run boundary. Bitmap scanning is charged per word,
    /// while fragmented masks pay for each transition to/from a retained run.
    pub selection_run_ns: f64,
    /// Discount for scattered survivors: selective decoding is not free.
    pub fragmentation_penalty: f64,
    /// Proxy materialization block size, not the physical Parquet page size.
    /// Controls the mask-run occupancy estimate; calibrate on development data.
    pub materialization_block_rows: usize,
    /// Require a margin before deviating from the original false configuration.
    pub minimum_gain_fraction: f64,
    /// Protect short scans from probe overhead and timing noise.
    pub minimum_rows: u64,
    /// Calibrated decoding rate in ns/byte, also a cap on short-probe rates.
    pub decode_ns_per_byte: f64,
    /// Estimated downstream hash lookup cost for one probe row (ns).
    pub join_probe_ns_per_row: f64,
    /// Additional work per row for a grouped partial/single aggregate before
    /// the join consumer. Final aggregation is not charged on raw scan rows.
    pub group_aggregate_ns_per_row: f64,
    /// Estimated optional early membership-test cost per scanned row (ns).
    pub dynamic_filter_ns_per_row: f64,
    /// Require sparse predicted key coverage as well as a positive cost margin.
    pub maximum_dynamic_keep_fraction: f64,
    /// Conservative probe budget required by the pre-probe payoff screen.
    /// The measured probe wall time replaces it in the final decision.
    pub minimum_probe_ns: f64,
    /// Projected Arrow working-set budget. Zero preserves upstream batch size.
    pub target_batch_bytes: usize,
    pub maximum_batch_rows: usize,
    /// Pilot IO/decompression budget per compressed byte, calibrated separately
    /// from full-scan Arrow work bytes. It is a conservative planning estimate.
    pub probe_ns_per_compressed_byte: f64,
    /// Only coalesce filtered output aggressively when most input rows leave.
    pub sparse_output_keep_fraction: f64,
}

impl Default for CostParameters {
    fn default() -> Self {
        Self {
            selection_ns_per_row: 1.0,
            selection_run_ns: 8.0,
            fragmentation_penalty: 0.85,
            materialization_block_rows: 1024,
            minimum_gain_fraction: 0.10,
            minimum_rows: 250_000,
            decode_ns_per_byte: 0.25,
            join_probe_ns_per_row: 8.0,
            group_aggregate_ns_per_row: 24.0,
            dynamic_filter_ns_per_row: 8.0,
            maximum_dynamic_keep_fraction: 0.10,
            minimum_probe_ns: 2_500_000.0,
            target_batch_bytes: 0,
            maximum_batch_rows: 65536,
            probe_ns_per_compressed_byte: 1.0,
            sparse_output_keep_fraction: 0.25,
        }
    }
}

/// A cache-working-set heuristic, not a hardware-independent optimum. Keep
/// wide projections at upstream's 8192 rows and amortize overhead on narrow ones.
pub fn batch_rows(projected_width: usize, params: &CostParameters) -> Option<usize> {
    if params.target_batch_bytes == 0 {
        return None;
    }
    let rows = (params.target_batch_bytes / projected_width.max(1))
        .clamp(8192, params.maximum_batch_rows.max(8192));
    Some(1_usize << (usize::BITS - 1 - rows.leading_zeros()))
}

/// Dense filtered batches should flow through: forcing them to fill a larger
/// target can concatenate/copy almost the whole input for negligible benefit.
pub fn filter_batch_rows(width: usize, keep: f64, params: &CostParameters) -> Option<usize> {
    if !keep.is_finite()
        || !(0.0..=params.sparse_output_keep_fraction.clamp(0.0, 1.0)).contains(&keep)
    {
        return None;
    }
    batch_rows(width, params)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Decision {
    pub pushdown: bool,
    pub reason: String,
    pub estimated_post_scan_ns: f64,
    pub estimated_pushdown_ns: f64,
    pub estimated_keep_fraction: f64,
}

impl Decision {
    pub fn fallback(reason: impl Into<String>) -> Self {
        Self {
            pushdown: false,
            reason: reason.into(),
            estimated_post_scan_ns: 0.0,
            estimated_pushdown_ns: 0.0,
            estimated_keep_fraction: 1.0,
        }
    }
}

/// Wilson's upper bound is more conservative than using the observed pass rate.
/// It is a binomial approximation; clustered samples are not independent, so the
/// adapter also samples separated row groups and records this limitation.
pub fn keep_upper_bound(matches: u64, rows: u64) -> f64 {
    if rows == 0 || matches > rows {
        return 1.0;
    }
    let n = rows as f64;
    let p = matches as f64 / n;
    let z2 = 1.96_f64.powi(2);
    ((p + z2 / (2.0 * n) + 1.96 * ((p * (1.0 - p) + z2 / (4.0 * n)) / n).sqrt()) / (1.0 + z2 / n))
        .clamp(0.0, 1.0)
}

/// Compare decoding everything followed by filtering with two-phase decoding.
/// Include residual evaluation only when upstream cannot prove that the full
/// SQL predicate will be applied exactly by the enabled reader.
pub fn choose(features: &ScanFeatures, params: &CostParameters) -> Decision {
    let valid = [
        features.decode_ns_per_byte,
        features.predicate_ns_per_row,
        features.probe_ns,
        features.transition_fraction,
        params.decode_ns_per_byte,
        params.selection_ns_per_row,
        params.selection_run_ns,
        params.fragmentation_penalty,
        params.minimum_gain_fraction,
    ]
    .iter()
    .all(|v| v.is_finite() && *v >= 0.0);
    if !valid
        || features.sample_matches > features.sample_rows
        || features.parallelism == 0
        || params.materialization_block_rows == 0
    {
        return Decision::fallback("invalid_features");
    }
    if features.rows < params.minimum_rows {
        return Decision::fallback("small_scan");
    }
    if features.payload_bytes == 0
        || (features.sample_rows == 0 && features.metadata_keep_fraction.is_none())
    {
        return Decision::fallback("no_payload_to_skip_or_no_sample");
    }
    let keep = features
        .metadata_keep_fraction
        .unwrap_or_else(|| keep_upper_bound(features.sample_matches, features.sample_rows));
    if !keep.is_finite() || !(0.0..=1.0).contains(&keep) {
        return Decision::fallback("invalid_metadata_estimate");
    }
    // A first-order mask model estimates whether a decoder work block contains
    // at least one retained row. A linear transition penalty is misleading:
    // runs of 3-4 rows still touch almost every block at moderate selectivity.
    // This is a calibrated work-block proxy, not a claim about Parquet page IO.
    let p = features
        .metadata_keep_fraction
        .unwrap_or_else(|| features.sample_matches as f64 / features.sample_rows.max(1) as f64);
    let arrival =
        (features.transition_fraction / (2.0 * (1.0 - p)).max(f64::EPSILON)).clamp(0.0, 1.0);
    let untouched = (1.0 - keep)
        * (1.0 - arrival).powf(params.materialization_block_rows.saturating_sub(1) as f64);
    let occupied = (1.0 - untouched).clamp(keep, 1.0);
    let decoded_payload = keep + params.fragmentation_penalty.clamp(0.0, 1.0) * (occupied - keep);
    let rows = features.rows as f64;
    // Small probes include fixed IO/setup costs. Use a conservative calibrated
    // rate rather than extrapolating those fixed costs over the whole file.
    let rate = features.decode_ns_per_byte.min(params.decode_ns_per_byte);
    let filter_decode = features.filter_bytes as f64 * rate;
    let payload_decode = features.payload_bytes as f64 * rate;
    let filter_eval = rows * features.predicate_ns_per_row;
    let workers = features.parallelism as f64;
    let post_scan = (filter_decode + payload_decode + filter_eval) / workers;
    // Probe wall time is paid during planning, before execution can begin.
    // Decoder/evaluator coefficients
    // describe per-row work, so divide that work by reader concurrency BEFORE
    // adding the serial probe wall time. Mixing these units overvalues probing.
    let pushdown = (filter_decode
        + payload_decode * decoded_payload
        + filter_eval
        + if features.residual_filter_required {
            filter_eval * keep
        } else {
            0.0
        }
        + rows
            * (params.selection_ns_per_row / 64.0
                + features.transition_fraction.min(1.0) * params.selection_run_ns))
        / workers
        + features.probe_ns;
    let push = pushdown < post_scan * (1.0 - params.minimum_gain_fraction.clamp(0.0, 1.0));
    Decision {
        pushdown: push,
        reason: if push {
            "estimated_saving_exceeds_margin"
        } else {
            "insufficient_estimated_saving"
        }
        .into(),
        estimated_post_scan_ns: post_scan,
        estimated_pushdown_ns: pushdown,
        estimated_keep_fraction: keep,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_budget_amortizes_narrow_scans_without_enlarging_wide_ones() {
        let p = CostParameters {
            target_batch_bytes: 1024 * 1024,
            ..Default::default()
        };
        assert_eq!(batch_rows(8, &p), Some(65536));
        assert_eq!(batch_rows(24, &p), Some(32768));
        assert_eq!(batch_rows(128, &p), Some(8192));
        assert_eq!(batch_rows(8, &CostParameters::default()), None);
    }

    #[test]
    fn dense_output_keeps_upstream_coalescing_but_sparse_output_can_grow() {
        let p = CostParameters {
            target_batch_bytes: 4194304,
            maximum_batch_rows: 32768,
            ..Default::default()
        };
        assert_eq!(filter_batch_rows(80, 0.95, &p), None);
        assert_eq!(filter_batch_rows(80, 0.04, &p), Some(32768));
        assert_eq!(filter_batch_rows(80, f64::NAN, &p), None);
    }

    fn wide_selective() -> ScanFeatures {
        ScanFeatures {
            rows: 5_000_000,
            parallelism: 1,
            filter_bytes: 40_000_000,
            payload_bytes: 800_000_000,
            sample_rows: 8192,
            sample_matches: 80,
            transition_fraction: 0.02,
            decode_ns_per_byte: 0.5,
            predicate_ns_per_row: 2.0,
            probe_ns: 2_000_000.0,
            residual_filter_required: true,
            metadata_keep_fraction: None,
            metadata_kind: None,
        }
    }

    #[test]
    fn selective_wide_projection_can_pay_for_probe() {
        assert!(choose(&wide_selective(), &CostParameters::default()).pushdown);
    }

    #[test]
    fn retaining_every_row_is_not_beneficial() {
        let mut f = wide_selective();
        f.sample_matches = f.sample_rows;
        assert!(!choose(&f, &CostParameters::default()).pushdown);
    }

    #[test]
    fn narrow_clustered_masks_differ_from_scattered_masks() {
        let mut f = wide_selective();
        f.payload_bytes = 40_000_000;
        f.sample_rows = 512;
        f.sample_matches = 256;
        f.probe_ns = 150_000.0;
        f.residual_filter_required = false;
        f.transition_fraction = 0.0;
        assert!(choose(&f, &CostParameters::default()).pushdown);
        f.transition_fraction = 0.5;
        assert!(!choose(&f, &CostParameters::default()).pushdown);
    }

    #[test]
    fn exact_reader_does_not_pay_for_a_second_predicate_evaluation() {
        let mut f = wide_selective();
        let residual = choose(&f, &CostParameters::default());
        f.residual_filter_required = false;
        let exact = choose(&f, &CostParameters::default());
        assert!(exact.estimated_pushdown_ns < residual.estimated_pushdown_ns);
    }

    #[test]
    fn sampling_overhead_can_reverse_decision() {
        let mut f = wide_selective();
        f.probe_ns = 1e12;
        assert!(!choose(&f, &CostParameters::default()).pushdown);
    }

    #[test]
    fn malformed_observations_fall_back_without_panicking() {
        let mut f = wide_selective();
        f.decode_ns_per_byte = f64::NAN;
        assert!(!choose(&f, &CostParameters::default()).pushdown);
        f = wide_selective();
        f.sample_matches = f.sample_rows + 1;
        assert!(!choose(&f, &CostParameters::default()).pushdown);
    }

    #[test]
    fn zero_matches_does_not_mean_zero_true_probability() {
        assert!(keep_upper_bound(0, 100) > 0.0);
        assert_eq!(keep_upper_bound(0, 0), 1.0);
    }

    #[test]
    fn fragmentation_never_makes_pushdown_cheaper() {
        let mut clustered = wide_selective();
        clustered.transition_fraction = 0.0;
        let a = choose(&clustered, &CostParameters::default());
        let b = choose(&wide_selective(), &CostParameters::default());
        assert!(a.estimated_pushdown_ns <= b.estimated_pushdown_ns);
    }

    #[test]
    fn serial_probe_can_outweigh_a_parallel_scan_saving() {
        let mut f = wide_selective();
        assert!(choose(&f, &CostParameters::default()).pushdown);
        f.parallelism = 16;
        assert!(!choose(&f, &CostParameters::default()).pushdown);
    }

    #[test]
    fn short_runs_can_still_touch_nearly_every_decoder_block() {
        let mut short_runs = wide_selective();
        short_runs.sample_rows = 10_000;
        short_runs.sample_matches = 1000;
        // Average retained run length ~4: far shorter than the model block.
        short_runs.transition_fraction = 0.05;
        let mut long_runs = short_runs.clone();
        long_runs.transition_fraction = 0.0001;
        let parameters = CostParameters::default();
        assert!(
            choose(&long_runs, &parameters).estimated_pushdown_ns
                < choose(&short_runs, &parameters).estimated_pushdown_ns
        );
    }
}
