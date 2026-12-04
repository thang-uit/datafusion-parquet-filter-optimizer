//! Metadata-only estimate for optional hash-join filters. No query-specific rules.
use crate::{CostParameters, Decision};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinFilterEstimate {
    pub build_rows: f64,
    pub probe_rows: f64,
    pub probe_distinct_keys: f64,
    pub payload_bytes_per_row: f64,
    /// Grouped input aggregation stages between this scan and filter producer.
    /// The integration counts partial/single stages, not their final merges.
    #[serde(default)]
    pub aggregate_stages: usize,
    #[serde(default = "one_partition")]
    pub parallelism: usize,
}

fn one_partition() -> usize {
    1
}

/// Uniform key coverage is an explicit hypothesis, not an exact selectivity.
/// Duplicate build keys make build_rows an overestimate of key coverage, which
/// tends to keep the default strategy. Correlation/skew can still break this
/// estimate and must be evaluated on held-out joins.
pub fn choose_join_filter(f: &JoinFilterEstimate, p: &CostParameters) -> Decision {
    if [
        f.build_rows,
        f.probe_rows,
        f.probe_distinct_keys,
        f.payload_bytes_per_row,
        p.decode_ns_per_byte,
        p.join_probe_ns_per_row,
        p.group_aggregate_ns_per_row,
        p.dynamic_filter_ns_per_row,
        p.maximum_dynamic_keep_fraction,
        p.fragmentation_penalty,
        p.minimum_gain_fraction,
    ]
    .iter()
    .any(|v| !v.is_finite() || *v < 0.0)
        || f.probe_distinct_keys == 0.0
        || f.probe_rows < p.minimum_rows as f64
        || f.parallelism == 0
    {
        return Decision::fallback("insufficient_join_statistics");
    }
    let keep = (f.build_rows / f.probe_distinct_keys).clamp(0.0, 1.0);
    // Both plans decode the key. This compares payload decode + downstream join
    // probes against early membership tests + surviving join probes. Coefficients
    // are explicit calibration parameters, not hardware guarantees.
    let payload = f.probe_rows * f.payload_bytes_per_row * p.decode_ns_per_byte;
    let downstream =
        p.join_probe_ns_per_row + f.aggregate_stages as f64 * p.group_aggregate_ns_per_row;
    let post = payload + f.probe_rows * downstream;
    let payload_fraction = keep + p.fragmentation_penalty.clamp(0.0, 1.0) * (1.0 - keep);
    let early = payload * payload_fraction
        + f.probe_rows * p.dynamic_filter_ns_per_row
        + f.probe_rows * keep * downstream;
    let enabled = keep < p.maximum_dynamic_keep_fraction.clamp(0.0, 1.0)
        && early < post * (1.0 - p.minimum_gain_fraction.clamp(0.0, 1.0));
    Decision {
        pushdown: enabled,
        reason: if enabled {
            "estimated_join_filter_saving"
        } else {
            "join_filter_not_cost_effective"
        }
        .into(),
        estimated_post_scan_ns: post / f.parallelism as f64,
        estimated_pushdown_ns: early / f.parallelism as f64,
        estimated_keep_fraction: keep,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn small_build_domain_can_justify_early_membership() {
        let f = JoinFilterEstimate {
            build_rows: 200.0,
            probe_rows: 6_000_000.0,
            probe_distinct_keys: 200_000.0,
            payload_bytes_per_row: 24.0,
            aggregate_stages: 1,
            parallelism: 1,
        };
        assert!(choose_join_filter(&f, &CostParameters::default()).pushdown);
    }
    #[test]
    fn dense_build_domain_does_not_enable_early_filter() {
        let f = JoinFilterEstimate {
            build_rows: 190_000.0,
            probe_rows: 6_000_000.0,
            probe_distinct_keys: 200_000.0,
            payload_bytes_per_row: 24.0,
            aggregate_stages: 1,
            parallelism: 1,
        };
        assert!(!choose_join_filter(&f, &CostParameters::default()).pushdown);
    }

    #[test]
    fn pipeline_work_can_reverse_the_same_filter_decision() {
        let mut f = JoinFilterEstimate {
            build_rows: 200.0,
            probe_rows: 6_000_000.0,
            probe_distinct_keys: 200_000.0,
            payload_bytes_per_row: 24.0,
            aggregate_stages: 0,
            parallelism: 1,
        };
        let no_aggregate = choose_join_filter(&f, &CostParameters::default());
        f.aggregate_stages = 1;
        let aggregate = choose_join_filter(&f, &CostParameters::default());
        assert!(!no_aggregate.pushdown);
        assert!(aggregate.pushdown);
    }
}
