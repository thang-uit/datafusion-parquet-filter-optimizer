//! Per-scan optimization using public DataFusion extension APIs.
//!
//! We append a physical rule after upstream optimization, starting from the
//! upstream default (pushdown=false). Upstream's own exact-filter propagation
//! may remove redundant residuals after an enabled scan. Samples never remove
//! predicates. Unsupported filter expressions keep upstream filtering behavior.

mod batch;
mod join_statistics;
mod metadata_estimate;
pub mod optimizer;
pub mod probe;

pub use optimizer::{DecisionLog, FilterOptimizer, ScanDecision};
