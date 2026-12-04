//! Per-scan optimization using public DataFusion extension APIs.
//!
//! We append a physical rule after upstream optimization, starting from the
//! upstream default (pushdown=false). Enabling row filtering never removes the
//! residual SQL filter. Unsupported expressions/files keep the original plan.

mod batch;
mod join_statistics;
mod metadata_estimate;
pub mod optimizer;
pub mod probe;

pub use optimizer::{DecisionLog, FilterOptimizer, ScanDecision};
