//! Cheap selectivity estimates for metadata-supported predicates.
//!
//! Null counts are exact counts. Temporal ranges use uniform interpolation of
//! row-group min/max and assume local clustering. Neither estimate can remove
//! a SQL predicate: it only chooses an execution strategy. Correlated, unsorted
//! or anomalous timestamps can therefore cause a performance misprediction.
use datafusion::{
    arrow::datatypes::{DataType, Schema},
    common::ScalarValue,
    logical_expr::Operator,
    physical_expr::{
        PhysicalExpr,
        expressions::{BinaryExpr, Column, IsNullExpr, Literal},
        split_conjunction,
    },
};
use parquet::file::{metadata::RowGroupMetaData, statistics::Statistics};
use std::sync::Arc;

pub enum MetadataPredicate {
    Null(usize),
    IntegerEq {
        column: usize,
        value: f64,
    },
    TimeRange {
        column: usize,
        lower: f64,
        upper: f64,
    },
}

fn number(v: &ScalarValue) -> Option<f64> {
    match v {
        ScalarValue::Int64(Some(v))
        | ScalarValue::Date64(Some(v))
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _)
        | ScalarValue::TimestampSecond(Some(v), _) => Some(*v as f64),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => Some(*v as f64),
        _ => None,
    }
}

impl MetadataPredicate {
    pub fn from_expr(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<Self> {
        if let Some(null) = expr.downcast_ref::<IsNullExpr>() {
            let col = null.arg().downcast_ref::<Column>()?;
            return Some(Self::Null(schema.index_of(col.name()).ok()?));
        }
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
            && binary.op() == &Operator::Eq
            && let Some(col) = binary.left().downcast_ref::<Column>()
            && let Some(lit) = binary.right().downcast_ref::<Literal>()
        {
            let column = schema.index_of(col.name()).ok()?;
            if schema.field(column).data_type().is_integer() {
                return Some(Self::IntegerEq {
                    column,
                    value: number(lit.value())?,
                });
            }
        }
        let mut column = None;
        let (mut lower, mut upper) = (f64::NEG_INFINITY, f64::INFINITY);
        for part in split_conjunction(expr) {
            let binary = part.downcast_ref::<BinaryExpr>()?;
            let col = binary.left().downcast_ref::<Column>()?;
            let i = schema.index_of(col.name()).ok()?;
            if !matches!(
                schema.field(i).data_type(),
                DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
            ) || column.is_some_and(|previous| previous != i)
            {
                return None;
            }
            column = Some(i);
            let value = number(binary.right().downcast_ref::<Literal>()?.value())?;
            match binary.op() {
                Operator::Gt | Operator::GtEq => lower = lower.max(value),
                Operator::Lt | Operator::LtEq => upper = upper.min(value),
                _ => return None,
            }
        }
        // An open-ended range is much more sensitive to outlier min/max values.
        (lower.is_finite() && upper.is_finite() && lower < upper).then_some(Self::TimeRange {
            column: column?,
            lower,
            upper,
        })
    }

    pub fn matches(&self, group: &RowGroupMetaData) -> Option<f64> {
        match *self {
            Self::Null(i) => Some(group.column(i).statistics()?.null_count_opt()? as f64),
            Self::IntegerEq { column, value } => {
                let (min, max) = numeric_range(group, column)?;
                Some(if value < min || value > max {
                    0.0
                } else {
                    group.num_rows() as f64 / (max - min + 1.0).max(1.0)
                })
            }
            Self::TimeRange {
                column,
                lower,
                upper,
            } => {
                let stats = group.column(column).statistics()?;
                let (min, max) = match stats {
                    Statistics::Int64(s) => (*s.min_opt()? as f64, *s.max_opt()? as f64),
                    Statistics::Int32(s) => (*s.min_opt()? as f64, *s.max_opt()? as f64),
                    _ => return None,
                };
                let fraction = if max > min {
                    ((max.min(upper) - min.max(lower)).max(0.0) / (max - min)).clamp(0.0, 1.0)
                } else {
                    f64::from(min >= lower && min <= upper)
                };
                Some(fraction * group.num_rows() as f64)
            }
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Null(_) => "null_count",
            Self::IntegerEq { .. } => "integer_domain_uniform",
            Self::TimeRange { .. } => "temporal_interpolation",
        }
    }

    pub fn temporal_range(&self, group: &RowGroupMetaData) -> Option<(f64, f64)> {
        if let Self::TimeRange { column, .. } = self {
            numeric_range(group, *column)
        } else {
            None
        }
    }
}

fn numeric_range(group: &RowGroupMetaData, column: usize) -> Option<(f64, f64)> {
    match group.column(column).statistics()? {
        Statistics::Int64(s) => Some((*s.min_opt()? as f64, *s.max_opt()? as f64)),
        Statistics::Int32(s) => Some((*s.min_opt()? as f64, *s.max_opt()? as f64)),
        _ => None,
    }
}

/// Identical full-domain ranges in every group provide no evidence of temporal
/// locality. Narrower group ranges support interpolation as a cost heuristic,
/// but cannot prove the order of individual records inside those groups.
pub fn temporal_locality(ranges: &[(f64, f64)]) -> bool {
    if ranges.len() < 2 {
        return false;
    }
    let min = ranges.iter().map(|r| r.0).fold(f64::INFINITY, f64::min);
    let max = ranges.iter().map(|r| r.1).fold(f64::NEG_INFINITY, f64::max);
    if max <= min {
        return false;
    }
    let mut widths: Vec<f64> = ranges.iter().map(|r| (r.1 - r.0) / (max - min)).collect();
    widths.sort_by(f64::total_cmp);
    widths[widths.len() / 2] < 0.75
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn overlapping_full_domain_groups_do_not_imply_clustering() {
        assert!(!temporal_locality(&[
            (0.0, 100.0),
            (0.0, 100.0),
            (0.0, 100.0)
        ]));
        assert!(!temporal_locality(&[(0.0, 100.0)]));
        assert!(temporal_locality(&[
            (0.0, 10.0),
            (9.0, 20.0),
            (0.0, 30.0),
            (15.0, 30.0)
        ]));
    }
}
