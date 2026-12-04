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
            Self::TimeRange { .. } => "temporal_interpolation",
        }
    }
}
