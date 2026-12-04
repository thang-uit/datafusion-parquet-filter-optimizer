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
        joins::HashJoinExec,
        statistics::{StatisticsArgs, StatisticsContext},
    },
};
use std::{collections::HashMap, sync::Arc};

pub type JoinEstimates = HashMap<u64, (f64, f64, f64)>;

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
            estimates.insert(id, (build_rows as f64, probe_rows as f64, domain));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(estimates)
}
