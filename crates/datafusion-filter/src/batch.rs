//! Select the reader's materialization batch from projected Arrow type widths.
//! No data layout, SQL, thread count, memory-pool limit or answer is changed.
use datafusion::{
    common::{
        Result,
        tree_node::{Transformed, TreeNode},
    },
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource_parquet::source::ParquetSource;
use filter_cost::{CostParameters, batch_rows};
use std::sync::Arc;

pub fn resize_batches(
    plan: Arc<dyn ExecutionPlan>,
    params: &CostParameters,
) -> Result<Arc<dyn ExecutionPlan>> {
    if params.target_batch_bytes == 0 {
        return Ok(plan);
    }
    Ok(plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some((config, _source)) = scan.downcast_to_file_source::<ParquetSource>() else {
                return Ok(Transformed::no(node));
            };
            if config
                .statistics()
                .num_rows
                .get_value()
                .is_some_and(|n| *n <= 8192)
                || config.limit.is_some_and(|n| n <= 8192)
            {
                return Ok(Transformed::no(node));
            }
            let width = scan
                .schema()
                .fields()
                .iter()
                .map(|f| f.data_type().primitive_width().unwrap_or(32))
                .sum();
            let rows = batch_rows(width, params).expect("enabled batch budget");
            // FileScanConfig::open overrides the FileSource hint from its own
            // batch_size. Set the config override, otherwise execution silently
            // returns to the session's default 8192 rows.
            let mut config = config.clone();
            config.batch_size = Some(rows);
            Ok(Transformed::yes(
                DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
            ))
        })?
        .data)
}
