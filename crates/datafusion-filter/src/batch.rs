//! Select the reader's materialization batch from projected Arrow type widths.
//! No data layout, SQL, thread count, memory-pool limit or answer is changed.
use datafusion::{
    common::{
        Result,
        tree_node::{Transformed, TreeNode},
    },
    physical_plan::{
        ExecutionPlan,
        filter::FilterExec,
        statistics::{StatisticsArgs, StatisticsContext},
    },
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
    let statistics = StatisticsContext::new();
    let args = StatisticsArgs::new();
    Ok(plan
        .transform_up(|node| {
            if let Some(filter) = node.downcast_ref::<FilterExec>() {
                let width = filter
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.data_type().primitive_width().unwrap_or(32))
                    .sum();
                let mut rows = batch_rows(width, params).expect("enabled batch budget");
                if let Ok(stats) = statistics.compute_arc(&node, &args)
                    && let Some(&expected) = stats.num_rows.get_value()
                {
                    // Do not wait for a large batch when a selective filter is
                    // only expected to emit a small result. Estimates affect
                    // buffering only, never which records are returned.
                    rows = rows.min(
                        expected
                            .max(8192)
                            .checked_next_power_of_two()
                            .unwrap_or(usize::MAX),
                    );
                }
                return Ok(Transformed::yes(
                    Arc::new(filter.with_batch_size(rows)?) as Arc<dyn ExecutionPlan>
                ));
            }
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some((config, _source)) = scan.downcast_to_file_source::<ParquetSource>() else {
                return Ok(Transformed::no(node));
            };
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
