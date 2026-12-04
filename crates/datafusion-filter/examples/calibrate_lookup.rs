//! Measure DataFusion's actual dynamic-filter expression on independent data.
//!
//! This does not time SQL from the evaluation workload. The join is executed
//! once to populate its dynamic filter, then the resulting expression is timed
//! on prebuilt Arrow batches. IO and join construction are intentionally outside
//! these micro timings; end-to-end experiments still include all of that work.
use datafusion::{
    arrow::{
        array::{Array, BooleanArray, Int64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::tree_node::{TreeNode, TreeNodeRecursion},
    physical_expr::PhysicalExpr,
    physical_plan::collect,
    prelude::*,
};
use datafusion_datasource::{file::FileSource, source::DataSourceExec};
use datafusion_datasource_parquet::source::ParquetSource;
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use serde_json::json;
use std::{fs::File, hint::black_box, sync::Arc, time::Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    // Different coprime strides distribute matches across the whole key domain.
    // A contiguous build prefix would mostly benchmark cheap min/max rejection.
    let domain = 1_000_003_i64;
    let probe_rows = 262_144;
    let probe = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..probe_rows as i64).map(|i| i * 373 % domain),
            )),
            Arc::new(Int64Array::from_iter_values(0..probe_rows as i64)),
        ],
    )?;
    let batches: Vec<_> = (0..probe_rows)
        .step_by(8192)
        .map(|i| probe.slice(i, 8192.min(probe_rows - i)))
        .collect();
    let write = |name: &str, batch: &RecordBatch| -> Result<_, Box<dyn std::error::Error>> {
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let path = temporary.path().join(format!("{name}.parquet"));
        let mut writer =
            ArrowWriter::try_new(File::create(&path)?, batch.schema(), Some(properties))?;
        writer.write(batch)?;
        writer.close()?;
        Ok(path)
    };
    let probe_path = write("probe", &probe)?;
    let mut observations = Vec::new();
    for build_rows in [32, 256, 4096, 16_384, 65_536, 131_072] {
        let build = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..build_rows).map(|i| i * 3571 % domain),
                )),
                Arc::new(Int64Array::from_iter_values(0..build_rows)),
            ],
        )?;
        let build_path = write("build", &build)?;
        let mut config = SessionConfig::new().with_target_partitions(1);
        config.options_mut().execution.parquet.pushdown_filters = true;
        let context = SessionContext::new_with_config(config);
        for (name, path) in [("probe", &probe_path), ("build", &build_path)] {
            context
                .register_parquet(
                    name,
                    path.to_str().ok_or("non-UTF8 path")?,
                    ParquetReadOptions::default(),
                )
                .await?;
        }
        let query = context
            .sql("SELECT count(*), sum(p.value) FROM probe p JOIN build b ON p.key=b.key")
            .await?;
        let plan = query.create_physical_plan().await?;
        collect(Arc::clone(&plan), context.task_ctx()).await?;
        let mut expression: Option<Arc<dyn PhysicalExpr>> = None;
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<DataSourceExec>()
                && let Some((config, source)) = scan.downcast_to_file_source::<ParquetSource>()
                && config
                    .file_groups
                    .iter()
                    .flat_map(|g| g.iter())
                    .any(|f| f.object_meta.location.as_ref().ends_with("probe.parquet"))
            {
                expression = source.filter();
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let expression = expression.ok_or("upstream plan produced no probe filter")?;
        let mut trials = Vec::new();
        let mut matches = 0;
        for trial in 0..10 {
            let started = Instant::now();
            let mut count = 0;
            for batch in &batches {
                let value = black_box(expression.evaluate(black_box(batch))?)
                    .into_array(batch.num_rows())?;
                let boolean = value
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or("nonboolean filter")?;
                // Inputs have no nulls, but retain the validity check in case a
                // future expression implementation changes its null behavior.
                count += (0..boolean.len())
                    .filter(|&i| boolean.is_valid(i) && boolean.value(i))
                    .count();
            }
            let ns_per_row = started.elapsed().as_nanos() as f64 / probe_rows as f64;
            if trial > 0 {
                trials.push(ns_per_row);
            }
            matches = black_box(count);
        }
        trials.sort_by(f64::total_cmp);
        observations.push(json!({
            "build_rows": build_rows, "probe_rows": probe_rows,
            "matches": matches, "median_ns_per_row": trials[trials.len()/2],
            "trials_ns_per_row": trials, "expression": expression.to_string(),
        }));
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "datafusion": datafusion::DATAFUSION_VERSION,
            "scope": "populated dynamic expression + boolean count; Arrow input; single thread",
            "observations": observations,
        }))?
    );
    Ok(())
}
