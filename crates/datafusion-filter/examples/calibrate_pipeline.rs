//! Independent Arrow-input microbenchmarks for downstream operator costs.
//! Report execution only; the full benchmark continues to include planning/IO.
use datafusion::{
    arrow::{
        array::{Decimal128Array, Int64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    physical_plan::collect,
    prelude::*,
};
use serde_json::json;
use std::{hint::black_box, sync::Arc, time::Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rows = 524_288;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Decimal128(15, 2), false),
    ]));
    let probe = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| (i % 16_384) as i64),
            )),
            Arc::new(
                Decimal128Array::from_iter_values((0..rows).map(|i| (i % 50 * 100) as i128))
                    .with_precision_and_scale(15, 2)?,
            ),
        ],
    )?;
    let build = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from_iter_values(
            (0..256).map(|i| i * 3571 % 1_000_003),
        ))],
    )?;
    let mut config = SessionConfig::new().with_target_partitions(1);
    config
        .options_mut()
        .optimizer
        .enable_join_dynamic_filter_pushdown = false;
    let context = SessionContext::new_with_config(config);
    context.register_batch("probe", probe)?;
    context.register_batch("build", build)?;
    let mut observations = Vec::new();
    for (name, sql) in [
        ("scan_sum", "SELECT sum(value) FROM probe"),
        (
            "hash_join",
            "SELECT sum(p.value) FROM probe p JOIN build b ON p.key=b.key",
        ),
        (
            "grouped_avg",
            "SELECT key, avg(value) FROM probe GROUP BY key",
        ),
    ] {
        let mut times = Vec::new();
        for trial in 0..10 {
            // Construct a fresh plan so a join cannot reuse its completed build.
            let plan = context.sql(sql).await?.create_physical_plan().await?;
            let start = Instant::now();
            black_box(collect(plan, context.task_ctx()).await?);
            let ns = start.elapsed().as_nanos() as f64 / rows as f64;
            if trial > 0 {
                times.push(ns);
            }
        }
        times.sort_by(f64::total_cmp);
        observations.push(
            json!({"operator": name, "median_ns_per_row": times[times.len()/2],
            "trials_ns_per_row": times}),
        );
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "datafusion": datafusion::DATAFUSION_VERSION, "rows": rows,
            "scope": "Arrow input; one thread; fresh plans; execution only; decimal128(15,2)",
            "observations": observations,
        }))?
    );
    Ok(())
}
