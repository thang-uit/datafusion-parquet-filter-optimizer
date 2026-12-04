//! The working-set choice must reach the actual Parquet reader, not only its
//! plan-time FileSource hint (which FileScanConfig can overwrite at open).
use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    execution::session_state::SessionStateBuilder,
    physical_plan::{collect, display::DisplayableExecutionPlan},
    prelude::*,
};
use datafusion_filter::{DecisionLog, FilterOptimizer};
use filter_cost::CostParameters;
use parquet::arrow::ArrowWriter;
use std::{
    fs::File,
    sync::{Arc, Mutex},
};

#[tokio::test]
async fn working_set_override_reaches_reader_and_preserves_aggregate() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("numbers.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..150000))],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let decisions: DecisionLog = Arc::new(Mutex::new(Vec::new()));
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(SessionConfig::new().with_target_partitions(1))
        .with_physical_optimizer_rule(Arc::new(FilterOptimizer::new(
            CostParameters {
                target_batch_bytes: 1024 * 1024,
                ..Default::default()
            },
            decisions,
        )))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_parquet(
        "numbers",
        path.to_str().unwrap(),
        ParquetReadOptions::default(),
    )
    .await
    .unwrap();
    let plan = ctx
        .sql("SELECT sum(id) AS total FROM numbers")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(plan.clone(), ctx.task_ctx()).await.unwrap();
    let actual = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(actual, 149999_i64 * 150000 / 2);
    let text = DisplayableExecutionPlan::with_metrics(plan.as_ref())
        .indent(true)
        .to_string();
    let reader = text
        .lines()
        .find(|line| line.contains("DataSourceExec:"))
        .unwrap();
    assert!(
        reader.contains("output_batches=3,"),
        "expected ceil(150000/65536)=3 batches: {reader}"
    );
}
