//! End-to-end regression checks against vanilla DataFusion on actual Parquet.
use datafusion::{
    arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
        util::pretty::pretty_format_batches,
    },
    execution::session_state::SessionStateBuilder,
    prelude::*,
};
use datafusion_filter::{DecisionLog, FilterOptimizer};
use filter_cost::CostParameters;
use parquet::arrow::ArrowWriter;
use std::{
    fs::File,
    sync::{Arc, Mutex},
};

async fn execute(path: &str, query: &str, strategy: &str) -> (String, DecisionLog) {
    let log: DecisionLog = Arc::new(Mutex::new(Vec::new()));
    let mut cfg = SessionConfig::new().with_target_partitions(2);
    cfg.options_mut().execution.parquet.pushdown_filters = strategy == "on";
    let mut state = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features();
    if strategy == "adaptive" {
        state = state.with_physical_optimizer_rule(Arc::new(FilterOptimizer::new(
            CostParameters {
                minimum_rows: 0,
                ..Default::default()
            },
            Arc::clone(&log),
        )));
    }
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_parquet("sales", path, ParquetReadOptions::default())
        .await
        .unwrap();
    let plan = ctx
        .sql(query)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    if strategy == "adaptive"
        && log.lock().unwrap().iter().any(|entry| {
            entry.decision.pushdown
                && entry
                    .features
                    .as_ref()
                    .is_some_and(|f| !f.residual_filter_required)
        })
    {
        let text = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(false)
            .to_string();
        assert!(
            !text.contains("FilterExec"),
            "exact reader must remove the redundant filter: {text}"
        );
    }
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap();
    (pretty_format_batches(&batches).unwrap().to_string(), log)
}

#[tokio::test]
async fn all_strategies_preserve_nulls_predicates_and_aggregates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input with spaces.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
        Field::new("description", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..20_000)),
            Arc::new(Int64Array::from_iter(
                (0..20_000).map(|i| if i % 7 == 0 { None } else { Some(i % 100) }),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..20_000).map(|i| format!("product {}", i % 10)),
            )),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_compression(parquet::basic::Compression::SNAPPY)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let queries = [
        "SELECT count(*), sum(amount) FROM sales WHERE id < 19",
        "SELECT count(*), sum(id) FROM sales WHERE amount IS NULL",
        "SELECT count(*), sum(amount) FROM sales WHERE id IN (3, 8, 11) OR amount > 98",
        "SELECT description, count(*) FROM sales WHERE amount BETWEEN 10 AND 30 GROUP BY description ORDER BY description",
        "SELECT id FROM sales WHERE amount IS NOT NULL ORDER BY id LIMIT 7",
        "SELECT count(*) FROM sales WHERE id < 0",
        "SELECT count(*), sum(amount) FROM sales",
    ];
    let mut observed_probe = false;
    for query in queries {
        let (reference, _) = execute(path.to_str().unwrap(), query, "off").await;
        for strategy in ["on", "adaptive"] {
            let (actual, log) = execute(path.to_str().unwrap(), query, strategy).await;
            assert_eq!(actual, reference, "{strategy}: {query}");
            observed_probe |= !log.lock().unwrap().is_empty();
        }
    }
    assert!(
        observed_probe,
        "the extension must actually inspect a Parquet scan"
    );
}

#[tokio::test]
async fn selected_pushdown_path_runs_and_preserves_results() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wide.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("description", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..300_000)),
            Arc::new(StringArray::from_iter_values(
                (0..300_000).map(|i| format!("{}-{i}", "x".repeat(128))),
            )),
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_compression(parquet::basic::Compression::SNAPPY)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let query = "SELECT count(*), sum(length(description)) FROM sales WHERE id < 100";
    let (expected, _) = execute(path.to_str().unwrap(), query, "off").await;
    let (actual, log) = execute(path.to_str().unwrap(), query, "adaptive").await;
    assert_eq!(actual, expected);
    assert!(
        log.lock()
            .unwrap()
            .iter()
            .any(|entry| entry.decision.pushdown),
        "test must exercise the enabled reader, not merely a fallback"
    );
}
