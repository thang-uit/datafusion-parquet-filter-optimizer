//! Exercise the estimate-driven dynamic-filter route, not just static predicates.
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

#[tokio::test]
async fn join_filter_uses_statistics_and_preserves_result() {
    let directory = tempfile::tempdir().unwrap();
    let product_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("brand", DataType::Utf8, false),
    ]));
    let products = RecordBatch::try_new(
        Arc::clone(&product_schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..10_000)),
            Arc::new(StringArray::from_iter_values(
                (0..10_000).map(|i| if i < 10 { "rare" } else { "common" }),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..10_000).map(|i| if i < 10 { "selected" } else { "other" }),
            )),
        ],
    )
    .unwrap();
    let sales_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let sales = RecordBatch::try_new(
        Arc::clone(&sales_schema),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..300_000).map(|i| i % 10_000),
            )),
            Arc::new(Int64Array::from_iter_values(0..300_000)),
        ],
    )
    .unwrap();
    for (name, schema, batch) in [
        ("products", product_schema, products),
        ("sales", sales_schema, sales),
    ] {
        let mut writer = ArrowWriter::try_new(
            File::create(directory.path().join(format!("{name}.parquet"))).unwrap(),
            schema,
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    for (query, expected_stages) in [
        (
            "SELECT count(*), sum(s.amount) FROM sales s JOIN products p ON s.key=p.key WHERE p.category='rare' AND p.brand='selected' AND s.amount < 250000",
            0,
        ),
        (
            "SELECT count(*), sum(s.amount) FROM sales s JOIN products p ON s.key=p.key WHERE p.category='rare' AND p.brand='selected'",
            0,
        ),
        (
            "SELECT count(*), sum(s.amount) FROM (SELECT key, sum(amount) AS amount FROM sales GROUP BY key) s JOIN products p ON s.key=p.key WHERE p.category='rare' AND p.brand='selected'",
            1,
        ),
    ] {
        let mut reference = None;
        for adaptive in [false, true] {
            let log: DecisionLog = Arc::new(Mutex::new(Vec::new()));
            let mut state = SessionStateBuilder::new()
                .with_config(SessionConfig::new().with_target_partitions(2))
                .with_default_features();
            if adaptive {
                state = state.with_physical_optimizer_rule(Arc::new(FilterOptimizer::new(
                    CostParameters {
                        minimum_rows: 0,
                        // The upstream estimator assigns this deliberately tiny
                        // fixture 20% key coverage. Relax only the test threshold
                        // to exercise the enabled reader path and check its answer.
                        maximum_dynamic_keep_fraction: 0.25,
                        join_probe_ns_per_row: 30.0,
                        ..Default::default()
                    },
                    Arc::clone(&log),
                )));
            }
            let ctx = SessionContext::new_with_state(state.build());
            for name in ["products", "sales"] {
                ctx.register_parquet(
                    name,
                    directory
                        .path()
                        .join(format!("{name}.parquet"))
                        .to_str()
                        .unwrap(),
                    ParquetReadOptions::default(),
                )
                .await
                .unwrap();
            }
            let result = ctx.sql(query).await.unwrap().collect().await.unwrap();
            let text = pretty_format_batches(&result).unwrap().to_string();
            if adaptive {
                assert_eq!(Some(text), reference);
                let records = log.lock().unwrap();
                assert!(
                    records.iter().any(|r| r
                        .join_estimate
                        .as_ref()
                        .is_some_and(|e| e.aggregate_stages == expected_stages)
                        && r.decision.pushdown),
                    "expected a selected join filter, got {records:#?}"
                );
            } else {
                reference = Some(text);
            }
        }
    }
}
