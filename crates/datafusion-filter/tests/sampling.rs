//! Scoped workers must retain exactly the serial sample's rows and masks.
use datafusion::{
    arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::ScalarValue,
    logical_expr::Operator,
    physical_expr::{
        PhysicalExpr,
        expressions::{BinaryExpr, Column, Literal},
    },
};
use datafusion_filter::probe::{ProbeBudget, probe};
use filter_cost::CostParameters;
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use std::{fs::File, sync::Arc};

#[test]
fn parallel_windows_preserve_serial_observations() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sample.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..60_000)),
            Arc::new(StringArray::from_iter_values(
                (0..60_000).map(|i| format!("{}-{i}", "x".repeat(128))),
            )),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(20_000))
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let column = || Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
    let literal = |v| Arc::new(Literal::new(ScalarValue::Int64(Some(v)))) as Arc<dyn PhysicalExpr>;
    let predicate = Arc::new(BinaryExpr::new(
        Arc::new(BinaryExpr::new(column(), Operator::Gt, literal(5000))),
        Operator::And,
        Arc::new(BinaryExpr::new(column(), Operator::Lt, literal(55_000))),
    )) as Arc<dyn PhysicalExpr>;
    // Disable only the payoff floor: this is a sampler equivalence test, not a
    // claim that this small fixture should be probed in a real application.
    let parameters = CostParameters {
        minimum_rows: 0,
        minimum_probe_ns: 0.0,
        // Force entry into the sampler regardless of cold filesystem timing.
        // This fixture verifies identical masks, not the payoff predictor.
        decode_ns_per_byte: 1000.0,
        probe_ns_per_compressed_byte: 0.0,
        ..Default::default()
    };
    let serial = probe(
        std::slice::from_ref(&path),
        Arc::clone(&predicate),
        &[0, 1],
        &ProbeBudget {
            groups: 3,
            ..Default::default()
        },
        &parameters,
        1,
        None,
    )
    .unwrap();
    let parallel = probe(
        &[path],
        predicate,
        &[0, 1],
        &ProbeBudget {
            groups: 3,
            ..Default::default()
        },
        &parameters,
        3,
        None,
    )
    .unwrap();
    assert_eq!(serial.sample_rows, 1536);
    assert_eq!(serial.sample_rows, parallel.sample_rows);
    assert_eq!(serial.sample_matches, parallel.sample_matches);
    assert_eq!(serial.transition_fraction, parallel.transition_fraction);
    assert_eq!(serial.payload_bytes, parallel.payload_bytes);
    assert_eq!(parallel.parallelism, 3);
}
