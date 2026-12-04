"""Regression checks for actual worker execution, including empty SQL output."""

import json

import duckdb
from pfbench.worker import run


def _fixture(tmp_path):
    folder = tmp_path / "sales"
    folder.mkdir()
    connection = duckdb.connect()
    connection.sql("SELECT 1::BIGINT AS key, 2.5::DOUBLE AS amount").write_parquet(
        str(folder / "part-0.parquet")
    )
    connection.close()
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"tables": {"sales": "sales"}}))
    return manifest


def test_empty_select_retains_column_names_and_types(tmp_path):
    manifest = _fixture(tmp_path)
    query = tmp_path / "empty.sql"
    query.write_text("SELECT amount FROM sales WHERE key = -1")
    output = run("duckdb", manifest, query, threads=1, memory_mib=128)
    assert output["columns"] == ["amount"]
    assert output["column_types"] == ["DOUBLE"]
    assert output["rows"] == []


def test_multi_statement_ddl_does_not_replace_last_select(tmp_path):
    manifest = _fixture(tmp_path)
    query = tmp_path / "view.sql"
    query.write_text(
        "CREATE VIEW v AS SELECT * FROM sales; SELECT sum(amount) AS total FROM v; DROP VIEW v;"
    )
    output = run("duckdb", manifest, query, threads=1, memory_mib=128)
    assert output["columns"] == ["total"]
    assert output["rows"] == [["2.5"]]
