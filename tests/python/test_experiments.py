"""Mock workers test input immutability, not database performance."""

import json
import sys

from pfbench import experiments


def test_experiment_freezes_sql_and_model_before_any_worker(tmp_path, monkeypatch):
    monkeypatch.setattr(experiments, "ROOT", tmp_path)
    for name in ["Cargo.toml", "Cargo.lock", "pyproject.toml", "requirements.lock.txt"]:
        (tmp_path / name).write_text("unit-test fixture")
    binary = tmp_path / "target/release/parquet-filter-bench"
    binary.parent.mkdir(parents=True)
    binary.write_bytes(b"not executed by this test")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"tables": {}, "files": []}))
    queries = tmp_path / "source-queries"
    queries.mkdir()
    original_query = queries / "q01.sql"
    original_query.write_text("SELECT 1")
    original_model = tmp_path / "source-model.json"
    original_model.write_text('{"minimum_gain_fraction": 0.1}')
    calls = []

    def worker(manifest, query, strategy, **options):
        calls.append((query.read_text(), json.loads(options["model"].read_text())))
        # Simulate an editor saving source inputs during a long experiment.
        original_query.write_text("SELECT 999")
        original_model.write_text('{"minimum_gain_fraction": 0.9}')
        return {
            "columns": ["value"],
            "column_types": ["Int64"],
            "rows": [["1"]],
            "physical_plan": "",
            "logical_plan": "",
            "decisions": [],
        }

    monkeypatch.setattr(experiments, "execute", worker)
    output = tmp_path / "results/fixture"
    experiments.run_suite(
        manifest,
        queries,
        output,
        strategies=["default", "adaptive"],
        repeats=2,
        warmups=0,
        model=original_model,
    )
    assert len(calls) == 4
    assert all(sql == "SELECT 1" and model["minimum_gain_fraction"] == 0.1 for sql, model in calls)
    assert original_query.read_text() == "SELECT 999"  # Preserve editor changes.
    records = [json.loads(l) for l in (output / "runs.jsonl").read_text().splitlines()]
    assert all(r["correct"] and r["reference_strategy"] == "default" for r in records)
    assert not (output / "runs.validated.jsonl.tmp").exists()


def test_previous_strategy_executes_the_frozen_binary_and_model(tmp_path, monkeypatch):
    monkeypatch.setattr(experiments, "ROOT", tmp_path)
    # This fixture emits arguments, not database timings. In particular there
    # is no current Rust binary in tmp_path, so a mislabeled current run fails.
    binary = tmp_path / "previous-fixture"
    binary.write_text(f"#!{sys.executable}\nimport json,sys\nprint(json.dumps({{'args':sys.argv[1:]}}))\n")
    binary.chmod(0o700)
    model = tmp_path / "previous-model.json"
    model.write_text("{}")
    query = tmp_path / "query.sql"
    query.write_text("SELECT 1")
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    result = experiments.execute(manifest, query, "previous",
        previous_binary=binary, previous_model=model, timeout=10)
    assert result["strategy"] == "previous"
    assert result["args"][:4] == ["--strategy", "adaptive", "--model", str(model)]
