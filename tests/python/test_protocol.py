"""The official two-workload entry point must not silently change its protocol."""

import json

import pytest
from pfbench import experiments
from pfbench.protocol import PROTOCOL


def prepare_workloads(root, scale=30):
    for manifest, queries in [
        ("data/tpch/sf-30/manifest.json", "benchmarks/tpch/queries"),
        ("data/taxi/2025-02/manifest.json", "data/workloads/taxi-2025-02"),
    ]:
        path = root / manifest
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"scale_factor": scale}))
        folder = root / queries
        folder.mkdir(parents=True)
        (folder / "q.sql").write_text("SELECT 1")
    model = root / "configs/model.json"
    model.parent.mkdir()
    model.write_text('{"minimum_gain_fraction": 0.1}')
    return model


def test_standard_freezes_model_and_uses_identical_measurements(tmp_path, monkeypatch):
    monkeypatch.setattr(experiments, "ROOT", tmp_path)
    source_model = prepare_workloads(tmp_path)
    calls = []
    pointer = tmp_path / "results/current.json"

    def suite(manifest, queries, output, **options):
        assert not pointer.exists()  # Never publish the first workload alone.
        calls.append((options, json.loads(options["model"].read_text())))
        source_model.write_text('{"minimum_gain_fraction": 0.9}')
        return output

    monkeypatch.setattr(experiments, "run_suite", suite)
    runs = experiments.run_standard(tmp_path / "results/unified")
    assert len(calls) == 2
    expected = {
        "repeats": PROTOCOL.repeats,
        "warmups": PROTOCOL.warmups,
        "threads": PROTOCOL.threads,
        "memory_mib": PROTOCOL.memory_mib,
        "timeout": PROTOCOL.timeout_seconds,
        "seed": PROTOCOL.seed,
        "strategies": PROTOCOL.strategies,
    }
    for options, model in calls:
        assert {key: options[key] for key in expected} == expected
        assert model["minimum_gain_fraction"] == 0.1
    published = json.loads(pointer.read_text())
    assert published["runs"] == {name: str(path) for name, path in runs.items()}
    assert published["protocol_sha256"] == PROTOCOL.signature()


def test_failed_second_workload_keeps_previous_current_pointer(tmp_path, monkeypatch):
    monkeypatch.setattr(experiments, "ROOT", tmp_path)
    prepare_workloads(tmp_path)
    pointer = tmp_path / "results/current.json"
    pointer.parent.mkdir()
    pointer.write_text('{"existing": "do not overwrite"}')

    def suite(manifest, queries, output, **options):
        if "taxi" in str(manifest):
            raise RuntimeError("fixture interruption")
        return output

    monkeypatch.setattr(experiments, "run_suite", suite)
    with pytest.raises(RuntimeError, match="fixture interruption"):
        experiments.run_standard(tmp_path / "results/interrupted")
    assert json.loads(pointer.read_text()) == {"existing": "do not overwrite"}


def test_standard_rejects_a_different_scale_before_running(tmp_path, monkeypatch):
    monkeypatch.setattr(experiments, "ROOT", tmp_path)
    prepare_workloads(tmp_path, scale=1)
    output = tmp_path / "results/invalid"
    with pytest.raises(ValueError, match="SF30"):
        experiments.run_standard(output)
    assert not output.exists()


def test_current_results_rejects_a_stale_protocol(tmp_path, monkeypatch):
    monkeypatch.setattr(experiments, "ROOT", tmp_path)
    pointer = tmp_path / "results/current.json"
    pointer.parent.mkdir()
    pointer.write_text(json.dumps({"protocol_sha256": "obsolete", "runs": {}}))
    with pytest.raises(ValueError, match="protocol changed"):
        experiments.current_results()


def test_current_results_checks_actual_values_not_only_standard_flag(tmp_path, monkeypatch):
    monkeypatch.setattr(experiments, "ROOT", tmp_path)
    prepare_workloads(tmp_path)
    folders = {name: tmp_path / "results" / name for name in ["tpch", "taxi"]}
    for folder in folders.values():
        folder.mkdir(parents=True)
        metadata = {
            "measurement_protocol": {
                "matches_declared": True,
                "declared_sha256": PROTOCOL.signature(),
            },
            "repeats": PROTOCOL.repeats + 1,
            "warmups": PROTOCOL.warmups,
            "threads": PROTOCOL.threads,
            "memory_mib": PROTOCOL.memory_mib,
            "timeout_seconds": PROTOCOL.timeout_seconds,
            "seed": PROTOCOL.seed,
            "strategies": list(PROTOCOL.strategies),
        }
        (folder / "experiment.json").write_text(json.dumps(metadata))
    (tmp_path / "results/current.json").write_text(
        json.dumps(
            {
                "protocol_sha256": PROTOCOL.signature(),
                "runs": {name: str(folder) for name, folder in folders.items()},
            }
        )
    )
    with pytest.raises(ValueError, match="Different actual"):
        experiments.current_results()
