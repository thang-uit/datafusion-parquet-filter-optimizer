"""Sequential, randomized, reproducible experiments. No fabricated fallback rows."""

from __future__ import annotations

import fcntl
import json
import os
import platform
import random
import signal
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from functools import wraps
from pathlib import Path

import psutil

from .datasets import ROOT, sha256, verify_manifest
from .protocol import PROTOCOL
from .validation import equivalent


def _stop_worker(process):
    """Give database clients a chance to cancel their query, then force exit.

    A notebook interrupt must not leave a benchmark running in the background.
    SIGINT lets psycopg request server-side cancellation before closing its socket.
    """
    if process.poll() is not None:
        return
    try:
        process.send_signal(signal.SIGINT)
    except ProcessLookupError:
        return
    try:
        process.communicate(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.communicate()


def exclusive_experiment(function):
    """Prevent two notebooks in this workspace from contaminating each other's timings."""

    @wraps(function)
    def wrapped(*args, **kwargs):
        directory = ROOT / "results"
        directory.mkdir(exist_ok=True)
        with (directory / ".benchmark.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise RuntimeError("Another experiment is running in this workspace") from error
            return function(*args, **kwargs)

    return wrapped


STRATEGIES = ("default", "on", "off", "adaptive", "duckdb", "postgres", "batched")


def _code_revision():
    """Record both the Git revision and hashes, including dirty research builds."""
    try:
        revision = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip()
        dirty = bool(
            subprocess.check_output(
                ["git", "status", "--porcelain", "--untracked-files=normal"], cwd=ROOT, text=True
            ).strip()
        )
    except (OSError, subprocess.CalledProcessError):
        revision, dirty = None, None
    sources = sorted(
        [
            *ROOT.glob("crates/**/*.rs"),
            *ROOT.glob("crates/**/Cargo.toml"),
            *ROOT.glob("python/**/*.py"),
            ROOT / "Cargo.toml",
            ROOT / "pyproject.toml",
            *ROOT.glob("configs/*.json"),
        ]
    )
    return {
        "git_commit": revision,
        "dirty": dirty,
        "source_sha256": {str(p.relative_to(ROOT)): sha256(p) for p in sources},
    }


def execute(
    manifest: Path,
    query: Path,
    strategy: str,
    *,
    threads=PROTOCOL.threads,
    memory_mib=PROTOCOL.memory_mib,
    timeout=PROTOCOL.timeout_seconds,
    model: Path | None = None,
) -> dict:
    """Run one fresh process. Timeout kills that worker rather than hanging a notebook."""
    if strategy not in STRATEGIES:
        raise ValueError(f"Unsupported strategy: {strategy}")
    if strategy in {"duckdb", "postgres"}:
        command = [
            sys.executable,
            "-m",
            "pfbench.worker",
            "--engine",
            strategy,
            "--timeout-seconds",
            str(max(1, timeout - 5)),
        ]
    else:
        binary = ROOT / "target/release/parquet-filter-bench"
        if not binary.is_file():
            raise FileNotFoundError(
                "Build the Rust executable first: cargo build --release --locked"
            )
        command = [str(binary), "--strategy", strategy]
        if model is not None:
            command += ["--model", str(model.resolve())]
    command += [
        "--manifest",
        str(manifest.resolve()),
        "--sql",
        str(query.resolve()),
        "--threads",
        str(threads),
        "--memory-mib",
        str(memory_mib),
    ]
    started = time.perf_counter()
    done = threading.Event()
    peak = [0]
    with subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    ) as process:

        def observe():
            try:
                monitored = psutil.Process(process.pid)
                while not done.is_set():
                    peak[0] = max(peak[0], monitored.memory_info().rss)
                    done.wait(0.01)
            except psutil.NoSuchProcess:
                return

        observer = threading.Thread(target=observe, daemon=True)
        observer.start()
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt, SystemExit):
            _stop_worker(process)
            raise
        finally:
            done.set()
            observer.join()
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, command, stdout, stderr)
    payload = json.loads(stdout)
    payload["process_wall_ms"] = (time.perf_counter() - started) * 1000
    payload["peak_worker_rss_mib"] = peak[0] / 1024**2
    payload["rss_scope"] = "client_only" if strategy == "postgres" else "engine_process"
    return payload


@exclusive_experiment
def run_suite(
    manifest: Path,
    queries: Path,
    output: Path,
    *,
    strategies=None,
    repeats=PROTOCOL.repeats,
    warmups=PROTOCOL.warmups,
    threads=PROTOCOL.threads,
    memory_mib=PROTOCOL.memory_mib,
    timeout=PROTOCOL.timeout_seconds,
    seed=PROTOCOL.seed,
    model: Path | None = None,
    verbose: bool = False,
) -> Path:
    """Randomize engine order within each query/repetition to reduce ordering bias.

    Warmups are explicitly recorded, never plotted as measurements. OS caches are
    NOT flushed: this is a warm-cache experiment with fresh engine processes.
    """
    strategies = list(PROTOCOL.strategies if strategies is None else strategies)
    # Freeze the effective parameters in experiment.json even when the CLI
    # caller omits --model. A binary hash alone does not explain its coefficients.
    model = model or ROOT / "configs/model.json"
    if not strategies or len(set(strategies)) != len(strategies):
        raise ValueError("Strategies must be non-empty and distinct")
    if any(s not in STRATEGIES for s in strategies) or repeats < 1 or warmups < 0:
        raise ValueError("Invalid strategy or repetition count")
    if threads < 1 or memory_mib < 1 or timeout <= 0:
        raise ValueError("Resources and timeout must be positive")
    query_files = sorted(queries.glob("*.sql"))
    if not query_files:
        raise FileNotFoundError(f"No SQL files in {queries}")
    verify_manifest(manifest)
    output.mkdir(parents=True, exist_ok=False)
    (output / "plans").mkdir()
    # Workers must read the same inputs even if a developer edits the source
    # SQL/model while a long experiment is running. Freeze small inputs once.
    source_model = model.resolve()
    (output / "queries").mkdir()
    for query in query_files:
        (output / "queries" / query.name).write_bytes(query.read_bytes())
    query_files = sorted((output / "queries").glob("*.sql"))
    frozen_model = output / "model.json"
    frozen_model.write_bytes(model.read_bytes())
    model = frozen_model
    # A long PostgreSQL query in Docker can evict native engine pages from the
    # host cache. Keep the primary native comparison in one randomized cohort,
    # then run PostgreSQL separately. Record this choice instead of claiming all
    # engines were randomized together under identical storage conditions.
    native = [s for s in strategies if s != "postgres"]
    cohorts = ([native] if native else []) + ([["postgres"]] if "postgres" in strategies else [])
    metadata = {
        "created_utc": datetime.now(UTC).isoformat(),
        "code_revision": _code_revision(),
        "platform": platform.platform(),
        "architecture": platform.machine(),
        "python": platform.python_version(),
        "manifest": str(manifest.resolve()),
        "manifest_sha256": sha256(manifest),
        "strategies": strategies,
        "execution_cohorts": cohorts,
        "queries": {p.name: sha256(p) for p in query_files},
        "repeats": repeats,
        "warmups": warmups,
        "threads": threads,
        "memory_mib": memory_mib,
        "timeout_seconds": timeout,
        "seed": seed,
        "measurement_protocol": {
            "declared": PROTOCOL.snapshot(),
            "declared_sha256": PROTOCOL.signature(),
            "matches_declared": (repeats, warmups, threads, memory_mib, timeout, seed,
                                 tuple(strategies)) ==
                                (PROTOCOL.repeats, PROTOCOL.warmups, PROTOCOL.threads,
                                 PROTOCOL.memory_mib, PROTOCOL.timeout_seconds,
                                 PROTOCOL.seed, PROTOCOL.strategies),
        },
        "cache_protocol": "fresh processes; warmups; OS cache not flushed",
        "timing_scope": "registration + planning + execution; includes adaptive probe",
        "postgres_note": "native tables; work_mem is per operator; server RSS not measured",
        "model_sha256": sha256(model) if model else None,
        "model_source": str(source_model),
        "model": json.loads(model.read_text()) if model else "compiled default CostParameters",
        "cargo_lock_sha256": sha256(ROOT / "Cargo.lock"),
        "binary_sha256": sha256(ROOT / "target/release/parquet-filter-bench"),
        "python_lock_sha256": sha256(ROOT / "requirements.lock.txt"),
        "postgres_schema": os.environ.get("PFBENCH_PG_SCHEMA", "pfbench"),
    }
    (output / "experiment.json").write_text(json.dumps(metadata, indent=2))
    rng = random.Random(seed)
    mismatch_count = 0
    references = {}
    with (output / "runs.jsonl").open("w") as sink:
        for cohort in cohorts:
            for query in query_files:
                for repetition in range(-warmups, repeats):
                    order = cohort.copy()
                    rng.shuffle(order)
                    for strategy in order:
                        record = {
                            "query": query.stem,
                            "strategy": strategy,
                            "repetition": repetition,
                            "warmup": repetition < 0,
                        }
                        try:
                            result = execute(
                                manifest,
                                query,
                                strategy,
                                threads=threads,
                                memory_mib=memory_mib,
                                timeout=timeout,
                                model=model,
                            )
                            # Prefer upstream default as the reference. Pending results
                            # are checked after all strategies have run for this query.
                            plan = output / "plans" / f"{query.stem}-{strategy}-{repetition}.json"
                            plan.write_text(json.dumps(result, indent=2))
                            references.setdefault(query.stem, {})[strategy] = result
                            record.update(
                                {
                                    k: v
                                    for k, v in result.items()
                                    if k not in {"rows", "logical_plan", "physical_plan"}
                                }
                            )
                            record["status"] = "ok"
                            record["result_rows"] = len(result["rows"])
                        except subprocess.TimeoutExpired:
                            record.update(status="timeout", error=f"Exceeded {timeout}s")
                        except subprocess.CalledProcessError as error:
                            kind = "timeout" if "statement timeout" in error.stderr else "error"
                            record.update(status=kind, error=error.stderr[-4000:])
                        sink.write(json.dumps(record) + "\n")
                        sink.flush()
                        if verbose:
                            print(
                                f"{query.stem:8} {strategy:10} {repetition:3} {record['status']}",
                                flush=True,
                            )
                print(
                    f"{query.stem}: hoàn thành {len(cohort) * (repeats + warmups)} lượt", flush=True
                )
    # Validate EVERY saved repetition against one stable reference per query.
    # Keeping mismatches in the raw records prevents silent winner selection.
    validated = []
    for line in (output / "runs.jsonl").read_text().splitlines():
        record = json.loads(line)
        if record["status"] == "ok":
            results = references[record["query"]]
            reference_strategy = next(
                (s for s in ["default", "off", "on", "duckdb", "postgres"] if s in results), None
            )
            if reference_strategy is None:
                record.update(status="unverified", correct=False, reference_strategy=None)
                validated.append(record)
                continue
            reference = results[reference_strategy]
            record["reference_strategy"] = reference_strategy
            path = (
                output
                / "plans"
                / f"{record['query']}-{record['strategy']}-{record['repetition']}.json"
            )
            valid = equivalent(reference, json.loads(path.read_text()))
            record["correct"] = valid
            if not valid:
                record["status"] = "mismatch"
                mismatch_count += 1
        validated.append(record)
    # Preserve the complete raw log if validation or writing is interrupted.
    temporary = output / "runs.validated.jsonl.tmp"
    temporary.write_text("".join(json.dumps(r) + "\n" for r in validated))
    temporary.replace(output / "runs.jsonl")
    if mismatch_count:
        raise RuntimeError(f"{mismatch_count} result mismatches; inspect {output}")
    return output


def _standard_workloads() -> dict[str, tuple[Path, Path]]:
    return {
        "tpch": (ROOT / "data/tpch/sf-30/manifest.json", ROOT / "benchmarks/tpch/queries"),
        "taxi": (ROOT / "data/taxi/2025-02/manifest.json", ROOT / "data/workloads/taxi-2025-02"),
    }


def run_standard(output: Path, *, verbose: bool = False) -> dict[str, Path]:
    """Run both fixed workloads with one protocol and one frozen model.

    The current-result pointer is published only after both suites finish.
    An interrupted attempt keeps its partial logs without replacing a valid run.
    """
    workloads = _standard_workloads()
    for manifest, queries in workloads.values():
        if not manifest.is_file() or not list(queries.glob("*.sql")):
            raise FileNotFoundError(f"Prepare the fixed workload first: {manifest}")
    if json.loads(workloads["tpch"][0].read_text()).get("scale_factor") != 30:
        raise ValueError("The current study requires TPC-H SF30")
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    (output / "protocol.json").write_text(json.dumps(PROTOCOL.snapshot(), indent=2))
    frozen_model = output / "model.json"
    frozen_model.write_bytes((ROOT / "configs/model.json").read_bytes())
    runs = {}
    for name, (manifest, queries) in workloads.items():
        runs[name] = run_suite(manifest, queries, output / name,
            strategies=PROTOCOL.strategies, repeats=PROTOCOL.repeats,
            warmups=PROTOCOL.warmups, threads=PROTOCOL.threads,
            memory_mib=PROTOCOL.memory_mib, timeout=PROTOCOL.timeout_seconds,
            seed=PROTOCOL.seed, model=frozen_model, verbose=verbose)
    # A stable pointer gives the single notebook one current experiment to read.
    pointer = ROOT / "results/current.json"
    temporary = pointer.with_suffix(".json.tmp")
    temporary.write_text(json.dumps({"protocol_sha256": PROTOCOL.signature(),
                                     "runs": {name: str(path) for name, path in runs.items()}},
                                    indent=2))
    temporary.replace(pointer)
    return runs


def current_results() -> dict[str, Path]:
    """Reject stale results instead of showing numbers from another protocol/model."""
    pointer = ROOT / "results/current.json"
    if not pointer.is_file():
        raise FileNotFoundError("Run pfbench run-standard before reading current results")
    published = json.loads(pointer.read_text())
    if published["protocol_sha256"] != PROTOCOL.signature():
        raise ValueError("The measurement protocol changed. Run a new standard experiment")
    runs = {name: Path(path) for name, path in published["runs"].items()}
    if set(runs) != set(_standard_workloads()):
        raise ValueError("Current results must contain both fixed workloads")
    for name, (manifest, _) in _standard_workloads().items():
        metadata = json.loads((runs[name] / "experiment.json").read_text())
        declared = metadata["measurement_protocol"]
        if not declared["matches_declared"] or declared["declared_sha256"] != PROTOCOL.signature():
            raise ValueError(f"Nonstandard measurement protocol: {name}")
        actual = (metadata["repeats"], metadata["warmups"], metadata["threads"],
                  metadata["memory_mib"], metadata["timeout_seconds"], metadata["seed"],
                  tuple(metadata["strategies"]))
        expected = (PROTOCOL.repeats, PROTOCOL.warmups, PROTOCOL.threads,
                    PROTOCOL.memory_mib, PROTOCOL.timeout_seconds, PROTOCOL.seed,
                    PROTOCOL.strategies)
        if actual != expected:
            raise ValueError(f"Different actual measurement parameters: {name}")
        if metadata["model_sha256"] != sha256(ROOT / "configs/model.json"):
            raise ValueError(f"The current model differs from the measured model: {name}")
        if metadata["manifest_sha256"] != sha256(manifest):
            raise ValueError(f"The dataset manifest changed: {name}")
    return runs
