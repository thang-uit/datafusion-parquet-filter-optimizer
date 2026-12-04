"""Small CLI: data preparation and experiments share the notebook implementation."""

import argparse
from pathlib import Path

from . import datasets
from .experiments import run_standard, run_suite
from .protocol import PROTOCOL


def main():
    parser = argparse.ArgumentParser(description="Parquet filter optimization research lab")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("postgres-start")
    commands.add_parser("postgres-stop")
    tpch = commands.add_parser("prepare-tpch")
    tpch.add_argument("--output", type=Path, required=True)
    tpch.add_argument("--scale", type=float, default=30)
    tpch.add_argument("--threads", type=int, default=4)
    taxi = commands.add_parser("prepare-taxi")
    taxi.add_argument("--output", type=Path, required=True)
    taxi.add_argument("--months", nargs="+", default=["2025-02"])
    queries = commands.add_parser("fetch-tpch-queries")
    queries.add_argument("--output", type=Path, default=Path("benchmarks/tpch/queries"))
    taxi_queries = commands.add_parser("taxi-queries")
    taxi_queries.add_argument("--month", required=True)
    taxi_queries.add_argument("--output", type=Path, required=True)
    pg = commands.add_parser("load-postgres")
    pg.add_argument("--manifest", type=Path, required=True)
    pg.add_argument("--schema", default="pfbench")
    standard = commands.add_parser("run-standard")
    standard.add_argument("--output", type=Path, required=True)
    standard.add_argument("--verbose", action="store_true")
    run = commands.add_parser("run")
    run.add_argument("--manifest", type=Path, required=True)
    run.add_argument("--queries", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True)
    run.add_argument(
        "--strategies", nargs="+", default=list(PROTOCOL.strategies)
    )
    run.add_argument("--repeats", type=int, default=PROTOCOL.repeats)
    run.add_argument("--warmups", type=int, default=PROTOCOL.warmups)
    run.add_argument("--threads", type=int, default=PROTOCOL.threads)
    run.add_argument("--memory-mib", type=int, default=PROTOCOL.memory_mib)
    run.add_argument("--timeout", type=float, default=PROTOCOL.timeout_seconds)
    run.add_argument("--model", type=Path)
    run.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    options = vars(args).copy()
    options.pop("action")
    if args.action in {"postgres-start", "postgres-stop"}:
        from .local_postgres import start, stop

        (start if args.action == "postgres-start" else stop)()
    elif args.action == "prepare-tpch":
        print(datasets.prepare_tpch(options.pop("output"), **options))
    elif args.action == "prepare-taxi":
        print(datasets.prepare_taxi(options.pop("output"), options.pop("months")))
    elif args.action == "fetch-tpch-queries":
        datasets.fetch_tpch_queries(args.output)
    elif args.action == "taxi-queries":
        print(datasets.materialize_taxi_queries(args.month, args.output))
    elif args.action == "load-postgres":
        from .postgres import load

        load(args.manifest, args.schema)
    elif args.action == "run-standard":
        run_standard(**options)
    elif args.action == "run":
        run_suite(**options)


if __name__ == "__main__":
    main()
