"""Isolated DuckDB/PostgreSQL workers. Stdout contains one JSON document."""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb


def _cell(value):
    if value is None:
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return str(value)


def run(
    engine: str,
    manifest: Path,
    query: Path,
    threads: int,
    memory_mib: int,
    timeout_seconds: float = 295,
) -> dict:
    """Time connection/registration and SQL execution, excluding JSON rendering."""
    description = json.loads(manifest.read_text())
    sql = query.read_text()
    started = time.perf_counter()
    if engine == "duckdb":
        connection = duckdb.connect()
        connection.execute(f"SET threads = {threads}")
        connection.execute(f"SET memory_limit = '{memory_mib}MiB'")
        for name, relative in description["tables"].items():
            path = (manifest.parent / relative).resolve()
            # Relation API quotes names and filenames safely.
            connection.read_parquet(str(path / "*.parquet")).create_view(name)
        version = duckdb.__version__
        plan = []
    elif engine == "postgres":
        import psycopg
        from psycopg import sql as psql

        from .local_postgres import dsn

        connection = psycopg.connect(dsn(), autocommit=True)
        schema = os.environ.get("PFBENCH_PG_SCHEMA", "pfbench")
        connection.execute(psql.SQL("SET search_path TO {}").format(psql.Identifier(schema)))
        connection.execute(f"SET max_parallel_workers_per_gather = {max(0, threads - 1)}")
        # PostgreSQL work_mem is per operator/worker, not a process RAM cap.
        # Report it separately; never claim it equals DataFusion's memory limit.
        connection.execute(f"SET work_mem = '{max(1, memory_mib // max(1, threads * 4))}MB'")
        connection.execute(f"SET statement_timeout = {int(timeout_seconds * 1000)}")
        version = connection.execute("SHOW server_version").fetchone()[0]
        plan = []
    else:
        raise ValueError(f"Unknown worker engine: {engine}")
    registration_ms = (time.perf_counter() - started) * 1000
    columns, column_types, rows = [], [], []
    t = time.perf_counter()
    try:
        for statement in duckdb.extract_statements(sql):
            cursor = connection.execute(statement.query)
            if cursor.description:
                fetched = cursor.fetchmany(100_001)
                if len(fetched) > 100_000:
                    raise ValueError("Result exceeds 100000 rows; use aggregate workloads")
                # DuckDB DDL returns a Count column but zero records. Retain Q15 SELECT.
                # An empty SELECT still has a schema. Do not confuse it with
                # DuckDB's empty Count result for CREATE/DROP in Q15.
                if fetched or statement.type == duckdb.StatementType.SELECT:
                    columns = [field[0] for field in cursor.description]
                    column_types = [str(field[1]) for field in cursor.description]
                    rows = fetched
        execution_ms = (time.perf_counter() - t) * 1000
        # Explain is diagnostic work, outside the timed query, for both engines.
        if len(duckdb.extract_statements(sql)) == 1:
            plan = connection.execute("EXPLAIN " + sql).fetchall()
    finally:
        connection.close()
    return {
        "engine": engine,
        "version": version,
        "strategy": engine,
        "threads": threads,
        "memory_mib": memory_mib,
        "memory_scope": "engine_limit" if engine == "duckdb" else "work_mem_per_operator",
        "registration_ms": registration_ms,
        "planning_ms": None,
        "execution_ms": execution_ms,
        "total_ms": registration_ms + execution_ms,
        "columns": columns,
        "column_types": column_types,
        "rows": [[_cell(v) for v in row] for row in rows],
        "logical_plan": "",
        "physical_plan": "\n".join(str(row[-1]) for row in plan),
        "decisions": [],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["duckdb", "postgres"], required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--sql", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-mib", type=int, default=1024)
    parser.add_argument("--timeout-seconds", type=float, default=295)
    args = parser.parse_args()
    print(
        json.dumps(
            run(
                args.engine,
                args.manifest,
                args.sql,
                args.threads,
                args.memory_mib,
                args.timeout_seconds,
            )
        )
    )


if __name__ == "__main__":
    main()
