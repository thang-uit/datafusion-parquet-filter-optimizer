"""Load the shared Parquet snapshot into an explicitly named PostgreSQL schema."""

from __future__ import annotations

import json
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql


def _postgres_type(dtype: pa.DataType) -> str:
    """Preserve decimal precision. Reject unsupported types instead of narrowing."""
    if pa.types.is_signed_integer(dtype):
        return "BIGINT"
    if pa.types.is_unsigned_integer(dtype):
        return "NUMERIC(20,0)"
    if pa.types.is_floating(dtype):
        return "DOUBLE PRECISION"
    if pa.types.is_decimal(dtype):
        return f"NUMERIC({dtype.precision},{dtype.scale})"
    if pa.types.is_date(dtype):
        return "DATE"
    if pa.types.is_timestamp(dtype):
        if dtype.unit == "ns":
            raise ValueError("PostgreSQL has microsecond timestamp precision; normalize explicitly")
        return "TIMESTAMPTZ" if dtype.tz else "TIMESTAMP"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "TEXT"
    raise ValueError(f"Unsupported PostgreSQL input type: {dtype}")


def load(manifest: Path, schema: str = "pfbench") -> None:
    """Create a NEW schema transactionally. Existing schemas are never dropped.

    COPY uses bounded Arrow batches. No credentials enter manifests or Git.
    PostgreSQL loading/index creation time is separate from query measurements.
    """
    description = json.loads(manifest.read_text())
    from .local_postgres import dsn

    with psycopg.connect(dsn()) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        for table, relative in description["tables"].items():
            paths = sorted((manifest.parent / relative).glob("*.parquet"))
            arrow_schema = pq.read_schema(paths[0])
            fields = [
                sql.SQL("{} {}").format(sql.Identifier(f.name), sql.SQL(_postgres_type(f.type)))
                for f in arrow_schema
            ]
            name = sql.Identifier(schema, table)
            connection.execute(
                sql.SQL("CREATE TABLE {} ({})").format(name, sql.SQL(",").join(fields))
            )
            with connection.cursor().copy(sql.SQL("COPY {} FROM STDIN").format(name)) as copy:
                for path in paths:
                    for batch in pq.ParquetFile(path).iter_batches(batch_size=8192):
                        for row in zip(*(col.to_pylist() for col in batch.columns), strict=True):
                            copy.write_row(row)
            connection.execute(sql.SQL("ANALYZE {}").format(name))
