"""Prepare reproducible input data; never modify an existing dataset silently."""

from __future__ import annotations

import hashlib
import json
import shutil
import urllib.request
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

TABLES = ("region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem")
ROOT = Path(__file__).resolve().parents[2]
UPSTREAM = "https://raw.githubusercontent.com/apache/datafusion/56.0.0/benchmarks/queries"


def sha256(path: Path) -> str:
    """Hash in bounded chunks so SF30 does not require loading files into RAM."""
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_manifest(manifest: Path) -> None:
    """Verify the complete snapshot before timing, including extra/missing files."""
    description = json.loads(manifest.read_text())
    expected = {str((manifest.parent / f["path"]).resolve()): f for f in description["files"]}
    actual = {
        str(p.resolve())
        for relative in description["tables"].values()
        for p in (manifest.parent / relative).glob("*.parquet")
    }
    if set(expected) != actual:
        raise ValueError("Input files differ from the frozen manifest")
    for path, record in expected.items():
        source = Path(path)
        if source.stat().st_size != record["bytes"] or sha256(source) != record["sha256"]:
            raise ValueError(f"Input checksum mismatch: {source}")


def download(url: str, path: Path) -> None:
    """Publish only a complete download. A failed download leaves no valid file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".partial")
    try:
        with urllib.request.urlopen(url, timeout=120) as source, temporary.open("wb") as target:
            shutil.copyfileobj(source, target, 1024 * 1024)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _manifest(folder: Path, tables: dict[str, str], provenance: dict) -> Path:
    files = []
    for table, relative in tables.items():
        for path in sorted((folder / relative).glob("*.parquet")):
            parquet = pq.ParquetFile(path)
            files.append(
                {
                    "table": table,
                    "path": str(path.relative_to(folder)),
                    "bytes": path.stat().st_size,
                    "sha256": sha256(path),
                    "rows": parquet.metadata.num_rows,
                    "row_groups": parquet.metadata.num_row_groups,
                }
            )
    target = folder / "manifest.json"
    target.write_text(json.dumps({"tables": tables, "files": files, **provenance}, indent=2))
    return target


def prepare_tpch(folder: Path, scale: float, threads: int = 4) -> Path:
    """Use DuckDB's TPC-H generator, then export ONE shared Parquet dataset.

    The generator version and Parquet layout are part of provenance. This is an
    analytical experiment using TPC-H data, not an official audited TPC result.
    Small fractional scale factors are explicitly marked as development inputs.
    """
    if scale <= 0 or threads < 1:
        raise ValueError("scale and threads must be positive")
    if folder.exists() and any(folder.iterdir()):
        raise FileExistsError(f"Dataset is not empty: {folder}")
    folder.mkdir(parents=True, exist_ok=True)
    # A persistent temporary DB lets large generators spill under a bounded budget.
    database = folder / "generation.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute(f"SET threads = {threads}")
        connection.execute("SET memory_limit = '2GB'")
        connection.execute("INSTALL tpch; LOAD tpch")
        connection.execute(f"CALL dbgen(sf={scale!r})")
        for table in TABLES:
            target = folder / table / "part-0.parquet"
            target.parent.mkdir(exist_ok=True)
            # Paths are bound as parameters, never interpolated as SQL identifiers.
            connection.execute(
                f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 131072)",
                [str(target.resolve())],
            )
    database.unlink()
    return _manifest(
        folder,
        {table: table for table in TABLES},
        {
            "dataset": "tpch",
            "scale_factor": scale,
            "generator": f"DuckDB {duckdb.__version__} tpch extension dbgen",
            "development_scale": scale not in {1, 10, 30, 100, 300, 1000},
            "compression": "zstd",
            "requested_row_group_rows": 131072,
        },
    )


def prepare_taxi(folder: Path, months: list[str]) -> Path:
    """Download original Yellow Taxi Parquet files without rewriting their layout."""
    import re

    if not months or len(set(months)) != len(months):
        raise ValueError("Provide at least one distinct YYYY-MM month")
    if any(not re.fullmatch(r"20\d{2}-(0[1-9]|1[0-2])", m) for m in months):
        raise ValueError("Months must have YYYY-MM format")
    if folder.exists() and any(folder.iterdir()):
        raise FileExistsError(f"Dataset is not empty: {folder}")
    sources = []
    for month in sorted(months):
        url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
        download(url, folder / "trips" / f"yellow_tripdata_{month}.parquet")
        sources.append(url)
    # Mixed schemas are surfaced early instead of silently coercing money/date columns.
    schemas = [pq.read_schema(p) for p in sorted((folder / "trips").glob("*.parquet"))]
    if any(not schemas[0].equals(s, check_metadata=False) for s in schemas[1:]):
        raise ValueError("Taxi months have different schemas; select a consistent snapshot")
    return _manifest(
        folder,
        {"trips": "trips"},
        {
            "dataset": "nyc-yellow-taxi",
            "months": sorted(months),
            "sources": sources,
            "source_page": "https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page",
            "layout": "original TLC Parquet files, unchanged",
        },
    )


def fetch_tpch_queries(destination: Path) -> None:
    """Retrieve the 22 SQL files at the exact DataFusion release tag."""
    if destination.exists() and list(destination.glob("q*.sql")):
        raise FileExistsError(f"Queries already exist: {destination}")
    hashes = {}
    for number in range(1, 23):
        path = destination / f"q{number:02d}.sql"
        download(f"{UPSTREAM}/q{number}.sql", path)
        hashes[path.name] = sha256(path)
    (destination / "provenance.json").write_text(
        json.dumps(
            {
                "source": UPSTREAM,
                "license": "Apache-2.0",
                "files": hashes,
                "note": "SQL dialect adaptations from Apache DataFusion benchmarks. No query text changes.",
            },
            indent=2,
        )
    )
