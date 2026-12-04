"""Report stable versions without mutating a locked experiment environment."""

import json
from urllib.request import Request, urlopen

for name, url, field in [
    ("DataFusion", "https://crates.io/api/v1/crates/datafusion", "crate"),
    ("DuckDB", "https://pypi.org/pypi/duckdb/json", "info"),
]:
    with urlopen(
        Request(url, headers={"User-Agent": "parquet-filter-lab"}), timeout=20
    ) as response:
        data = json.load(response)[field]
    print(name, data.get("max_stable_version", data.get("version")))
print("PostgreSQL: https://www.postgresql.org/support/versioning/")
