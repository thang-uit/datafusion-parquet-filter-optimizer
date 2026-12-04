"""Calendar binding preserves structure and never overwrites edited SQL."""

import json

import pytest
from pfbench.datasets import materialize_taxi_queries


def test_calendar_window_moves_month_and_retains_days_and_hours(tmp_path):
    source = tmp_path / "templates"
    source.mkdir()
    sql = "SELECT count(*) FROM trips WHERE ts >= TIMESTAMP '2025-01-15 08:00:00' AND ts < TIMESTAMP '2025-01-15 09:00:00'"
    (source / "time.sql").write_text(sql)
    (source / "fare.sql").write_text("SELECT sum(tip_amount) FROM trips WHERE fare_amount > 200")
    output = materialize_taxi_queries("2025-02", tmp_path / "feb", source)
    assert (output / "time.sql").read_text() == sql.replace("2025-01-", "2025-02-")
    assert (output / "fare.sql").read_text() == (source / "fare.sql").read_text()
    assert json.loads((output / "provenance.json").read_text())["month"] == "2025-02"
    assert materialize_taxi_queries("2025-02", output, source) == output
    (output / "fare.sql").write_text("SELECT 2")
    with pytest.raises(FileExistsError):
        materialize_taxi_queries("2025-02", output, source)
    assert (output / "fare.sql").read_text() == "SELECT 2"


def test_invalid_calendar_month_creates_no_output(tmp_path):
    with pytest.raises(ValueError):
        materialize_taxi_queries("2025-13", tmp_path / "invalid")
    assert not (tmp_path / "invalid").exists()
