"""Acceptance tests for telemetry.stage_logger (BD-01 Lane B, task B-01-rapl-reader)."""
import csv

import pytest

from contracts.interfaces import STAGE_ENERGY_COLUMNS
from telemetry.stage_logger import StageCsvLogger

ROW_KEYS = [c for c in STAGE_ENERGY_COLUMNS if c != "source"]


def make_row(stage_id="stage_1", energy_j=10.0, ts=1000.0):
    return {
        "timestamp_epoch": ts,
        "job_id": "job-0",
        "stage_id": stage_id,
        "attempt": 0,
        "duration_s": 12.5,
        "energy_j": energy_j,
        "cpu_time_s": 30.0,
        "num_tasks": 4,
    }


def read_rows(path):
    with open(path, newline="", encoding="utf-8") as fh:
        rows = list(csv.reader(fh))
    return rows[0], rows[1:]


@pytest.fixture()
def log_path(tmp_path):
    return str(tmp_path / "stage_energy.csv")


def test_file_not_created_until_first_write(log_path):
    import os
    logger = StageCsvLogger(log_path)
    assert not os.path.exists(log_path)
    logger.log_stage(make_row())
    assert os.path.exists(log_path)


def test_header_written_exactly_once_in_contract_order(log_path):
    logger = StageCsvLogger(log_path)
    logger.log_stage(make_row(stage_id="stage_1"))
    header, rows = read_rows(log_path)
    assert header == STAGE_ENERGY_COLUMNS
    assert header[-1] == "source"
    assert len(rows) == 1


def test_source_column_injected_with_default(log_path):
    logger = StageCsvLogger(log_path)
    logger.log_stage(make_row())
    _, rows = read_rows(log_path)
    assert rows[0][-1] == "rapl"  # default source


def test_source_column_custom(log_path):
    logger = StageCsvLogger(log_path, source="simulated")
    logger.log_stage(make_row())
    _, rows = read_rows(log_path)
    assert rows[0][-1] == "simulated"


def test_rows_appended_in_order_header_still_once(log_path):
    logger = StageCsvLogger(log_path)
    logger.log_stage(make_row(stage_id="stage_1", energy_j=1.0, ts=1000.0))
    logger.log_stage(make_row(stage_id="stage_2", energy_j=2.0, ts=1001.0))
    logger.log_stage(make_row(stage_id="stage_3", energy_j=3.0, ts=1002.0))
    header, rows = read_rows(log_path)
    assert header == STAGE_ENERGY_COLUMNS
    assert [r[header.index("stage_id")] for r in rows] == ["stage_1", "stage_2", "stage_3"]
    assert [float(r[header.index("energy_j")]) for r in rows] == [1.0, 2.0, 3.0]


def test_row_values_round_trip(log_path):
    logger = StageCsvLogger(log_path)
    row = make_row(stage_id="stage_7", energy_j=42.25, ts=1234.5)
    logger.log_stage(row)
    header, rows = read_rows(log_path)
    got = dict(zip(header, rows[0]))
    assert float(got["timestamp_epoch"]) == 1234.5
    assert got["job_id"] == "job-0"
    assert got["stage_id"] == "stage_7"
    assert int(got["attempt"]) == 0
    assert float(got["duration_s"]) == 12.5
    assert float(got["energy_j"]) == 42.25
    assert float(got["cpu_time_s"]) == 30.0
    assert int(got["num_tasks"]) == 4
    assert got["source"] == "rapl"


def test_caller_row_not_mutated(log_path):
    logger = StageCsvLogger(log_path)
    row = make_row()
    snapshot = dict(row)
    logger.log_stage(row)
    assert row == snapshot
    assert "source" not in row


def test_missing_key_raises(log_path):
    logger = StageCsvLogger(log_path)
    row = make_row()
    del row["energy_j"]
    with pytest.raises(ValueError):
        logger.log_stage(row)


def test_extra_key_raises(log_path):
    logger = StageCsvLogger(log_path)
    row = make_row()
    row["source"] = "rapl"  # source is logger-owned
    with pytest.raises(ValueError):
        logger.log_stage(row)


def test_invalid_row_type_raises(log_path):
    logger = StageCsvLogger(log_path)
    with pytest.raises(ValueError):
        logger.log_stage(["not", "a", "dict"])


def test_atomic_write_leaves_no_temp_files(log_path, tmp_path):
    logger = StageCsvLogger(log_path)
    for i in range(3):
        logger.log_stage(make_row(stage_id=f"stage_{i}"))
    import os
    leftovers = [
        p for p in os.listdir(tmp_path)
        if p != os.path.basename(log_path)
    ]
    assert leftovers == []


def test_creates_parent_directories(tmp_path):
    target = tmp_path / "nested" / "deeper" / "log.csv"
    logger = StageCsvLogger(str(target))
    logger.log_stage(make_row())
    assert target.is_file()
    header, rows = read_rows(str(target))
    assert header == STAGE_ENERGY_COLUMNS
    assert len(rows) == 1