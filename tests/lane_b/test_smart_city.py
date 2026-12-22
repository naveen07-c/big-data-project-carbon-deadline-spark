"""Acceptance tests for data_pipeline.smart_city (Lane B, task B-02-carbon-csv).

Covers: timestamp normalization (epoch ints/floats/strings and ISO-8601
strings), malformed-row dropping, key lowercasing/stripping, sorting by
epoch, unknown-column passthrough, empty input.
"""
import csv
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from data_pipeline.smart_city import preprocess_smart_city_csv


def write_csv(path: Path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows)


def test_epoch_int_timestamps_normalized_to_float_and_sorted(tmp_path):
    p = tmp_path / "city_epoch.csv"
    write_csv(
        p,
        ["zone", "timestamp_epoch", "traffic_flow", "air_quality"],
        [
            ["DEL", "1750001800", "120", "88"],
            ["DEL", 1750000000, "90", "70"],
            ["MUM", "1750000900", "100", "75"],
        ],
    )
    rows = preprocess_smart_city_csv(str(p))
    assert [r["timestamp_epoch"] for r in rows] == [
        1750000000.0,
        1750000900.0,
        1750001800.0,
    ]
    assert all(isinstance(r["timestamp_epoch"], float) for r in rows)
    # Non-timestamp columns pass through unchanged (values not rewritten).
    assert rows[0]["zone"] == "DEL"
    assert rows[0]["traffic_flow"] == "90"
    assert rows[1]["air_quality"] == "75"


def test_iso_timestamp_strings_normalized(tmp_path):
    utc = timezone.utc
    ist = timezone(timedelta(hours=5, minutes=30))
    cases = {
        "2026-06-15T12:30:00Z": datetime(2026, 6, 15, 12, 30, 0, tzinfo=utc).timestamp(),
        "2026-06-15T18:00:00": datetime(2026, 6, 15, 18, 0, 0, tzinfo=utc).timestamp(),
        "2026-06-16T00:00:00+05:30": datetime(
            2026, 6, 16, 0, 0, 0, tzinfo=ist
        ).timestamp(),
    }
    p = tmp_path / "city_iso.csv"
    write_csv(p, ["timestamp", "traffic_flow"], [[k, "1"] for k in cases])

    rows = preprocess_smart_city_csv(str(p))
    assert len(rows) == 3
    got = sorted(r["timestamp_epoch"] for r in rows)
    assert got == pytest.approx(sorted(cases.values()))
    # Output uses the canonical key; the raw "timestamp" key is gone.
    for r in rows:
        assert "timestamp" not in r
        assert "timestamp_epoch" in r


def test_malformed_rows_dropped(tmp_path):
    p = tmp_path / "city_dirty.csv"
    iso_epoch = datetime(2026, 6, 15, 12, 30, 0, tzinfo=timezone.utc).timestamp()
    write_csv(
        p,
        ["timestamp", "zone"],
        [
            ["2026-06-15T12:30:00Z", "DEL"],  # keep (ISO)
            ["not-a-date", "DEL"],            # drop
            ["", "DEL"],                      # drop (empty)
            ["nan", "MUM"],                   # drop (non-finite)
            ["inf", "MUM"],                   # drop (non-finite)
            ["1750000000", "MUM"],            # keep (epoch string)
        ],
    )
    rows = preprocess_smart_city_csv(str(p))
    assert len(rows) == 2
    assert [r["timestamp_epoch"] for r in rows] == pytest.approx(
        sorted([iso_epoch, 1750000000.0])
    )


def test_keys_lowercased_and_stripped_values_unchanged(tmp_path):
    p = tmp_path / "city_keys.csv"
    write_csv(
        p,
        [" Zone ", "Timestamp_Epoch", "Air_Quality", "Custom_Field"],
        [[" DEL ", "1750000000", "88", "keep-me"]],
    )
    rows = preprocess_smart_city_csv(str(p))
    assert len(rows) == 1
    row = rows[0]
    assert set(row.keys()) == {"zone", "timestamp_epoch", "air_quality", "custom_field"}
    assert row["zone"] == " DEL "          # values untouched
    assert row["custom_field"] == "keep-me"
    assert row["timestamp_epoch"] == 1750000000.0


def test_unknown_columns_pass_through_unchanged(tmp_path):
    p = tmp_path / "city_unknown.csv"
    write_csv(
        p,
        ["timestamp_epoch", "some_new_sensor", "notes"],
        [
            ["1750000000", "42.5", "hello, world"],
            ["1750000900", "not-a-number", "second row"],
        ],
    )
    rows = preprocess_smart_city_csv(str(p))
    assert rows[0]["some_new_sensor"] == "42.5"
    assert rows[1]["some_new_sensor"] == "not-a-number"  # passthrough, no coercion
    assert rows[0]["notes"] == "hello, world"


def test_timestamp_epoch_preferred_when_both_present(tmp_path):
    p = tmp_path / "city_both.csv"
    write_csv(
        p,
        ["timestamp_epoch", "timestamp"],
        [
            ["1750000000", "2020-01-01T00:00:00Z"],  # epoch column wins
        ],
    )
    rows = preprocess_smart_city_csv(str(p))
    assert rows[0]["timestamp_epoch"] == 1750000000.0


def test_falls_back_to_timestamp_when_epoch_column_malformed(tmp_path):
    p = tmp_path / "city_fallback.csv"
    write_csv(
        p,
        ["timestamp_epoch", "timestamp"],
        [["garbage", "2026-06-15T12:30:00Z"]],
    )
    rows = preprocess_smart_city_csv(str(p))
    expected = datetime(2026, 6, 15, 12, 30, 0, tzinfo=timezone.utc).timestamp()
    assert rows[0]["timestamp_epoch"] == pytest.approx(expected)


def test_header_only_file_returns_empty_list(tmp_path):
    p = tmp_path / "city_empty.csv"
    write_csv(p, ["timestamp_epoch", "zone", "traffic_flow"], [])
    assert preprocess_smart_city_csv(str(p)) == []


def test_no_parseable_timestamps_returns_empty_list(tmp_path):
    p = tmp_path / "city_all_bad.csv"
    write_csv(p, ["timestamp", "zone"], [["abc", "DEL"], ["", "MUM"]])
    assert preprocess_smart_city_csv(str(p)) == []
