"""Acceptance tests for data_pipeline.india_grid (Lane B, task B-02-carbon-csv).

Covers: header-name mapping with shuffled/extra columns; dropping negative/
NaN/inf CI, bad timestamps and duplicate epochs; sorting; source/zone
propagation and defaults; synthetic-trace determinism, formula and invariants
(ci_at clamping at both ends, interpolation between samples, resolution_s).
"""
import csv
import math
from pathlib import Path

import pytest

from contracts.interfaces import CarbonIntensityTrace
from data_pipeline.india_grid import load_clean_trace, make_synthetic_trace

CARBON_HEADER = [
    "timestamp_epoch",
    "zone",
    "carbon_intensity_gco2_per_kwh",
    "source",
]


def write_csv(path: Path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows)


# ---------------------------------------------------------------------------
# load_clean_trace
# ---------------------------------------------------------------------------


def test_header_name_mapping_shuffled_order_and_extra_columns(tmp_path):
    """Columns map by header name: shuffled order + extra columns ignored."""
    p = tmp_path / "trace_shuffled.csv"
    write_csv(
        p,
        [
            "source",
            "carbon_intensity_gco2_per_kwh",
            "renewable_pct",  # extra -> ignored
            "timestamp_epoch",
            "zone",
            "note",  # extra -> ignored
        ],
        [
            ["electricitymaps", "410.5", "38.1", "1750000000", "IN-WE", "x"],
            ["electricitymaps", "398.25", "40.0", "1749999000", "IN-WE", "y"],
        ],
    )
    trace = load_clean_trace(str(p))
    assert isinstance(trace, CarbonIntensityTrace)
    assert [pt.epoch_s for pt in trace.points] == [1749999000.0, 1750000000.0]
    assert [pt.ci_gco2_per_kwh for pt in trace.points] == [398.25, 410.5]
    assert trace.source == "electricitymaps"
    assert trace.zone == "IN-WE"


def test_drops_negative_nan_inf_ci_bad_timestamps_and_duplicate_epochs(tmp_path):
    p = tmp_path / "trace_dirty.csv"
    write_csv(
        p,
        CARBON_HEADER,
        [
            ["1750000000", "IN", "400", "csv"],        # keep
            ["1750000900", "IN", "-5", "csv"],         # negative CI -> drop
            ["1750001800", "IN", "nan", "csv"],        # non-finite CI -> drop
            ["1750002700", "IN", "inf", "csv"],        # non-finite CI -> drop
            ["not_a_timestamp", "IN", "410", "csv"],   # bad ts -> drop
            ["", "IN", "411", "csv"],                  # empty ts -> drop
            ["1750003600", "IN", "", "csv"],           # missing CI -> drop
            ["1750000000", "IN", "999", "csv"],        # duplicate epoch -> drop
            ["1749999100", "IN", "350.5", "csv"],      # keep (earlier epoch)
        ],
    )
    trace = load_clean_trace(str(p))
    assert [pt.epoch_s for pt in trace.points] == [1749999100.0, 1750000000.0]
    assert [pt.ci_gco2_per_kwh for pt in trace.points] == [350.5, 400.0]


def test_sorts_ascending_and_is_deterministic(tmp_path):
    rows = [
        ["1750001800", "IN", "420", "csv"],
        ["1750000000", "IN", "400", "csv"],
        ["1750000900", "IN", "410", "csv"],
    ]
    p = tmp_path / "trace_unsorted.csv"
    write_csv(p, CARBON_HEADER, rows)
    trace = load_clean_trace(str(p))
    epochs = [pt.epoch_s for pt in trace.points]
    assert epochs == sorted(epochs) == [1750000000.0, 1750000900.0, 1750001800.0]


def test_source_and_zone_defaults(tmp_path):
    """Missing source column -> "csv"; missing zone column -> "IN"."""
    p = tmp_path / "trace_minimal.csv"
    write_csv(
        p,
        ["timestamp_epoch", "carbon_intensity_gco2_per_kwh"],
        [["1750000000", "400"], ["1750000900", "410"]],
    )
    trace = load_clean_trace(str(p))
    assert trace.source == "csv"
    assert trace.zone == "IN"


def test_source_and_zone_from_file_values(tmp_path):
    p = tmp_path / "trace_zoned.csv"
    write_csv(
        p,
        CARBON_HEADER,
        [
            ["1750000000", "IN-WE", "400", "energymap.in"],
            ["1750000900", "IN-WE", "410", "energymap.in"],
        ],
    )
    trace = load_clean_trace(str(p))
    assert trace.source == "energymap.in"
    assert trace.zone == "IN-WE"


def test_blank_source_and_zone_cells_fall_back_to_defaults(tmp_path):
    p = tmp_path / "trace_blank_meta.csv"
    write_csv(
        p,
        CARBON_HEADER,
        [["1750000000", "  ", "400", "  "]],
    )
    trace = load_clean_trace(str(p))
    assert trace.source == "csv"
    assert trace.zone == "IN"


def test_loaded_trace_satisfies_invariants(tmp_path):
    """Sorted, no duplicate epochs, ci_at clamps + interpolates, resolution_s."""
    p = tmp_path / "trace_invariants.csv"
    write_csv(
        p,
        CARBON_HEADER,
        [
            ["1750000000", "IN", "400", "csv"],
            ["1750000900", "IN", "500", "csv"],
            ["1750001800", "IN", "300", "csv"],
            ["1750002700", "IN", "450", "csv"],
        ],
    )
    trace = load_clean_trace(str(p))
    epochs = [pt.epoch_s for pt in trace.points]
    cis = [pt.ci_gco2_per_kwh for pt in trace.points]

    # Invariants: sorted ascending, no duplicates.
    assert epochs == sorted(epochs)
    assert len(set(epochs)) == len(epochs)

    # Clamping outside the range at BOTH ends.
    assert trace.ci_at(epochs[0] - 1e9) == pytest.approx(cis[0])
    assert trace.ci_at(epochs[-1] + 1e9) == pytest.approx(cis[-1])
    # Endpoints themselves.
    assert trace.ci_at(epochs[0]) == pytest.approx(cis[0])
    assert trace.ci_at(epochs[-1]) == pytest.approx(cis[-1])

    # Linear interpolation between samples.
    mid = (epochs[0] + epochs[1]) / 2.0
    assert trace.ci_at(mid) == pytest.approx((cis[0] + cis[1]) / 2.0)
    quarter = epochs[0] + (epochs[1] - epochs[0]) * 0.25
    assert trace.ci_at(quarter) == pytest.approx(cis[0] + 0.25 * (cis[1] - cis[0]))

    # resolution_s = median gap.
    assert trace.resolution_s() == pytest.approx(900.0)


def test_no_valid_rows_raises_value_error(tmp_path):
    p = tmp_path / "trace_garbage.csv"
    write_csv(
        p,
        CARBON_HEADER,
        [
            ["abc", "IN", "400", "csv"],
            ["", "IN", "-1", "csv"],
            ["1750000000", "IN", "nan", "csv"],
        ],
    )
    with pytest.raises(ValueError):
        load_clean_trace(str(p))


def test_missing_required_column_raises_value_error(tmp_path):
    p = tmp_path / "trace_no_ci.csv"
    write_csv(p, ["timestamp_epoch", "zone"], [["1750000000", "IN"]])
    with pytest.raises(ValueError):
        load_clean_trace(str(p))


# ---------------------------------------------------------------------------
# make_synthetic_trace
# ---------------------------------------------------------------------------


def test_synthetic_trace_is_deterministic():
    a = make_synthetic_trace(1_750_000_000.0, 6.0)
    b = make_synthetic_trace(1_750_000_000.0, 6.0)
    assert a == b  # dataclass equality over zone/points/source
    assert a.zone == "IN"
    assert a.source == "synthetic"


def test_synthetic_trace_zone_propagates():
    trace = make_synthetic_trace(0.0, 1.0, zone="IN-WE")
    assert trace.zone == "IN-WE"


def test_synthetic_trace_sample_count_and_formula():
    trace = make_synthetic_trace(0.0, 12.0, resolution_s=900.0)
    # 12h / 15min -> 49 samples spanning [0, 43200].
    assert len(trace.points) == 49
    assert trace.points[0].epoch_s == pytest.approx(0.0)
    assert trace.points[-1].epoch_s == pytest.approx(43200.0)

    def expect(t):
        return 400.0 + 150.0 * math.sin(2.0 * math.pi * (t / 86400.0) - math.pi / 2.0)

    # sin(-pi/2) = -1 at t=0 -> base - amplitude; sin(pi/2) = +1 at t=43200.
    assert trace.points[0].ci_gco2_per_kwh == pytest.approx(400.0 - 150.0)
    assert trace.points[-1].ci_gco2_per_kwh == pytest.approx(400.0 + 150.0)
    # Every sample matches the closed form; ci_at matches at sample times.
    for pt in trace.points:
        assert pt.ci_gco2_per_kwh == pytest.approx(expect(pt.epoch_s))
        assert trace.ci_at(pt.epoch_s) == pytest.approx(pt.ci_gco2_per_kwh)


def test_synthetic_trace_custom_parameters():
    trace = make_synthetic_trace(
        1_750_000_000.0, 2.0, resolution_s=600.0, base_ci=300.0,
        amplitude=50.0, zone="IN-S",
    )
    assert len(trace.points) == 13  # 2h / 10min -> 13 samples
    for pt in trace.points:
        expect = 300.0 + 50.0 * math.sin(
            2.0 * math.pi * (pt.epoch_s / 86400.0) - math.pi / 2.0
        )
        assert pt.ci_gco2_per_kwh == pytest.approx(expect)
    assert trace.resolution_s() == pytest.approx(600.0)


def test_synthetic_trace_satisfies_invariants():
    res = 600.0
    trace = make_synthetic_trace(1_750_000_000.0, 24.0, resolution_s=res)
    epochs = [p.epoch_s for p in trace.points]
    cis = [p.ci_gco2_per_kwh for p in trace.points]

    # Sorted ascending, no duplicate epochs.
    assert epochs == sorted(epochs)
    assert len(set(epochs)) == len(epochs)

    # resolution_s = median gap == sampling resolution.
    assert trace.resolution_s() == pytest.approx(res)

    # Clamping at both ends.
    assert trace.ci_at(epochs[0] - 1e9) == pytest.approx(cis[0])
    assert trace.ci_at(epochs[-1] + 1e9) == pytest.approx(cis[-1])

    # Linear interpolation between consecutive samples.
    i = 10
    mid = (epochs[i] + epochs[i + 1]) / 2.0
    assert trace.ci_at(mid) == pytest.approx((cis[i] + cis[i + 1]) / 2.0)


def test_synthetic_trace_rejects_bad_arguments():
    with pytest.raises(ValueError):
        make_synthetic_trace(0.0, 0.0)
    with pytest.raises(ValueError):
        make_synthetic_trace(0.0, -1.0)
    with pytest.raises(ValueError):
        make_synthetic_trace(0.0, 1.0, resolution_s=0.0)
