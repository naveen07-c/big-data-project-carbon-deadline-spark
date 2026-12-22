"""Acceptance tests for data_pipeline.dsfs (Lane B, task B-02-carbon-csv).

Covers: hot/cold split by energy threshold, >= boundary is hot, missing
energy_j treated as 0.0 (cold), stable order preservation, empty input,
no mutation of input rows.
"""
import pytest

from data_pipeline.dsfs import segregate


def test_hot_cold_split():
    rows = [
        {"stage_id": "a", "energy_j": 100.0},
        {"stage_id": "b", "energy_j": 10.0},
        {"stage_id": "c", "energy_j": 500.0},
        {"stage_id": "d", "energy_j": 99.999},
    ]
    hot, cold = segregate(rows, 100.0)
    assert [r["stage_id"] for r in hot] == ["a", "c"]
    assert [r["stage_id"] for r in cold] == ["b", "d"]


def test_threshold_boundary_is_hot():
    """energy_j == threshold must land in the hot list (>= semantics)."""
    rows = [{"stage_id": "x", "energy_j": 250.0}]
    hot, cold = segregate(rows, 250.0)
    assert len(hot) == 1
    assert hot[0]["stage_id"] == "x"
    assert cold == []


def test_missing_energy_j_treated_as_cold():
    rows = [
        {"stage_id": "a"},                        # key absent -> 0.0 -> cold
        {"stage_id": "b", "energy_j": None},      # None -> cold
        {"stage_id": "c", "energy_j": 0.0},       # explicit zero -> cold
        {"stage_id": "d", "energy_j": 100.0},     # hot
    ]
    hot, cold = segregate(rows, 100.0)
    assert [r["stage_id"] for r in hot] == ["d"]
    assert [r["stage_id"] for r in cold] == ["a", "b", "c"]


def test_stable_order_preserved_in_both_lists():
    rows = [
        {"id": i, "energy_j": 100.0 if i % 2 == 0 else 50.0}
        for i in range(10)
    ]
    hot, cold = segregate(rows, 100.0)
    assert [r["id"] for r in hot] == [0, 2, 4, 6, 8]
    assert [r["id"] for r in cold] == [1, 3, 5, 7, 9]


def test_empty_input():
    assert segregate([], 100.0) == ([], [])


def test_input_rows_not_mutated_and_referenced():
    rows = [{"stage_id": "a", "energy_j": 10.0, "extra": [1, 2]}]
    snapshot = [{"stage_id": "a", "energy_j": 10.0, "extra": [1, 2]}]
    hot, cold = segregate(rows, 100.0)
    assert rows == snapshot          # unchanged
    assert cold == [rows[0]]         # same dict object, not a copy
    assert cold[0] is rows[0]
    assert hot == []


def test_numeric_string_energy_coerced():
    """CSV-derived string energies are coerced; junk falls back to 0.0 (cold)."""
    rows = [
        {"stage_id": "a", "energy_j": "250"},    # -> 250.0 -> hot
        {"stage_id": "b", "energy_j": " 80 "},   # -> 80.0 -> cold
        {"stage_id": "c", "energy_j": "abc"},    # unparseable -> 0.0 -> cold
    ]
    hot, cold = segregate(rows, 100.0)
    assert [r["stage_id"] for r in hot] == ["a"]
    assert [r["stage_id"] for r in cold] == ["b", "c"]


def test_all_hot_and_all_cold():
    rows = [{"id": 1, "energy_j": 1000.0}, {"id": 2, "energy_j": 900.0}]
    hot, cold = segregate(rows, 500.0)
    assert len(hot) == 2 and cold == []

    rows = [{"id": 1, "energy_j": 1.0}, {"id": 2}]
    hot, cold = segregate(rows, 500.0)
    assert hot == [] and len(cold) == 2
