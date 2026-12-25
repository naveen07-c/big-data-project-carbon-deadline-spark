"""Acceptance tests for experiments.* (Lane B, task B-03-baselines-experiments).

Covers:
  - experiments.aggregate.summarize: per-scheduler mean wall_s / energy_j /
    gco2_total, deadline_miss_rate, mean carbon_reduction_pct (vs fifo), n —
    verified on hand-computed fixtures; empty input.
  - experiments.aggregate.results_to_csv: RESULTS_COLUMNS header, one row per
    result, booleans as "true"/"false", None deadline/carbon cells empty.
  - experiments.plots.make_plots: Agg backend (no display), writes exactly
    the 4 named PNGs into out_dir, returns sorted written paths.

Fixtures are built in-test from contracts.interfaces dataclasses ONLY
(no telemetry/ or data_pipeline/ imports — those are owned by parallel tasks).
"""
import csv
import os

import pytest

import matplotlib

from contracts.interfaces import RESULTS_COLUMNS, JobResult
from experiments.aggregate import summarize, results_to_csv
from experiments.plots import make_plots


# ---------------------------------------------------------------------------
# Fixture helpers
# ---------------------------------------------------------------------------

def jr(scheduler, wall_s, energy_j, gco2_total, deadline_met=True,
       deadline_s=None, avg_ci=300.0, carbon_reduction_pct=None,
       job_id="job_1"):
    return JobResult(
        job_id=job_id,
        scheduler=scheduler,
        wall_s=wall_s,
        energy_j=energy_j,
        gco2_total=gco2_total,
        deadline_s=deadline_s,
        deadline_met=deadline_met,
        avg_ci=avg_ci,
        carbon_reduction_pct=carbon_reduction_pct,
    )


# Hand-computed fixture set:
#   fifo: (wall 10, J 1000, gCO2 50, met)  + (wall 20, J 3000, gCO2 150, miss)
#   naive_carbon: (wall 30, J 2000, gCO2 40, met)
def fixture_results():
    return [
        jr("fifo", 10.0, 1000.0, 50.0, deadline_met=True),
        jr("fifo", 20.0, 3000.0, 150.0, deadline_met=False),
        jr("naive_carbon", 30.0, 2000.0, 40.0, deadline_met=True),
    ]


# ---------------------------------------------------------------------------
# experiments.aggregate.summarize
# ---------------------------------------------------------------------------

def test_summarize_hand_computed_stats():
    summaries = summarize(fixture_results())

    assert set(summaries.keys()) == {"fifo", "naive_carbon"}

    f = summaries["fifo"]
    assert f["mean_wall_s"] == pytest.approx(15.0)          # (10+20)/2
    assert f["mean_energy_j"] == pytest.approx(2000.0)      # (1000+3000)/2
    assert f["mean_gco2_total"] == pytest.approx(100.0)     # (50+150)/2
    assert f["deadline_miss_rate"] == pytest.approx(0.5)    # 1 of 2 missed
    assert f["n"] == 2
    # fifo vs itself -> 0% reduction.
    assert f["mean_carbon_reduction_pct"] == pytest.approx(0.0)

    n = summaries["naive_carbon"]
    assert n["mean_wall_s"] == pytest.approx(30.0)
    assert n["mean_energy_j"] == pytest.approx(2000.0)
    assert n["mean_gco2_total"] == pytest.approx(40.0)
    assert n["deadline_miss_rate"] == pytest.approx(0.0)
    assert n["n"] == 1
    # (fifo_mean 100 - naive_mean 40) / 100 * 100 = 60%.
    assert n["mean_carbon_reduction_pct"] == pytest.approx(60.0)


def test_summarize_mean_of_per_run_carbon_reduction():
    """When runs carry explicit carbon_reduction_pct, the summary averages them."""
    results = [
        jr("naive_carbon", 10.0, 1000.0, 90.0, carbon_reduction_pct=10.0),
        jr("naive_carbon", 20.0, 2000.0, 80.0, carbon_reduction_pct=20.0),
    ]
    s = summarize(results)["naive_carbon"]
    assert s["mean_carbon_reduction_pct"] == pytest.approx(15.0)
    assert s["n"] == 2


def test_summarize_empty_input():
    assert summarize([]) == {}


# ---------------------------------------------------------------------------
# experiments.aggregate.results_to_csv
# ---------------------------------------------------------------------------

def test_results_to_csv_header_and_rows(tmp_path):
    path = str(tmp_path / "results.csv")
    results = [
        jr("fifo", 12.5, 2500.0, 1.25, deadline_met=True,
           deadline_s=100.0, avg_ci=222.5, carbon_reduction_pct=12.5),
        jr("naive_carbon", 30.0, 2000.0, 0.5, deadline_met=False,
           deadline_s=None, avg_ci=111.0, carbon_reduction_pct=None),
    ]
    results_to_csv(results, path)

    with open(path, newline="") as fh:
        rows = list(csv.reader(fh))

    # Header matches the frozen contract, in order.
    assert rows[0] == list(RESULTS_COLUMNS)
    assert len(rows) == 1 + len(results)

    r0, r1 = rows[1], rows[2]
    assert r0[0] == "job_1" and r0[1] == "fifo"
    assert float(r0[2]) == pytest.approx(12.5)   # wall_s
    assert float(r0[3]) == pytest.approx(2500.0) # energy_j
    assert float(r0[4]) == pytest.approx(1.25)   # gco2_total
    assert float(r0[5]) == pytest.approx(100.0)  # deadline_s
    assert r0[6] == "true"                       # bool as "true"
    assert float(r0[7]) == pytest.approx(222.5)  # avg_ci
    assert float(r0[8]) == pytest.approx(12.5)   # carbon_reduction_pct

    # Second row: miss -> "false", None cells empty.
    assert r1[1] == "naive_carbon"
    assert r1[5] == ""
    assert r1[6] == "false"
    assert r1[8] == ""

    # Raw text sanity: exact lowercase boolean tokens present.
    text = open(path).read()
    assert ",true," in text or text.endswith("true") or ",true" in text
    assert "false" in text
    assert "True" not in text and "False" not in text  # never Python repr


def test_results_to_csv_empty_list_writes_header_only(tmp_path):
    path = str(tmp_path / "empty.csv")
    results_to_csv([], path)
    with open(path, newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows == [list(RESULTS_COLUMNS)]


# ---------------------------------------------------------------------------
# experiments.plots.make_plots
# ---------------------------------------------------------------------------

EXPECTED_PNGS = {
    "carbon_by_scheduler.png",
    "energy_by_scheduler.png",
    "makespan_by_scheduler.png",
    "deadline_miss_rate.png",
}


def test_plots_use_agg_backend():
    """The module must force Agg (no display required)."""
    assert matplotlib.get_backend().lower() == "agg"


def test_make_plots_writes_exactly_four_pngs(tmp_path):
    results = fixture_results()
    summaries = summarize(results)
    out_dir = str(tmp_path / "plots")

    paths = make_plots(summaries, results, out_dir)

    # Exactly the 4 contract-named files, nothing else.
    assert len(paths) == 4
    assert {os.path.basename(p) for p in paths} == EXPECTED_PNGS
    on_disk = sorted(p.name for p in os.scandir(out_dir) if p.is_file())
    assert sorted(EXPECTED_PNGS) == on_disk

    # Returned list is sorted and every path exists and is non-empty.
    assert paths == sorted(paths)
    for p in paths:
        assert os.path.isfile(p)
        assert os.path.getsize(p) > 0
        # Minimal PNG magic-number check.
        with open(p, "rb") as fh:
            assert fh.read(8) == b"\x89PNG\r\n\x1a\n"


def test_make_plots_creates_out_dir_and_is_deterministic(tmp_path):
    results = fixture_results()
    summaries = summarize(results)
    out_dir = str(tmp_path / "nested" / "deep" / "plots")
    assert not os.path.isdir(out_dir)

    p1 = make_plots(summaries, results, out_dir)
    p2 = make_plots(summaries, results, out_dir)  # re-run overwrites cleanly
    assert p1 == p2
    assert len([p for p in p1 if os.path.isfile(p)]) == 4
