"""Tests for integration.spark_harness (Layer 1 — no pyspark required).

Covers: lenient event-log parsing (nested/flat/legacy/garbage), feeding the
REAL SparkStageListenerHook, manifest matching, DAG construction, the fifo vs
bd01 comparison wiring, artifact writing (CSV/XML/JSON/plots/report), and the
--skip-spark CLI smoke path. The real-Spark path (run_workload /
capture_profiles) is exercised manually via the CLI demo, not in pytest.
"""
import json
import os
import xml.etree.ElementTree as ET

import pytest

from contracts.interfaces import RESULTS_COLUMNS, STAGE_ENERGY_COLUMNS
from integration.spark_harness import (
    DEMO_MANIFEST,
    SYNTHETIC_RECORDS,
    build_dag,
    completed_records,
    demo_trace_and_now,
    durations_from_rows,
    feed_hook,
    main,
    match_manifest,
    parse_event_log,
    plan_to_job_result,
    run_comparison,
    write_artifacts,
)

# --------------------------------------------------------------------------
# Fixtures: a realistic Spark event log (mixed shapes on purpose)
# --------------------------------------------------------------------------

EVENTLOG_LINES = [
    # non-stage event (app start) — must be ignored
    json.dumps({"Event": "spark.sparkContext.appStarted",
                "Spark Version": "3.5.10"}),
    # nested shape: full stage record on one line (completed)
    json.dumps({"Event": "spark.stage",
                "Stage Info": {"Stage ID": 0,
                               "Stage Name": "reduce at f.py:10",
                               "Num Tasks": 4,
                               "Submission Time": 1000.0,
                               "Completion Time": 6000.0},
                "Task Metrics": {"Executor Cpu Time": 8_000_000_000.0}}),
    # flat shape: submitted-only line ...
    json.dumps({"Event": "spark.stage", "Stage ID": 1,
                "Stage Name": "join at f.py:20", "Num Tasks": 4,
                "Submission Time": 6100.0}),
    # ... completed on a later line (merged per stage id)
    json.dumps({"Event": "spark.stage", "Stage ID": 1,
                "Stage Name": "join at f.py:20", "Num Tasks": 4,
                "Submission Time": 6100.0, "Completion Time": 11100.0}),
    # garbage — must be skipped silently
    "this is not json{{{",
    # legacy Spark 2.x-style event name; parsing keys off stage id, not name
    json.dumps({"Event": "SparkListenerStageCompleted",
                "Stage Info": {"Stage ID": 2,
                               "Stage Name": "mapPartitions at f.py:30",
                               "Num Tasks": 2,
                               "Submission Time": 11200.0,
                               "Completion Time": 14300.0}}),
    # job event without stage id — ignored
    json.dumps({"Event": "spark.jobEnd", "Job ID": 0}),
]


@pytest.fixture
def eventlog_file(tmp_path):
    p = tmp_path / "app-20261222000000-0000.log"
    p.write_text("\n".join(EVENTLOG_LINES) + "\n", encoding="utf-8")
    return str(p)


def _fixture_comparison(log_path):
    records = parse_event_log(log_path)
    _, rows = feed_hook(records, job_id="cmp")
    mapping, unmapped = match_manifest(DEMO_MANIFEST, records)
    dag = build_dag(DEMO_MANIFEST, mapping, records, rows)
    durations = durations_from_rows(rows)
    trace, now = demo_trace_and_now(now_epoch=1_800_000_000.0)
    comp = run_comparison(dag, durations, trace, now, "cmp-job")
    return comp, mapping, unmapped, rows, dag, durations, trace, now


# --------------------------------------------------------------------------
# parse_event_log
# --------------------------------------------------------------------------

def test_parse_event_log_merges_shapes_and_skips_garbage(eventlog_file):
    records = parse_event_log(eventlog_file)
    assert [r["stage_id"] for r in records] == [0, 1, 2]

    r0 = records[0]
    assert r0["name"] == "reduce at f.py:10"
    assert r0["num_tasks"] == 4
    assert r0["submission_ms"] == 1000.0
    assert r0["completion_ms"] == 6000.0
    assert r0["completed"] is True
    assert r0["task_metrics"].get("Executor Cpu Time") == 8_000_000_000.0

    # stage 1: submitted line merged with the later completed line
    r1 = records[1]
    assert r1["completed"] is True
    assert r1["submission_ms"] == 6100.0
    assert r1["completion_ms"] == 11100.0

    # stage 2: legacy event-name shape parsed via Stage Info
    r2 = records[2]
    assert r2["name"] == "mapPartitions at f.py:30"
    assert r2["completion_ms"] == 14300.0


def test_parse_real_spark_number_of_tasks_schema(tmp_path):
    """Real Spark 3.5 event logs use 'Number of Tasks' (verified against a
    captured local-mode event log), not the listener-API 'Num Tasks'."""
    p = tmp_path / "real_schema.log"
    p.write_text(json.dumps({
        "Event": "spark.stage",
        "Stage Info": {"Stage ID": 9, "Stage Attempt ID": 0,
                       "Stage Name": "reduceByKey at f.py:612",
                       "Number of Tasks": 8,
                       "Submission Time": 1000.0, "Completion Time": 5954.0},
    }) + "\n", encoding="utf-8")
    rec = parse_event_log(str(p))[0]
    assert rec["num_tasks"] == 8
    assert rec["completed"] is True
    _, rows = feed_hook([rec], job_id="t")
    assert rows[0]["num_tasks"] == 8
    assert rows[0]["duration_s"] == pytest.approx(4.954)


def test_completed_records_filters_incomplete(tmp_path):
    p = tmp_path / "partial.log"
    p.write_text(json.dumps({"Stage Info": {"Stage ID": 7,
                                            "Stage Name": "x",
                                            "Num Tasks": 1,
                                            "Submission Time": 1.0}}) + "\n",
                 encoding="utf-8")
    records = parse_event_log(str(p))
    assert len(records) == 1
    assert records[0]["completed"] is False
    assert completed_records(records) == []


# --------------------------------------------------------------------------
# feed_hook: real hook, real row contract
# --------------------------------------------------------------------------

def test_feed_hook_rows_match_contract(eventlog_file):
    records = completed_records(parse_event_log(eventlog_file))
    hook, rows = feed_hook(records, job_id="test-job")
    assert len(rows) == 3
    for row in rows:
        assert list(row.keys()) == STAGE_ENERGY_COLUMNS
        assert row["source"] == "simulated"
        assert row["job_id"] == "test-job"

    by_id = {r["stage_id"]: r for r in rows}
    # durations from real ms timestamps: (6000-1000)/1000 = 5.0 s
    assert by_id["0"]["duration_s"] == pytest.approx(5.0)
    assert by_id["1"]["duration_s"] == pytest.approx(5.0)
    assert by_id["2"]["duration_s"] == pytest.approx(3.1)
    # energy model: duration_s * 200 W
    assert by_id["0"]["energy_j"] == pytest.approx(1000.0)
    assert by_id["2"]["energy_j"] == pytest.approx(620.0)
    # cpu_time_s from Task Metrics ns -> s
    assert by_id["0"]["cpu_time_s"] == pytest.approx(8.0)
    # profiler fed
    assert hook.profiler.is_observed("0")


# --------------------------------------------------------------------------
# manifest matching + DAG
# --------------------------------------------------------------------------

def test_match_manifest_on_fixture(eventlog_file):
    records = parse_event_log(eventlog_file)
    mapping, unmapped = match_manifest(DEMO_MANIFEST, records)
    assert mapping == {"agg": 0, "join": 1, "finalize": 2}
    assert unmapped == []


def test_match_manifest_synthetic_has_unmapped():
    mapping, unmapped = match_manifest(DEMO_MANIFEST, SYNTHETIC_RECORDS)
    assert mapping == {"agg": 0, "join": 1, "finalize": 2}
    # stage 3 ("count at synthetic:4") loses the race for 'finalize'
    # (the mapPartitions stage completes earlier) and stays unmapped
    assert [r["stage_id"] for r in unmapped] == [3]


def test_build_dag_structure(eventlog_file):
    records = parse_event_log(eventlog_file)
    _, rows = feed_hook(records, job_id="t")
    mapping, _ = match_manifest(DEMO_MANIFEST, records)
    dag = build_dag(DEMO_MANIFEST, mapping, records, rows)

    assert sorted(dag.stage_ids()) == ["stage_0", "stage_1", "stage_2"]
    assert sorted(dag.edges) == [("stage_0", "stage_1"), ("stage_1", "stage_2")]
    s0 = dag.get_stage("stage_0")
    assert s0.num_tasks == 4
    assert s0.est_duration_s == pytest.approx(5.0)
    assert s0.energy_j == pytest.approx(1000.0)
    assert s0.deferrable is True
    assert dag.get_stage("stage_2").deferrable is False  # finalize


def test_durations_from_rows(eventlog_file):
    records = parse_event_log(eventlog_file)
    _, rows = feed_hook(records)
    d = durations_from_rows(rows)
    assert d == {"stage_0": pytest.approx(5.0),
                 "stage_1": pytest.approx(5.0),
                 "stage_2": pytest.approx(3.1)}


# --------------------------------------------------------------------------
# comparison wiring (Layer 1, synthetic trace)
# --------------------------------------------------------------------------

def test_run_comparison_structure(eventlog_file):
    comp, mapping, unmapped, rows, dag, durations, trace, now = \
        _fixture_comparison(eventlog_file)
    fifo, plan, bd01 = comp["fifo"], comp["plan"], comp["bd01"]

    assert fifo.scheduler == "fifo"
    assert bd01.scheduler == "bd01_carbon_deadline"
    assert fifo.wall_s > 0 and fifo.energy_j > 0 and fifo.gco2_total > 0
    assert plan.decisions, "BD-01 plan must contain a decision per stage"
    assert {d.stage_id for d in plan.decisions} == set(dag.stage_ids())
    # gCO2 consistency: plan total vs decisions
    assert plan.total_expected_gco2 == pytest.approx(
        sum(d.expected_gco2 for d in plan.decisions), rel=1e-6)
    # reduction pct arithmetic (None-safe)
    if bd01.carbon_reduction_pct is not None:
        assert bd01.carbon_reduction_pct == pytest.approx(
            (fifo.gco2_total - bd01.gco2_total) / fifo.gco2_total * 100.0)
    assert set(comp["summaries"].keys()) >= {"fifo", "bd01_carbon_deadline"}


def test_plan_to_job_result_arithmetic():
    from contracts.interfaces import DeferralDecision, SchedulePlan

    plan = SchedulePlan(
        decisions=[
            DeferralDecision(stage_id="stage_0", action="run_now",
                             expected_ci=400.0, expected_energy_j=1000.0,
                             expected_gco2=1000.0 / 3.6e6 * 400.0),
            DeferralDecision(stage_id="stage_1", action="defer_until",
                             defer_until_epoch=123.0, expected_ci=200.0,
                             expected_energy_j=500.0,
                             expected_gco2=500.0 / 3.6e6 * 200.0),
        ],
        total_expected_gco2=1000.0 / 3.6e6 * 400.0 + 500.0 / 3.6e6 * 200.0,
        total_expected_energy_j=1500.0,
        makespan_s=42.0,
        deadline_misses=0,
    )
    jr = plan_to_job_result(plan, "job-x")
    assert jr.scheduler == "bd01_carbon_deadline"
    assert jr.wall_s == 42.0
    assert jr.energy_j == 1500.0
    assert jr.deadline_met is True
    # energy-weighted avg CI: (400*1000 + 200*500) / 1500
    assert jr.avg_ci == pytest.approx((400 * 1000 + 200 * 500) / 1500.0)


# --------------------------------------------------------------------------
# artifacts
# --------------------------------------------------------------------------

def test_write_artifacts(eventlog_file, tmp_path):
    comp, mapping, unmapped, rows, dag, durations, trace, now = \
        _fixture_comparison(eventlog_file)
    out = str(tmp_path / "art")
    written = write_artifacts(out, comp, mapping, unmapped, rows, trace, now,
                              mode="test-mode", extra={"pyspark": "3.5.10"})
    names = {p.split(os.sep)[-1] for p in written}
    assert {"results.csv", "summary.json", "fairscheduler.xml",
            "executor_plan.json", "stage_energy.csv", "demo_report.md"} <= names

    # results.csv header + boolean tokens
    with open(os.path.join(out, "results.csv"), encoding="utf-8") as fh:
        header = fh.readline().strip().split(",")
        body = fh.read()
    assert header == RESULTS_COLUMNS
    assert ("true" in body or "false" in body)

    # fairscheduler.xml well-formed with pools
    tree = ET.parse(os.path.join(out, "fairscheduler.xml"))
    assert tree.getroot().tag == "allocations"  # FAIR scheduler root element
    assert tree.getroot().findall(".//pool")

    # summary.json valid
    with open(os.path.join(out, "summary.json"), encoding="utf-8") as fh:
        summary = json.load(fh)
    assert summary["mode"] == "test-mode"
    assert "fifo" in summary and "bd01" in summary

    # stage_energy.csv header via real StageCsvLogger
    with open(os.path.join(out, "stage_energy.csv"), encoding="utf-8") as fh:
        cols = fh.readline().strip().split(",")
    assert cols == STAGE_ENERGY_COLUMNS

    # plots: matplotlib available on this host -> 4 PNGs; else graceful skip
    pngs = sorted(p for p in written if p.endswith(".png"))
    try:
        import matplotlib  # noqa: F401
        assert len(pngs) == 4
    except ImportError:
        assert pngs == []

    # report labels
    with open(os.path.join(out, "demo_report.md"), encoding="utf-8") as fh:
        report = fh.read()
    assert "SYNTHETIC" in report or "REAL" in report
    assert "bd01_carbon_deadline" in report


# --------------------------------------------------------------------------
# policy showcase: decision-level deferral mechanics (hours-scale DAG)
# --------------------------------------------------------------------------

def test_policy_showcase_mechanics():
    from integration.spark_harness import run_policy_showcase

    # Peak-anchored now (t ≡ 43200 mod 86400: synthetic CI maximum, then
    # descending) so the deferrable branch necessarily finds a lower-CI window.
    now = 1_800_014_400.0
    comp = run_policy_showcase(now)
    plan = comp["plan"]
    by_id = {d.stage_id: d for d in plan.decisions}

    # critical-path stages run immediately
    for sid in ("s_main1", "s_main2", "s_final"):
        assert by_id[sid].action == "run_now", sid
        assert by_id[sid].critical is True, sid

    # the parallel deferrable branch (≈5 h slack) IS deferred, within slack,
    # at a lower-CI point, deadline-safe
    flex = by_id["s_flex"]
    assert flex.critical is False
    assert flex.slack_s >= 4.5 * 3600
    assert flex.action == "defer_until"
    assert now < flex.defer_until_epoch <= now + 5 * 3600 + 1.0
    assert flex.expected_ci < 550.0  # below the peak CI at `now`

    # zero deadline misses; makespan = parallel main chain (6.5 h) with the
    # deferred flex branch finishing inside that window (slack-neutral).
    # NOTE: the fifo baseline models a SERIALIZED FIFO queue (its frozen
    # implementation runs stages one-at-a-time: wall = 7.5 h = sum of
    # durations), while the plan uses a parallel ASAP model — so wall_s
    # comparison here mixes models; like-for-like wall measurement happens on
    # a real cluster (runbook §3.5).
    assert plan.deadline_misses == 0
    assert plan.makespan_s == pytest.approx(6.5 * 3600, rel=1e-6)
    assert plan.makespan_s < comp["fifo"].wall_s

    # determinism: identical inputs -> identical plan
    comp2 = run_policy_showcase(now)
    assert [d.__dict__ for d in comp2["plan"].decisions] == \
           [d.__dict__ for d in plan.decisions]


# --------------------------------------------------------------------------
# CLI smoke (--skip-spark path; no pyspark needed)
# --------------------------------------------------------------------------

def test_cli_skip_spark(tmp_path):
    out = str(tmp_path / "cli-demo")
    rc = main(["--skip-spark", "--out", out, "--now-epoch", "1800043200.0"])
    assert rc == 0
    for name in ("results.csv", "summary.json", "fairscheduler.xml",
                 "executor_plan.json", "stage_energy.csv", "demo_report.md",
                 "mapping.json"):
        assert os.path.exists(os.path.join(out, name)), name
    with open(os.path.join(out, "demo_report.md"), encoding="utf-8") as fh:
        assert "SYNTHETIC" in fh.read()
    with open(os.path.join(out, "mapping.json"), encoding="utf-8") as fh:
        m = json.load(fh)
    assert m["mapping"]["agg"] == 0 and m["mapping"]["finalize"] == 2
    assert [u["stage_id"] for u in m["unmapped"]] == [3]
