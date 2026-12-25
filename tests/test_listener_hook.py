"""Tests for scheduler.listener_hook.SparkStageListenerHook (BD-01 Lane A, A-02).

All events are plain dicts mirroring Spark 3.5 event-log JSON keys per
contracts/interfaces.py section 3. No Spark, no network, no pyspark import.
"""
import sys

import pytest

from contracts.interfaces import STAGE_ENERGY_COLUMNS
from scheduler.listener_hook import SparkStageListenerHook
from scheduler.profiler import StageProfiler

# Fixed ms-epoch base (arbitrary but deterministic).
T_SUB_MS = 1_700_000_000_000.0          # submission, ms epoch
T_COMP_MS = T_SUB_MS + 10_000.0         # completion 10 s later, ms epoch


def row_logger():
    rows = []
    return rows, rows.append


def submitted_event(stage_id=1, name="shuffleMapPack", num_tasks=4,
                    submission_ms=T_SUB_MS, attempt=0, job_id=None):
    info = {
        "Stage ID": stage_id,
        "Stage Name": name,
        "Num Tasks": num_tasks,
        "Submission Time": submission_ms,
        "Attempt Number": attempt,
    }
    if job_id is not None:
        info["Job ID"] = job_id
    return {"Stage Info": info}


def completed_event(stage_id=1, completion_ms=T_COMP_MS, submission_ms=None,
                    num_tasks=4, cpu_time_ns=None, attempt=0, job_id=None):
    info = {
        "Stage ID": stage_id,
        "Stage Name": "shuffleMapPack",
        "Num Tasks": num_tasks,
        "Completion Time": completion_ms,
        "Attempt Number": attempt,
    }
    if submission_ms is not None:
        info["Submission Time"] = submission_ms
    if job_id is not None:
        info["Job ID"] = job_id
    event = {"Stage Info": info}
    if cpu_time_ns is not None:
        event["Task Metrics"] = {"Executor Cpu Time": cpu_time_ns}
    return event


def task_end_event(stage_id=1, task_id=0, launch_ms=T_SUB_MS,
                   finish_ms=T_SUB_MS + 1000.0, cpu_time_ns=None):
    event = {
        "Task ID": task_id,
        "Stage ID": stage_id,
        "Launch Time": launch_ms,
        "Finish Time": finish_ms,
        "Result Tasks": [],
    }
    if cpu_time_ns is not None:
        event["Task Metrics"] = {"Executor Cpu Time": cpu_time_ns}
    return event


# ---------------------------------------------------------------------------
# onStageSubmitted bookkeeping
# ---------------------------------------------------------------------------


def test_on_stage_submitted_emits_nothing():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event())
    assert rows == []
    assert hook.rows == []
    assert hook.dropped_events == 0
    # profiler untouched -> still default prior
    assert hook.profiler.estimate("1") == (60.0, 12000.0)


def test_on_stage_submitted_feeds_nothing_but_is_remembered():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event(num_tasks=8))
    # completion 10 s later must use the bookkept submission time
    hook.onStageCompleted(completed_event(num_tasks=8))
    assert len(rows) == 1
    assert rows[0]["duration_s"] == pytest.approx(10.0)
    assert rows[0]["num_tasks"] == 8


# ---------------------------------------------------------------------------
# onStageCompleted emission
# ---------------------------------------------------------------------------


def test_completed_emits_exact_stage_energy_columns():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event())
    hook.onStageCompleted(completed_event())
    assert len(rows) == 1
    row = rows[0]
    # exact key set (and contract order) per STAGE_ENERGY_COLUMNS
    assert set(row.keys()) == set(STAGE_ENERGY_COLUMNS)
    assert list(row.keys()) == STAGE_ENERGY_COLUMNS


def test_completed_row_values_and_ms_to_s_conversion():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event(num_tasks=4))
    hook.onStageCompleted(completed_event(num_tasks=4, cpu_time_ns=25_000_000_000.0))
    row = rows[0]
    # ms epochs -> seconds
    assert row["timestamp_epoch"] == pytest.approx(T_COMP_MS / 1000.0)
    assert row["duration_s"] == pytest.approx(10.0)  # not 10000 (ms bug guard)
    assert row["energy_j"] == pytest.approx(10.0 * 200.0)  # 200 W model
    assert row["cpu_time_s"] == pytest.approx(25.0)  # ns -> s
    assert row["stage_id"] == "1"
    assert row["job_id"] == "unknown"
    assert row["attempt"] == 0
    assert row["num_tasks"] == 4
    assert row["source"] == "simulated"


def test_completed_without_prior_submission_still_emits_zero_duration():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageCompleted(completed_event())  # no submission event, no Sub Time
    assert len(rows) == 1
    row = rows[0]
    assert row["stage_id"] == "1"
    assert row["duration_s"] == 0.0
    assert row["energy_j"] == 0.0
    assert row["timestamp_epoch"] == pytest.approx(T_COMP_MS / 1000.0)
    assert set(row.keys()) == set(STAGE_ENERGY_COLUMNS)


def test_completed_without_submission_uses_event_submission_time():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageCompleted(completed_event(submission_ms=T_SUB_MS))
    assert len(rows) == 1
    assert rows[0]["duration_s"] == pytest.approx(10.0)


def test_event_submission_time_wins_over_bookkept():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event(submission_ms=T_SUB_MS))
    # completion event carries a different (authoritative) submission time
    hook.onStageCompleted(completed_event(submission_ms=T_SUB_MS - 5_000.0))
    assert rows[0]["duration_s"] == pytest.approx(15.0)


def test_negative_duration_clamped_to_zero():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event(submission_ms=T_COMP_MS + 5_000.0))
    hook.onStageCompleted(completed_event())  # completes "before" submission
    assert rows[0]["duration_s"] == 0.0
    assert rows[0]["energy_j"] == 0.0


def test_completed_feeds_profiler_last_observed():
    hook = SparkStageListenerHook()
    hook.onStageSubmitted(submitted_event())
    hook.onStageCompleted(completed_event())
    duration, energy = hook.profiler.estimate("1")
    assert duration == pytest.approx(10.0)
    assert energy == pytest.approx(2000.0)


def test_injected_profiler_is_used():
    profiler = StageProfiler()
    hook = SparkStageListenerHook(profiler=profiler)
    assert hook.profiler is profiler
    hook.onStageSubmitted(submitted_event())
    hook.onStageCompleted(completed_event())
    assert profiler.estimate("1") == pytest.approx((10.0, 2000.0))


def test_default_profiler_constructed_internally():
    hook = SparkStageListenerHook()
    assert isinstance(hook.profiler, StageProfiler)


def test_source_column_injectable():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger, source="rapl")
    hook.onStageSubmitted(submitted_event())
    hook.onStageCompleted(completed_event())
    assert rows[0]["source"] == "rapl"


def test_power_w_injectable():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger, power_w=100.0)
    hook.onStageSubmitted(submitted_event())
    hook.onStageCompleted(completed_event())
    assert rows[0]["energy_j"] == pytest.approx(10.0 * 100.0)


def test_job_id_resolution():
    # constructor default
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger, job_id="job_42")
    hook.onStageSubmitted(submitted_event())
    hook.onStageCompleted(completed_event())
    assert rows[0]["job_id"] == "job_42"

    # event-level Job ID overrides, incl. carry-over from submission
    rows2, logger2 = row_logger()
    hook2 = SparkStageListenerHook(logger=logger2, job_id="job_42")
    hook2.onStageSubmitted(submitted_event(job_id=7))
    hook2.onStageCompleted(completed_event())
    assert rows2[0]["job_id"] == "7"


def test_attempt_number_propagated():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event(attempt=2))
    hook.onStageCompleted(completed_event(attempt=2))
    assert rows[0]["attempt"] == 2
    assert isinstance(rows[0]["attempt"], int)


def test_cpu_time_from_task_end_accumulation():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event())
    hook.onTaskEnd(task_end_event(cpu_time_ns=2_000_000_000.0))
    hook.onTaskEnd(task_end_event(task_id=1, cpu_time_ns=3_000_000_000.0))
    hook.onStageCompleted(completed_event())  # no Task Metrics on completion
    assert rows[0]["cpu_time_s"] == pytest.approx(5.0)


def test_completed_event_task_metrics_win_over_accumulation():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event())
    hook.onTaskEnd(task_end_event(cpu_time_ns=9_000_000_000.0))
    hook.onStageCompleted(completed_event(cpu_time_ns=4_000_000_000.0))
    assert rows[0]["cpu_time_s"] == pytest.approx(4.0)


def test_multiple_stages_independent_rows():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted(submitted_event(stage_id=1))
    hook.onStageSubmitted(submitted_event(stage_id=2, submission_ms=T_SUB_MS + 20_000.0))
    hook.onStageCompleted(completed_event(stage_id=1))
    hook.onStageCompleted(completed_event(stage_id=2, completion_ms=T_SUB_MS + 35_000.0))
    assert len(rows) == 2
    by_id = {r["stage_id"]: r for r in rows}
    assert by_id["1"]["duration_s"] == pytest.approx(10.0)
    assert by_id["2"]["duration_s"] == pytest.approx(15.0)
    assert hook.profiler.estimate("1")[0] == pytest.approx(10.0)
    assert hook.profiler.estimate("2")[0] == pytest.approx(15.0)


# ---------------------------------------------------------------------------
# onTaskEnd tolerance
# ---------------------------------------------------------------------------


def test_on_task_end_emits_nothing_and_does_not_raise():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onTaskEnd(task_end_event())
    assert rows == []
    assert hook.dropped_events == 0
    assert hook.profiler.estimate("1") == (60.0, 12000.0)


def test_on_task_end_tolerates_nested_task_info():
    # real Spark event logs nest stage info under "Task Info"
    hook = SparkStageListenerHook()
    hook.onTaskEnd({
        "Task Info": {"Stage ID": 3, "Task ID": 0},
        "Task Metrics": {"Executor Cpu Time": 1_500_000_000.0},
    })
    hook.onStageCompleted(completed_event(stage_id=3))
    assert hook.rows[0]["cpu_time_s"] == pytest.approx(1.5)


# ---------------------------------------------------------------------------
# malformed events: ignored, never raise
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_event", [
    {},
    None,
    "not-a-dict",
    42,
    [],
    {"Stage Info": None},
    {"Stage Info": "nope"},
    {"Stage Info": {}},
    {"Stage Info": {"Stage ID": "abc", "Submission Time": T_SUB_MS}},
    {"Stage Info": {"Stage ID": 1}},  # missing Submission Time
    {"Stage Info": {"Stage ID": 1, "Submission Time": None}},
    {"Stage Info": {"Stage ID": 1, "Submission Time": float("nan")}},
    {"Stage Info": {"Stage ID": 1, "Submission Time": float("inf")}},
    {"Stage Info": {"Stage ID": 1, "Submission Time": -1.0}},
    {"Stage Info": {"Stage ID": True, "Submission Time": T_SUB_MS}},
])
def test_malformed_submitted_ignored(bad_event):
    hook = SparkStageListenerHook()
    hook.onStageSubmitted(bad_event)  # must not raise
    assert hook.rows == []
    assert hook.dropped_events == 1


@pytest.mark.parametrize("bad_event", [
    {},
    None,
    {"Stage Info": {}},
    {"Stage Info": {"Stage ID": 1}},  # missing Completion Time
    {"Stage Info": {"Stage ID": "x", "Completion Time": T_COMP_MS}},
    {"Stage Info": {"Stage ID": 1, "Completion Time": None}},
    {"Stage Info": {"Stage ID": 1, "Completion Time": float("nan")}},
    {"Stage Info": {"Stage ID": 1, "Completion Time": -5.0}},
])
def test_malformed_completed_ignored(bad_event):
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageCompleted(bad_event)  # must not raise
    assert rows == []
    assert hook.dropped_events == 1


@pytest.mark.parametrize("bad_event", [
    {},
    None,
    "nope",
    {"Task ID": 0},  # missing Stage ID
    {"Stage ID": "abc"},
    {"Stage ID": 1, "Task Metrics": {"Executor Cpu Time": "boom"}},
])
def test_malformed_task_end_ignored(bad_event):
    hook = SparkStageListenerHook()
    hook.onTaskEnd(bad_event)  # must not raise
    assert hook.rows == []


def test_malformed_cpu_metrics_tolerated():
    hook = SparkStageListenerHook()
    hook.onTaskEnd({"Stage ID": 1, "Task Metrics": {"Executor Cpu Time": None}})
    hook.onTaskEnd({"Stage ID": 1, "Task Metrics": "not-a-dict"})
    hook.onTaskEnd({"Stage ID": 1, "Task Metrics": {"Executor Cpu Time": -1.0}})
    hook.onStageCompleted(completed_event(stage_id=1))
    assert hook.rows[0]["cpu_time_s"] == 0.0


def test_numeric_string_fields_tolerated():
    rows, logger = row_logger()
    hook = SparkStageListenerHook(logger=logger)
    hook.onStageSubmitted({
        "Stage Info": {"Stage ID": "2", "Submission Time": "1700000000000.0",
                       "Num Tasks": "4"},
    })
    hook.onStageCompleted({
        "Stage Info": {"Stage ID": 2, "Completion Time": "1700000010000.0"},
    })
    assert len(rows) == 1
    assert rows[0]["stage_id"] == "2"
    assert rows[0]["duration_s"] == pytest.approx(10.0)
    assert rows[0]["num_tasks"] == 4


# ---------------------------------------------------------------------------
# logger / determinism / no-pyspark
# ---------------------------------------------------------------------------


def test_injected_logger_receives_every_row_in_order():
    calls = []
    hook = SparkStageListenerHook(logger=calls.append)
    hook.onStageSubmitted(submitted_event(stage_id=1))
    hook.onStageSubmitted(submitted_event(stage_id=2, submission_ms=T_SUB_MS + 1000.0))
    hook.onStageCompleted(completed_event(stage_id=1))
    hook.onStageCompleted(completed_event(stage_id=2, completion_ms=T_SUB_MS + 6000.0))
    assert len(calls) == 2
    assert [r["stage_id"] for r in calls] == ["1", "2"]
    assert calls == hook.rows  # rows mirror logger payload


def test_rows_accumulate_without_injected_logger():
    hook = SparkStageListenerHook()
    hook.onStageSubmitted(submitted_event())
    hook.onStageCompleted(completed_event())
    assert len(hook.rows) == 1
    assert set(hook.rows[0]) == set(STAGE_ENERGY_COLUMNS)


def test_deterministic_same_events_same_rows():
    def run():
        hook = SparkStageListenerHook()
        hook.onStageSubmitted(submitted_event())
        hook.onTaskEnd(task_end_event(cpu_time_ns=1_000_000_000.0))
        hook.onStageCompleted(completed_event())
        return hook.rows

    assert run() == run()


def test_modules_do_not_import_pyspark():
    import scheduler.listener_hook  # noqa: F401
    import scheduler.profiler  # noqa: F401
    pyspark_mods = [m for m in sys.modules if m == "pyspark" or m.startswith("pyspark.")]
    assert pyspark_mods == []
