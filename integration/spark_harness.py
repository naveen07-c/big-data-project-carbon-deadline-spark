"""BD-01 Spark harness: real Spark job -> event log -> BD-01 pipeline -> metrics.

Bridges the merged BD-01 stack to a live Apache Spark run (next-phase item:
"Spark 3.5 cluster runs (HiBench/TPC-DS harness)"). Layers:

  Layer 1 (no pyspark import at module level — unit-testable anywhere):
    parse_event_log(path)          lenient JSON-lines parser for Spark event logs
                                   (nested "Stage Info" / flat keys / legacy
                                   event names all accepted; garbage skipped)
    feed_hook(records)             real stage records -> SparkStageListenerHook
                                   -> STAGE_ENERGY_COLUMNS rows (energy model:
                                   duration_s * power_w, source="simulated";
                                   RAPL ground truth needs root — see
                                   scripts/rapl_live_validate.py)
    match_manifest()               intended workload stages -> real Spark stage
                                   ids (name-pattern match, earliest completion)
    build_dag()                    manifest + real durations -> DAGSpec
    plan_to_job_result()           SchedulePlan -> JobResult (bd01 policy)
    run_comparison()               fifo baseline vs bd01 plan -> JobResults +
                                   summarize
    write_artifacts()              results.csv, summary.json, fairscheduler.xml,
                                   executor_plan.json, stage_energy.csv, plots
                                   (matplotlib optional), demo_report.md

  Layer 2 (needs pyspark; imported lazily inside functions):
    run_workload()                 synthetic stage-heavy RDD job with
                                   spark.eventLog.enabled -> real event log
    capture_profiles()             run workload -> parse -> hook -> records

Honesty labels (repeated in demo_report.md):
  * stage DURATIONS / TASK COUNTS: real (event log) in Spark mode, SYNTHETIC
    under --skip-spark;
  * ENERGY: contract's simulated 200 W model (energy_j = duration_s * power_w)
    until RAPL live validation on bare metal;
  * CI TRACE: synthetic India daily pattern (data_pipeline.india_grid.
    make_synthetic_trace); swap in real energymap.in CSVs via
    load_clean_trace() for production runs.

CLI:
    python3 -m integration.spark_harness --skip-spark --out experiments/results/demo
    .venv-spark/bin/python -m integration.spark_harness --master "local[4]" \
        --out experiments/results/demo1 --work-seconds 2

Cluster path: docs/CLUSTER_RUNBOOK.md.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import platform
import sys
import time
from typing import Dict, List, Optional, Tuple

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from contracts.interfaces import (  # noqa: E402
    DAGSpec,
    JobResult,
    RESULTS_COLUMNS,
    SchedulePlan,
    StageSpec,
)
from data_pipeline.india_grid import make_synthetic_trace  # noqa: E402
from scheduler.listener_hook import SparkStageListenerHook  # noqa: E402
from integration.pipeline import run_bd01_pipeline  # noqa: E402
from baselines.fifo import run as fifo_run  # noqa: E402
from experiments.aggregate import results_to_csv, summarize  # noqa: E402
from integration.spark_driver import (  # noqa: E402
    build_executor_plan,
    build_fair_scheduler_xml,
)

# --------------------------------------------------------------------------
# Workload manifest (intended stages of the demo job)
# --------------------------------------------------------------------------

DEMO_MANIFEST: List[dict] = [
    {"key": "agg", "patterns": ["reduce"], "depends_on": [], "deferrable": True},
    {"key": "join", "patterns": ["join"], "depends_on": ["agg"], "deferrable": True},
    {"key": "finalize", "patterns": ["mapPartitions", "count"],
     "depends_on": ["join"], "deferrable": False},
]

# Synthetic stage records for --skip-spark mode (clearly labeled SYNTHETIC).
SYNTHETIC_RECORDS: List[dict] = [
    {"stage_id": 0, "name": "reduce at synthetic:1", "num_tasks": 4,
     "submission_ms": 100000.0, "completion_ms": 106800.0,
     "task_metrics": {}, "completed": True},
    {"stage_id": 1, "name": "join at synthetic:2", "num_tasks": 4,
     "submission_ms": 107000.0, "completion_ms": 112500.0,
     "task_metrics": {}, "completed": True},
    {"stage_id": 2, "name": "mapPartitions at synthetic:3", "num_tasks": 4,
     "submission_ms": 113000.0, "completion_ms": 116100.0,
     "task_metrics": {}, "completed": True},
    {"stage_id": 3, "name": "count at synthetic:4", "num_tasks": 1,
     "submission_ms": 116500.0, "completion_ms": 119400.0,
     "task_metrics": {}, "completed": True},
]


# --------------------------------------------------------------------------
# Layer 1: event-log parsing
# --------------------------------------------------------------------------

def parse_event_log(path: str) -> List[dict]:
    """Leniently parse a Spark event-log JSON-lines file into stage records.

    Returns one normalized record per distinct stage id:
      {"stage_id": int, "name": str, "num_tasks": Optional[int],
       "submission_ms": Optional[float], "completion_ms": Optional[float],
       "task_metrics": dict, "completed": bool}

    Accepted shapes (merged across lines per stage id):
      * nested:  {"Stage Info": {"Stage ID": ..., "Stage Name": ...,
                 "Num Tasks": ..., "Submission Time": ms, "Completion Time": ms}}
      * flat:    {"Stage ID": ..., "Submission Time": ..., ...}
      * legacy:  Spark 2.x-style event names are ignored — parsing keys off
                 the presence of a stage id, not the event name.
      * top-level "Task Metrics" (with "Executor Cpu Time" in ns) is kept.
    Unparseable / non-stage lines are skipped silently (counted in no field;
    callers only see stage records).
    """
    records: Dict[int, dict] = {}
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except (json.JSONDecodeError, ValueError):
                continue
            if not isinstance(ev, dict):
                continue
            info = ev.get("Stage Info")
            info = info if isinstance(info, dict) else {}
            sid = info.get("Stage ID", ev.get("Stage ID"))
            if sid is None:
                continue
            try:
                sid = int(sid)
            except (TypeError, ValueError):
                continue
            rec = records.setdefault(sid, {
                "stage_id": sid, "name": "", "num_tasks": None,
                "submission_ms": None, "completion_ms": None,
                "task_metrics": {}, "completed": False,
            })
            name = info.get("Stage Name", ev.get("Stage Name"))
            if name:
                rec["name"] = str(name)
            num_tasks = info.get("Num Tasks", ev.get("Num Tasks"))
            if num_tasks is None:
                # Real Spark 3.5+ event logs serialize this field as
                # "Number of Tasks" (verified against a captured local-mode
                # event log); "Num Tasks" is the listener-API name.
                num_tasks = info.get("Number of Tasks", ev.get("Number of Tasks"))
            if num_tasks is not None:
                try:
                    rec["num_tasks"] = int(num_tasks)
                except (TypeError, ValueError):
                    pass
            sub = info.get("Submission Time", ev.get("Submission Time"))
            if sub is not None:
                try:
                    rec["submission_ms"] = float(sub)
                except (TypeError, ValueError):
                    pass
            comp = info.get("Completion Time", ev.get("Completion Time"))
            if comp is None:
                comp = ev.get("Stage Completion Time")  # legacy Spark 2.x key
            if comp is not None:
                try:
                    rec["completion_ms"] = float(comp)
                    rec["completed"] = True
                except (TypeError, ValueError):
                    pass
            tm = ev.get("Task Metrics") or info.get("Task Metrics")
            if isinstance(tm, dict) and tm:
                rec["task_metrics"] = tm
    return sorted(records.values(), key=lambda r: r["stage_id"])


def completed_records(records: List[dict]) -> List[dict]:
    """Records with both timestamps and a completion — usable for durations."""
    return [r for r in records
            if r["completed"]
            and r["submission_ms"] is not None
            and r["completion_ms"] is not None]


def _record_to_events(rec: dict) -> Tuple[dict, dict]:
    """Normalized record -> (submitted_event, completed_event) in the exact
    dict shapes scheduler.listener_hook.SparkStageListenerHook consumes."""
    info_base = {
        "Stage ID": rec["stage_id"],
        "Stage Name": rec["name"],
        "Num Tasks": rec["num_tasks"] if rec["num_tasks"] is not None else 0,
    }
    submitted = {"Stage Info": dict(info_base)}
    if rec["submission_ms"] is not None:
        submitted["Stage Info"]["Submission Time"] = rec["submission_ms"]
    completed_info = dict(info_base)
    if rec["submission_ms"] is not None:
        completed_info["Submission Time"] = rec["submission_ms"]
    if rec["completion_ms"] is not None:
        completed_info["Completion Time"] = rec["completion_ms"]
    completed = {"Stage Info": completed_info}
    if rec.get("task_metrics"):
        completed["Task Metrics"] = rec["task_metrics"]
    return submitted, completed


def feed_hook(records: List[dict], job_id: str = "bd01-harness",
              power_w: float = 200.0,
              source: str = "simulated") -> Tuple[SparkStageListenerHook, List[dict]]:
    """Feed real stage records through the ACTUAL SparkStageListenerHook.

    Returns (hook, rows). rows are STAGE_ENERGY_COLUMNS-shaped dicts with
    duration_s derived from real (completion - submission) timestamps and
    energy_j = duration_s * power_w (simulated model, labeled by `source`).
    """
    rows: List[dict] = []
    hook = SparkStageListenerHook(logger=rows.append, source=source,
                                  job_id=job_id, power_w=power_w)
    for rec in records:
        submitted, completed = _record_to_events(rec)
        hook.onStageSubmitted(submitted)
        if rec["completed"]:
            hook.onStageCompleted(completed)
    return hook, rows


# --------------------------------------------------------------------------
# Layer 1: manifest matching + DAG construction
# --------------------------------------------------------------------------

def match_manifest(manifest: List[dict],
                   records: List[dict]) -> Tuple[Dict[str, Optional[int]], List[dict]]:
    """Map manifest keys -> real Spark stage ids via name-pattern matching.

    For each manifest entry (in order), candidates are unassigned records whose
    lowercased name contains any lowercased pattern; the earliest-completing
    candidate wins. Returns (mapping, unmapped_records). A manifest key with
    no candidate maps to None and is excluded from the DAG.
    """
    mapping: Dict[str, Optional[int]] = {}
    assigned: set = set()
    for entry in manifest:
        chosen = None
        best_ms = None
        for rec in records:
            if rec["stage_id"] in assigned or not rec["completed"]:
                continue
            name = rec["name"].lower()
            if any(p.lower() in name for p in entry["patterns"]):
                ms = rec["completion_ms"]
                if best_ms is None or (ms is not None and ms < best_ms):
                    chosen, best_ms = rec["stage_id"], ms
        mapping[entry["key"]] = chosen
        if chosen is not None:
            assigned.add(chosen)
    unmapped = [r for r in records if r["stage_id"] not in assigned]
    return mapping, unmapped


def build_dag(manifest: List[dict], mapping: Dict[str, Optional[int]],
              records: List[dict], rows: List[dict]) -> DAGSpec:
    """DAGSpec over MAPPED stages only; durations/energy come from real hook
    rows (stage_id keyed as str(int)). Unmapped manifest keys are skipped."""
    rec_by_id = {r["stage_id"]: r for r in records}
    row_by_sid = {r["stage_id"]: r for r in rows}
    entry_by_key = {m["key"]: m for m in manifest}
    stages: List[StageSpec] = []
    edges: List[Tuple[str, str]] = []
    sid_of: Dict[str, str] = {}
    for key, real in mapping.items():
        if real is None:
            continue
        sid = f"stage_{real}"
        sid_of[key] = sid
        rec = rec_by_id[real]
        row = row_by_sid.get(str(real), {})
        stages.append(StageSpec(
            stage_id=sid,
            num_tasks=rec["num_tasks"] if rec["num_tasks"] else 1,
            est_duration_s=float(row.get("duration_s", 0.0) or 0.0),
            deadline_s=None,
            deferrable=bool(entry_by_key[key]["deferrable"]),
            energy_j=(float(row["energy_j"]) if row.get("energy_j") else None),
        ))
    for entry in manifest:
        child = sid_of.get(entry["key"])
        if child is None:
            continue
        for dep in entry["depends_on"]:
            parent = sid_of.get(dep)
            if parent is not None:
                edges.append((parent, child))
    return DAGSpec(stages=stages, edges=edges)


def durations_from_rows(rows: List[dict]) -> Dict[str, float]:
    """{"stage_<id>": duration_s} for every hook row (pipeline input)."""
    return {f"stage_{r['stage_id']}": float(r["duration_s"]) for r in rows}


# --------------------------------------------------------------------------
# Layer 1: comparison + JobResult conversion
# --------------------------------------------------------------------------

def demo_trace_and_now(now_epoch: Optional[float] = None
                       ) -> Tuple[object, float]:
    """Synthetic India daily trace with `now` pinned near the CI peak.

    make_synthetic_trace: ci(t) = base + amp*sin(2*pi*t/86400 - pi/2)
    -> minimum at t == 0 (mod 86400), maximum at t == 43200 (mod 86400).
    Pinning `now` to a peak maximizes visible deferral benefit in demos.
    """
    if now_epoch is None:
        now = time.time()
        day = 86400
        peak = (int(now // day) * day) + 43200
        if peak <= now:
            peak += day
        now_epoch = float(peak)
    trace = make_synthetic_trace(now_epoch - 3600.0, hours=30.0)
    return trace, float(now_epoch)


def plan_to_job_result(plan: SchedulePlan, job_id: str) -> JobResult:
    """SchedulePlan -> JobResult(scheduler="bd01_carbon_deadline").

    avg_ci is the energy-weighted mean of decision expected_ci values.
    """
    total_e = float(plan.total_expected_energy_j)
    if total_e <= 0.0:
        total_e = sum(d.expected_energy_j for d in plan.decisions) or 1.0
    avg_ci = (sum(d.expected_ci * d.expected_energy_j for d in plan.decisions)
              / total_e) if plan.decisions else 0.0
    return JobResult(
        job_id=job_id,
        scheduler="bd01_carbon_deadline",
        wall_s=float(plan.makespan_s),
        energy_j=float(plan.total_expected_energy_j),
        gco2_total=float(plan.total_expected_gco2),
        deadline_s=None,
        deadline_met=(plan.deadline_misses == 0),
        avg_ci=avg_ci,
        carbon_reduction_pct=None,
    )


def run_policy_showcase(now_epoch: float) -> dict:
    """Decision-level mechanism showcase (hours-scale synthetic DAG).

    A tight real job (seconds) has ~zero slack, so the policy correctly declines
    to defer — reduction % on such jobs is ~0 by physics, not by failure. This
    showcase proves the MECHANICS through the real policy code: a parallel
    deferrable branch with hours of slack IS deferred (defer_until within its
    slack window, capacity-slot respected, deadline-safe), while critical-path
    stages run immediately and the makespan is unchanged.

    NOTE: do not read reduction % from this showcase — baselines aggregate CI
    time-weighted over stage windows while policy decisions use point CI at the
    planned start (both frozen-contract semantics); on steep synthetic curves
    that asymmetry can mask or invert the deferral benefit. Cluster runs on
    hourly-resolution real traces (runbook §3.5) measure true reductions.
    """
    H = 3600.0
    stages = [
        StageSpec(stage_id="s_main1", est_duration_s=3.0 * H, deferrable=False,
                  deadline_s=now_epoch + 8.0 * H),
        StageSpec(stage_id="s_main2", est_duration_s=3.0 * H, deferrable=False,
                  deadline_s=now_epoch + 8.0 * H),
        StageSpec(stage_id="s_flex", est_duration_s=1.0 * H, deferrable=True,
                  deadline_s=now_epoch + 8.0 * H),
        StageSpec(stage_id="s_final", est_duration_s=0.5 * H, deferrable=False,
                  deadline_s=now_epoch + 8.0 * H),
    ]
    dag = DAGSpec(stages=stages, edges=[("s_main1", "s_main2"),
                                        ("s_main2", "s_final"),
                                        ("s_flex", "s_final")])
    durations = {s.stage_id: s.est_duration_s for s in stages}
    trace = make_synthetic_trace(now_epoch - 3600.0, hours=30.0)
    return run_comparison(dag, durations, trace, now_epoch, "policy-showcase")


def run_comparison(dag: DAGSpec, durations: Dict[str, float], trace,
                   now_epoch: float, job_id: str) -> dict:
    """fifo baseline vs BD-01 plan on identical inputs. Returns dict with
    keys: fifo (JobResult), plan (SchedulePlan), bd01 (JobResult),
    summaries (Dict[str, dict])."""
    fifo = fifo_run(dag, durations, trace, now_epoch)
    plan = run_bd01_pipeline(dag, durations, trace, now_epoch)
    bd01 = plan_to_job_result(plan, job_id)
    if fifo.gco2_total > 0:
        bd01.carbon_reduction_pct = (
            (fifo.gco2_total - bd01.gco2_total) / fifo.gco2_total * 100.0)
    summaries = summarize([fifo, bd01])
    return {"fifo": fifo, "plan": plan, "bd01": bd01, "summaries": summaries}


# --------------------------------------------------------------------------
# Layer 1: artifacts
# --------------------------------------------------------------------------

def write_artifacts(out_dir: str, comparison: dict, mapping: dict,
                    unmapped: List[dict], rows: List[dict], trace,
                    now_epoch: float, mode: str, extra: Optional[dict] = None
                    ) -> List[str]:
    """Write all demo artifacts into out_dir; returns list of written paths."""
    os.makedirs(out_dir, exist_ok=True)
    written: List[str] = []
    fifo, plan, bd01 = comparison["fifo"], comparison["plan"], comparison["bd01"]
    results = [fifo, bd01]

    # stage_energy.csv via the REAL StageCsvLogger (source column injected).
    from telemetry.stage_logger import StageCsvLogger
    energy_path = os.path.join(out_dir, "stage_energy.csv")
    logger = StageCsvLogger(energy_path, source="simulated")
    for row in rows:
        payload = {k: v for k, v in row.items() if k != "source"}
        logger.log_stage(payload)
    written.append(energy_path)

    # results.csv (RESULTS_COLUMNS, bools as true/false).
    results_path = os.path.join(out_dir, "results.csv")
    results_to_csv(results, results_path)
    written.append(results_path)

    # fairscheduler.xml from the BD-01 plan.
    xml_path = os.path.join(out_dir, "fairscheduler.xml")
    with open(xml_path, "w", encoding="utf-8") as fh:
        fh.write(build_fair_scheduler_xml(plan))
    written.append(xml_path)

    # executor plan (ramp) as JSON.
    ep_path = os.path.join(out_dir, "executor_plan.json")
    ramp = build_executor_plan(plan, now_epoch, window_s=3600.0)
    with open(ep_path, "w", encoding="utf-8") as fh:
        json.dump([[float(t), int(n)] for t, n in ramp], fh, indent=2)
    written.append(ep_path)

    # mapping + summary JSON.
    map_path = os.path.join(out_dir, "mapping.json")
    with open(map_path, "w", encoding="utf-8") as fh:
        json.dump({"mapping": {k: v for k, v in mapping.items()},
                   "unmapped": [{"stage_id": r["stage_id"], "name": r["name"]}
                                for r in unmapped]}, fh, indent=2)
    written.append(map_path)

    sum_path = os.path.join(out_dir, "summary.json")
    with open(sum_path, "w", encoding="utf-8") as fh:
        json.dump({"mode": mode, "now_epoch": now_epoch,
                   "trace_source": getattr(trace, "source", "?"),
                   "fifo": fifo.__dict__, "bd01": bd01.__dict__,
                   "plan_total_gco2": plan.total_expected_gco2,
                   "plan_makespan_s": plan.makespan_s,
                   "plan_deadline_misses": plan.deadline_misses,
                   "decisions": [d.__dict__ for d in plan.decisions],
                   "summaries": comparison["summaries"],
                   "extra": extra or {}}, fh, indent=2, default=str)
    written.append(sum_path)

    # plots (matplotlib optional — graceful skip).
    try:
        from experiments.plots import make_plots
        pngs = make_plots(comparison["summaries"], results, out_dir)
        written.extend(pngs)
    except ImportError as exc:
        print(f"[harness] plots skipped (matplotlib unavailable: {exc})",
              file=sys.stderr)

    # demo_report.md
    report_path = os.path.join(out_dir, "demo_report.md")
    with open(report_path, "w", encoding="utf-8") as fh:
        fh.write(_demo_report(mode, comparison, mapping, unmapped, rows,
                              now_epoch, trace, extra))
    written.append(report_path)
    return written


def _demo_report(mode: str, comparison: dict, mapping: dict, unmapped: List[dict],
                 rows: List[dict], now_epoch: float, trace,
                 extra: Optional[dict]) -> str:
    fifo, plan, bd01 = comparison["fifo"], comparison["plan"], comparison["bd01"]
    lines = [
        "# BD-01 Spark harness demo report",
        "",
        f"- Generated: {time.strftime('%Y-%m-%d %H:%M:%S %Z')}",
        f"- Mode: **{mode}**",
        f"- Python: {platform.python_version()} | pyspark: "
        f"{(extra or {}).get('pyspark', 'n/a')} | java: {(extra or {}).get('java', 'n/a')}",
        f"- now_epoch: {now_epoch} (pinned near synthetic CI peak for demo contrast)",
        f"- CI trace: synthetic India daily pattern (source={getattr(trace, 'source', '?')}); "
        "swap in real energymap.in CSVs via data_pipeline.india_grid.load_clean_trace()",
        "",
        "## Honesty labels",
        "",
        f"- Stage durations / task counts: **{'REAL (Spark event log)' if mode.startswith('real') else 'SYNTHETIC (--skip-spark)'}**",
        "- Stage energy: **simulated** contract model (energy_j = duration_s * 200 W). "
        "RAPL ground truth requires root on bare metal: `sudo -E python3 scripts/rapl_live_validate.py`",
        "- Operational carbon: energy_j_to_gco2 against the synthetic trace.",
        "- **Aggregation-semantics note:** baselines aggregate CI time-weighted over "
        "stage windows; BD-01 decisions use point CI at the planned start (both "
        "frozen-contract semantics). On steep synthetic curves this asymmetry can "
        "mask or invert the deferral benefit, and tight (seconds-scale, zero-slack) "
        "jobs correctly defer nothing — reduction % ~0 there is physics, not "
        "failure. Deferral mechanics are proven by the policy showcase below and "
        "by scheduler/carbon_policy's 58-test suite; true reductions are measured "
        "on cluster runs with hourly-resolution real traces (docs/CLUSTER_RUNBOOK.md §3.5).",
        "",
        "## Stages (hook rows)",
        "",
        "| stage_id | duration_s | energy_j | num_tasks | source |",
        "|---|---|---|---|---|",
    ]
    for r in rows:
        lines.append(f"| {r['stage_id']} | {r['duration_s']:.3f} | "
                     f"{r['energy_j']:.1f} | {r['num_tasks']} | {r['source']} |")
    lines += [
        "",
        "## Manifest mapping",
        "",
        "| manifest key | real stage id |",
        "|---|---|",
    ]
    for k, v in mapping.items():
        lines.append(f"| {k} | {v if v is not None else '(unmatched)'} |")
    if unmapped:
        lines += ["", f"Unmapped real stages (reported, excluded from DAG): "
                  + ", ".join(f"{r['stage_id']}:{r['name']}" for r in unmapped)]
    lines += [
        "",
        "## Comparison (fifo vs bd01_carbon_deadline)",
        "",
        "| scheduler | wall_s | energy_j | gco2_total | avg_ci | reduction % |",
        "|---|---|---|---|---|---|",
        f"| fifo | {fifo.wall_s:.2f} | {fifo.energy_j:.1f} | {fifo.gco2_total:.2f} "
        f"| {fifo.avg_ci:.1f} | — |",
        f"| bd01_carbon_deadline | {bd01.wall_s:.2f} | {bd01.energy_j:.1f} "
        f"| {bd01.gco2_total:.2f} | {bd01.avg_ci:.1f} "
        f"| {('%.2f' % bd01.carbon_reduction_pct) if bd01.carbon_reduction_pct is not None else 'n/a'} |",
        "",
        "## BD-01 plan decisions",
        "",
        "| stage | action | defer_until | expected_ci | expected_gco2 | slack_s | critical | reason |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for d in plan.decisions:
        lines.append(
            f"| {d.stage_id} | {d.action} "
            f"| {('%.0f' % d.defer_until_epoch) if d.defer_until_epoch else '—'} "
            f"| {d.expected_ci:.1f} | {d.expected_gco2:.2f} | {d.slack_s:.1f} "
            f"| {d.critical} | {d.reason} |")
    lines += [
        "",
        f"Plan totals: gCO2={plan.total_expected_gco2:.2f}, "
        f"energy={plan.total_expected_energy_j:.1f} J, "
        f"makespan={plan.makespan_s:.2f}s, deadline_misses={plan.deadline_misses}",
        "",
        "## Artifacts",
        "",
        "- results.csv (RESULTS_COLUMNS), summary.json, fairscheduler.xml, "
        "executor_plan.json, stage_energy.csv, *.png plots (if matplotlib)",
        "",
    ]
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Layer 2: real Spark workload (lazy pyspark import)
# --------------------------------------------------------------------------

def run_workload(master: str, event_log_dir: str, work_s: float = 2.0,
                 app_name: str = "bd01-harness-demo",
                 parallelism: int = 4) -> dict:
    """Run the synthetic stage-heavy RDD workload with event logging enabled.

    Produces real Spark stages (shuffle reduce, self-join, mapped partitions)
    whose event log is parsed by Layer 1. pyspark is imported lazily so this
    module (and its tests) work without pyspark installed.
    """
    os.makedirs(event_log_dir, exist_ok=True)
    # Spark's JVM resolves the worker interpreter from PATH by default; pin it
    # to the driver's interpreter so worker/driver Python versions always match
    # (explicit PYSPARK_PYTHON in the environment still wins).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark import SparkConf
    from pyspark.context import SparkContext

    conf = SparkConf().setAppName(app_name).setMaster(master)
    conf.set("spark.eventLog.enabled", "true")
    conf.set("spark.eventLog.dir", os.path.abspath(event_log_dir))
    conf.set("spark.ui.enabled", "false")
    conf.set("spark.default.parallelism", str(parallelism))
    sc = SparkContext(conf=conf)
    try:
        def spin(_it):
            end = time.time() + work_s
            x = 1
            for item in _it:
                while time.time() < end:
                    x = (x * 1103515245 + 12345) & 0x7FFFFFFF
                yield item

        base = sc.parallelize(range(200_000), parallelism)
        spun = base.mapPartitions(spin)
        keyed = spun.map(lambda v: (v % 97, v))
        agg = keyed.reduceByKey(lambda a, b: a + b, parallelism)
        agg.cache()
        agg.count()
        side = keyed.mapValues(lambda v: v * 2 + 1)
        joined = agg.join(side, parallelism)
        final_count = int(joined.mapPartitions(spin).count())
        return {"app_name": app_name, "final_count": final_count,
                "master": master, "work_s": work_s}
    finally:
        sc.stop()


def capture_profiles(master: str, out_dir: str, work_s: float = 2.0,
                     app_name: str = "bd01-harness-demo",
                     parallelism: int = 4) -> dict:
    """Full real-Spark capture: run workload -> parse event log -> feed hook.

    Returns {"event_log", "records", "completed", "hook", "rows", "workload"}.
    """
    eventlog_dir = os.path.join(out_dir, "eventlog")
    workload = run_workload(master, eventlog_dir, work_s, app_name, parallelism)
    logs = sorted(glob.glob(os.path.join(eventlog_dir, "*")),
                  key=os.path.getmtime)
    if not logs:
        raise RuntimeError(f"Spark produced no event-log files in {eventlog_dir}")
    records = parse_event_log(logs[-1])
    completed = completed_records(records)
    if not completed:
        raise RuntimeError(f"event log {logs[-1]} yielded no completed stages")
    hook, rows = feed_hook(completed, job_id=app_name)
    return {"event_log": logs[-1], "records": records, "completed": completed,
            "hook": hook, "rows": rows, "workload": workload}


def _write_showcase_artifacts(out_dir: str, comp: dict,
                              now_epoch: float) -> List[str]:
    """showcase_summary.json + appended report section (decision-level)."""
    written: List[str] = []
    plan, fifo = comp["plan"], comp["fifo"]
    sp = os.path.join(out_dir, "showcase_summary.json")
    with open(sp, "w", encoding="utf-8") as fh:
        json.dump({"now_epoch": now_epoch,
                   "note": ("decision-level mechanics showcase; do not read "
                            "reduction % from it — see aggregation-semantics "
                            "note in demo_report.md"),
                   "fifo_wall_s": fifo.wall_s,
                   "bd01_makespan_s": plan.makespan_s,
                   "deadline_misses": plan.deadline_misses,
                   "decisions": [d.__dict__ for d in plan.decisions]},
                  fh, indent=2, default=str)
    written.append(sp)
    rpt = os.path.join(out_dir, "demo_report.md")
    with open(rpt, "a", encoding="utf-8") as fh:
        fh.write("\n## Policy showcase (decision-level mechanics)\n\n")
        fh.write("Hours-scale synthetic DAG (critical chain 6.5 h + parallel 1 h "
                 "deferrable branch, 8 h deadline). Proves deferral mechanics "
                 "through the real policy — not a reduction-% claim (see "
                 "aggregation-semantics note above).\n\n")
        fh.write("| stage | action | defer_until (t+) | expected_ci | "
                 "slack_s | critical | reason |\n")
        fh.write("|---|---|---|---|---|---|---|\n")
        for d in plan.decisions:
            du = (f"{d.defer_until_epoch - now_epoch:.0f}s"
                  if d.defer_until_epoch else "—")
            fh.write(f"| {d.stage_id} | {d.action} | {du} | {d.expected_ci:.1f} "
                     f"| {d.slack_s:.0f} | {d.critical} | {d.reason} |\n")
        fh.write(f"\nMakespan: bd01 {plan.makespan_s / 3600:.2f} h vs fifo "
                 f"{fifo.wall_s / 3600:.2f} h. The fifo baseline models a "
                 f"SERIALIZED FIFO queue (stages run one-at-a-time in "
                 f"topological order, so its wall = sum of durations), while "
                 f"the BD-01 plan uses a parallel ASAP model; the deferral "
                 f"itself is slack-neutral (s_flex finishes inside the main "
                 f"chain's window). deadline_misses={plan.deadline_misses}.\n")
    written.append(rpt)
    return written


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--master", default="local[4]",
                    help="Spark master (default local[4])")
    ap.add_argument("--out", default=os.path.join(REPO_ROOT, "experiments",
                                                  "results", "demo"),
                    help="artifact directory")
    ap.add_argument("--work-seconds", type=float, default=2.0,
                    help="CPU-spin budget per partition per heavy stage")
    ap.add_argument("--app-name", default="bd01-harness-demo")
    ap.add_argument("--now-epoch", type=float, default=None,
                    help="override 'now' (default: next synthetic CI peak)")
    ap.add_argument("--skip-spark", action="store_true",
                    help="Layer-1 only: synthetic durations, no pyspark needed")
    ap.add_argument("--no-showcase", action="store_true",
                    help="skip the hours-scale policy showcase artifact")
    args = ap.parse_args(argv)

    os.makedirs(args.out, exist_ok=True)
    extra: dict = {"pyspark": "n/a", "java": "n/a"}

    if args.skip_spark:
        mode = "synthetic (skip-spark)"
        records = SYNTHETIC_RECORDS
        rows = feed_hook(records, job_id=args.app_name)[1]
    else:
        mode = "real-spark"
        try:
            import pyspark  # noqa: F401
            extra["pyspark"] = pyspark.__version__
        except ImportError:
            print("[harness] pyspark unavailable; falling back to --skip-spark "
                  "mode (install: pip install pyspark==3.5.10)", file=sys.stderr)
            args.skip_spark = True
            mode = "synthetic (pyspark missing -> auto-skip)"
            records = SYNTHETIC_RECORDS
            rows = feed_hook(records, job_id=args.app_name)[1]
        else:
            try:
                import subprocess
                jv = subprocess.run(["java", "-version"], capture_output=True,
                                    text=True, timeout=10)
                extra["java"] = (jv.stderr or jv.stdout).splitlines()[0][:80]
            except Exception:
                pass
            cap = capture_profiles(args.master, args.out, args.work_seconds,
                                   args.app_name)
            records, rows = cap["completed"], cap["rows"]
            extra["event_log"] = cap["event_log"]
            extra["workload"] = cap["workload"]

    mapping, unmapped = match_manifest(DEMO_MANIFEST, records)
    mapped_count = sum(1 for v in mapping.values() if v is not None)
    if mapped_count == 0:
        print("[harness] no manifest stages matched — cannot build DAG",
              file=sys.stderr)
        return 3
    dag = build_dag(DEMO_MANIFEST, mapping, records, rows)
    durations = durations_from_rows(rows)
    # Restrict durations to DAG stages (unmapped rows excluded from pipeline).
    dag_ids = set(dag.stage_ids())
    durations = {k: v for k, v in durations.items() if k in dag_ids}

    trace, now_epoch = demo_trace_and_now(args.now_epoch)
    comparison = run_comparison(dag, durations, trace, now_epoch, args.app_name)
    written = write_artifacts(args.out, comparison, mapping, unmapped, rows,
                              trace, now_epoch, mode, extra)

    if not args.no_showcase:
        showcase = run_policy_showcase(now_epoch)
        written.extend(_write_showcase_artifacts(args.out, showcase, now_epoch))
        flex = next(d for d in showcase["plan"].decisions
                    if d.stage_id == "s_flex")
        du = (f"t+{flex.defer_until_epoch - now_epoch:.0f}s"
              if flex.defer_until_epoch else "now")
        print(f"[harness] showcase: s_flex {flex.action} -> {du} "
              f"(CI {flex.expected_ci:.0f}), misses="
              f"{showcase['plan'].deadline_misses}, makespan "
              f"{showcase['plan'].makespan_s / 3600:.2f}h vs fifo "
              f"{showcase['fifo'].wall_s / 3600:.2f}h")

    fifo, bd01 = comparison["fifo"], comparison["bd01"]
    print(f"[harness] mode={mode} | mapped stages: {mapped_count}/{len(DEMO_MANIFEST)}"
          f" | unmapped real stages: {len(unmapped)}")
    print(f"[harness] fifo:      wall={fifo.wall_s:.2f}s energy={fifo.energy_j:.0f}J "
          f"gCO2={fifo.gco2_total:.1f} avg_ci={fifo.avg_ci:.0f}")
    red = (f"{bd01.carbon_reduction_pct:.1f}%"
           if bd01.carbon_reduction_pct is not None else "n/a")
    print(f"[harness] bd01:      wall={bd01.wall_s:.2f}s energy={bd01.energy_j:.0f}J "
          f"gCO2={bd01.gco2_total:.1f} avg_ci={bd01.avg_ci:.0f} reduction={red}")
    print(f"[harness] artifacts ({len(written)}): {args.out}")
    for p in written:
        print(f"  - {os.path.relpath(p, REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
