"""BD-01 shared interface contracts — FROZEN (Phase 0).

ORCHESTRATOR-ONLY FILE. Lane A (Hermes) and Lane B (OpenCode) workers MUST
NOT edit this file. If a needed signature is missing or wrong, emit a report
with ``"status": "blocked", "blocker_type": "icr_required"`` and stop.

Project: Carbon- and Deadline-Aware Task Scheduling for Apache Spark (BD-01)
Problem:  minimize  sum_s  E_s * CI(t_s)  subject to stage deadlines,
          precedence (DAG), and cluster capacity, on Spark 3.5.

This module defines:
  1. Core dataclasses shared across lanes (DAG, trace, decisions, results).
  2. CSV column contracts (carbon traces, stage-energy logs, results).
  3. Function signatures each lane MUST implement (see per-module sections).
  4. The worker report JSON schema written to .agent-ops/reports/.

Units are SI unless stated: seconds, joules, grams CO2, gCO2/kWh, epoch UTC.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

CONTRACT_VERSION = "1.0.0"

# ---------------------------------------------------------------------------
# 1. Core dataclasses
# ---------------------------------------------------------------------------


@dataclass
class StageSpec:
    """One Spark stage in a job's DAG.

    Attributes:
        stage_id:      unique stage identifier (e.g. "stage_3").
        num_tasks:     number of Spark tasks in the stage.
        est_duration_s: estimated wall-clock runtime in seconds (profiler or
                        user prior). Must be > 0.
        deadline_s:    optional absolute deadline for this stage, epoch seconds.
        deferrable:    whether the scheduler may postpone this stage to a
                        lower-carbon window. Non-deferrable stages run ASAP.
        energy_j:      optional measured/predicted stage energy in joules.
    """

    stage_id: str
    num_tasks: int = 1
    est_duration_s: float = 60.0
    deadline_s: Optional[float] = None
    deferrable: bool = True
    energy_j: Optional[float] = None


@dataclass
class DAGSpec:
    """Job DAG: stages + precedence edges (parent -> child).

    ``edges`` lists (parent_stage_id, child_stage_id); a child may only start
    after ALL of its parents completed. Must be acyclic (enforced by
    ``scheduler.dag.detect_cycle``).
    """

    stages: List[StageSpec] = field(default_factory=list)
    edges: List[Tuple[str, str]] = field(default_factory=list)

    def stage_ids(self) -> List[str]:
        return [s.stage_id for s in self.stages]

    def get_stage(self, stage_id: str) -> StageSpec:
        for s in self.stages:
            if s.stage_id == stage_id:
                return s
        raise KeyError(stage_id)

    def parents(self, stage_id: str) -> List[str]:
        return [p for p, c in self.edges if c == stage_id]

    def children(self, stage_id: str) -> List[str]:
        return [c for p, c in self.edges if p == stage_id]


@dataclass
class CarbonIntensityPoint:
    """One sample of grid carbon intensity."""

    epoch_s: float          # sample time, UTC epoch seconds
    ci_gco2_per_kwh: float  # grid carbon intensity, gCO2 per kWh


@dataclass
class CarbonIntensityTrace:
    """Time-ordered grid carbon-intensity trace I(t).

    Invariant: ``points`` sorted ascending by ``epoch_s``, no duplicate
    epochs. Between samples, linear interpolation is used
    (``ci_at``). Outside the trace range, clamp to first/last value.
    """

    zone: str = "IN"  # e.g. "IN", "IN-WE", national India
    points: List[CarbonIntensityPoint] = field(default_factory=list)
    source: str = "synthetic"  # provenance: energymap.in / electricitymaps / synthetic

    def ci_at(self, epoch_s: float) -> float:
        """Carbon intensity at time t with linear interpolation + clamping.

        Reference implementation (orchestrator, Phase 0 fix — Lane B's
        data_pipeline.india_grid must return traces that satisfy these
        invariants; tests/lane_b pins them):
          - empty trace -> raise ValueError
          - t before first point -> first value; after last -> last value
          - between samples -> linear interpolation
        """
        if not self.points:
            raise ValueError("empty carbon intensity trace")
        import bisect
        epochs = [p.epoch_s for p in self.points]
        i = bisect.bisect_left(epochs, epoch_s)
        if i == 0:
            return self.points[0].ci_gco2_per_kwh
        if i >= len(self.points):
            return self.points[-1].ci_gco2_per_kwh
        lo, hi = self.points[i - 1], self.points[i]
        if hi.epoch_s == lo.epoch_s:
            return lo.ci_gco2_per_kwh
        frac = (epoch_s - lo.epoch_s) / (hi.epoch_s - lo.epoch_s)
        return lo.ci_gco2_per_kwh + frac * (hi.ci_gco2_per_kwh - lo.ci_gco2_per_kwh)

    def resolution_s(self) -> float:
        """Median gap between consecutive samples, in seconds.

        Raises ValueError when fewer than 2 points are present.
        """
        if len(self.points) < 2:
            raise ValueError("need at least 2 points to compute resolution")
        import statistics
        gaps = [b.epoch_s - a.epoch_s
                for a, b in zip(self.points, self.points[1:])]
        return float(statistics.median(gaps))


@dataclass
class DeferralDecision:
    """Scheduler decision for one stage.

    Attributes:
        stage_id:            target stage.
        action:              "run_now" or "defer_until".
        defer_until_epoch:   for defer_until: earliest execution start (epoch s);
                             None for run_now.
        expected_ci:         predicted CI at execution time (gCO2/kWh).
        expected_energy_j:   predicted stage energy (J).
        expected_gco2:       expected_energy_j / 3.6e6 * expected_ci
                             (J -> kWh is /3.6e6; gCO2 = kWh * CI).
        slack_s:             latest-start minus earliest-start for this stage.
        critical:            True if stage lies on the critical path (slack <= eps).
        reason:              short human-readable justification.
    """

    stage_id: str
    action: str
    defer_until_epoch: Optional[float] = None
    expected_ci: float = 0.0
    expected_energy_j: float = 0.0
    expected_gco2: float = 0.0
    slack_s: float = 0.0
    critical: bool = False
    reason: str = ""


@dataclass
class SchedulePlan:
    """Output of the carbon-aware deferral policy (Lane A)."""

    decisions: List[DeferralDecision] = field(default_factory=list)
    total_expected_gco2: float = 0.0
    total_expected_energy_j: float = 0.0
    makespan_s: float = 0.0
    deadline_misses: int = 0  # stages predicted to finish after their deadline

    def decision_for(self, stage_id: str) -> Optional[DeferralDecision]:
        for d in self.decisions:
            if d.stage_id == stage_id:
                return d
        return None


@dataclass
class JobResult:
    """Measured outcome of one job run under one scheduler (Lane B experiments)."""

    job_id: str
    scheduler: str          # "fifo" | "dsfs_energy" | "naive_carbon" | "bd01_carbon_deadline"
    wall_s: float           # makespan, seconds
    energy_j: float         # total RAPL-measured energy, joules
    gco2_total: float       # total operational carbon, gCO2
    deadline_s: Optional[float] = None
    deadline_met: bool = True
    avg_ci: float = 0.0     # time-weighted average CI during execution, gCO2/kWh
    carbon_reduction_pct: Optional[float] = None  # vs FIFO baseline, %


# ---------------------------------------------------------------------------
# 2. CSV column contracts (exact header names, in order)
# ---------------------------------------------------------------------------

# data_pipeline: cleaned India-grid carbon trace CSV (also the loader input).
CARBON_TRACE_COLUMNS = [
    "timestamp_epoch",            # float, UTC epoch seconds
    "zone",                       # str, e.g. "IN", "IN-WE"
    "carbon_intensity_gco2_per_kwh",  # float, >= 0
    "source",                     # str, provenance tag
]

# telemetry: per-stage energy log written by the SparkListener CSV logger.
STAGE_ENERGY_COLUMNS = [
    "timestamp_epoch",   # float, stage completion time
    "job_id",            # str
    "stage_id",          # str (Spark stage id as string)
    "attempt",           # int, Spark attempt number
    "duration_s",        # float
    "energy_j",          # float, RAPL delta energy attributed to the stage
    "cpu_time_s",        # float, aggregated task CPU time
    "num_tasks",         # int
    "source",            # str, e.g. "rapl" | "kepler" | "simulated"
]

# experiments/baselines: aggregated run results table.
RESULTS_COLUMNS = [
    "job_id",
    "scheduler",
    "wall_s",
    "energy_j",
    "gco2_total",
    "deadline_s",
    "deadline_met",       # bool written as "true"/"false"
    "avg_ci",
    "carbon_reduction_pct",
]

# CEA grid emission factor fallback (India, FY 2025-26, CO2 Baseline DB v22.0).
# Used ONLY when no live CI trace is available; traces take precedence.
INDIA_CEA_EF_TCO2_PER_MWH = 0.675  # tCO2/MWh == gCO2/kWh * 1000 -> 675 gCO2/kWh
INDIA_CEA_EF_GCO2_PER_KWH = INDIA_CEA_EF_TCO2_PER_MWH * 1000.0  # 675.0


# ---------------------------------------------------------------------------
# 3. Required implementations (signatures are FROZEN)
# ---------------------------------------------------------------------------
# Lane A — scheduler/ (Hermes subagents)
# ---------------------------------------------------------------------------
#
# scheduler.dag:
#   parse_dag(spec: dict) -> DAGSpec
#       dict form: {"stages": [{"stage_id":..., "num_tasks":...,
#                   "est_duration_s":..., "deadline_s":..., "deferrable":...,
#                   "energy_j":...}, ...], "edges": [[parent, child], ...]}
#       Raises ValueError on: duplicate stage_id, edge referencing unknown
#       stage, cycle (use detect_cycle).
#   topological_sort(dag: DAGSpec) -> List[str]
#       Deterministic: ties broken by stage_id ascending. Raises ValueError on cycle.
#   detect_cycle(dag: DAGSpec) -> bool
#
# scheduler.critical_path:
#   compute_slack(dag: DAGSpec, durations: Dict[str, float]) -> Dict[str, float]
#       durations: stage_id -> estimated/actual seconds. Forward-backward pass.
#       Non-negative for valid DAGs. Critical path = max-duration chain.
#   classify_critical(dag, durations, eps: float = 1e-6) -> Dict[str, bool]
#       True where slack <= eps.
#
# scheduler.carbon_policy:
#   plan_deferrals(dag: DAGSpec,
#                  durations: Dict[str, float],
#                  trace: CarbonIntensityTrace,
#                  now_epoch: float,
#                  capacity_stages_per_slot: int = 1,
#                  ci_lookahead_s: float = 3600.0) -> SchedulePlan
#       Two-phase heuristic (per report/implementation_research.md):
#         phase 1 — profile: slack + critical classification.
#         phase 2 — defer: non-critical, deferrable stages may shift to the
#           lowest-CI window within their slack, respecting precedence
#           (a child never starts before all parents finish) and deadlines
#           (a stage may never be deferred past its own deadline).
#       Deterministic given inputs. total_expected_gco2 must equal the sum of
#       decision.expected_gco2 (tolerance 1e-6).
#
# scheduler.profiler:
#   class StageProfiler:
#       record(stage_id: str, duration_s: float, energy_j: float) -> None
#       estimate(stage_id: str) -> Tuple[float, float]  # (duration_s, energy_j)
#           Uses last observed value; falls back to StageSpec prior if never seen.
#       reset() -> None
#
# scheduler.listener_hook:
#   class SparkStageListenerHook:
#       Duck-typed SparkListener: onStageSubmitted(event), onStageCompleted(event),
#       onTaskEnd(event). Events are dicts mirroring Spark event-log JSON keys:
#         stage submitted: {"Stage Info": {"Stage ID": int, "Stage Name": str,
#                          "Num Tasks": int, "Submission Time": float(ms)}}
#         stage completed: {"Stage Info": {..., "Completion Time": float(ms)},
#                          "Task Metrics": {...}}
#         task end:        {"Task ID": int, "Stage ID": int, "Launch Time": float,
#                          "Finish Time": float, "Result Tasks": ...}
#       Feeds a StageProfiler and emits STAGE_ENERGY_COLUMNS rows via an
#       injected logger callback: logger(row: dict) -> None.
#       Must not import pyspark (unit-testable without a Spark cluster).
#
# integration.pipeline:
#   run_bd01_pipeline(dag: DAGSpec,
#                     durations: Dict[str, float],
#                     trace: CarbonIntensityTrace,
#                     now_epoch: float) -> SchedulePlan
#       End-to-end wiring: validate DAG -> compute slack -> plan deferrals ->
#       attach profiler estimates. Raises ValueError on invalid DAG/trace.
#
# integration.spark_driver:
#   build_fair_scheduler_xml(plan: SchedulePlan, critical_weight: int = 1000,
#                            flex_weight: int = 1) -> str
#       Renders a fairscheduler.xml string: critical stages -> pool with
#       critical_weight, carbon-flex stages -> pool with flex_weight.
#   build_executor_plan(plan: SchedulePlan, now_epoch: float,
#                       window_s: float = 3600.0) -> List[Tuple[float, int]]
#       (start_epoch, executor_count) ramp: full capacity during low-CI windows,
#       minimum (1) during high-CI deferral gaps. Deterministic.
#
# Lane B — telemetry/, data_pipeline/, baselines/, experiments/ (OpenCode workers)
# ---------------------------------------------------------------------------
#
# telemetry.rapl_reader:
#   class RaplReader:
#       __init__(self, base_dir: str = "/sys/class/powercap")
#       domains() -> List[str]                 # e.g. ["intel-rapl:0", ":0:dram"]
#       read_energy_uj(domain: str) -> int     # raw counter, may have wrapped
#       energy_uj_since(start_uj: int, domain: str,
#                       max_range_uj: Optional[int] = None) -> int
#           Wraparound-aware delta: if current < start, add max_energy_range_uj
#           (read from <domain>/max_energy_range_uj when max_range_uj is None).
#       power_w(domain: str, elapsed_s: float) -> float  # deltaE/dt via helper
#   All sysfs access goes through an injectable path resolver so tests can use
#   a tmp_path fixture; NO real /sys reads at import time.
#
# telemetry.stage_logger:
#   class StageCsvLogger:
#       __init__(self, path: str, source: str = "rapl")
#       log_stage(row: dict) -> None
#           row keys == STAGE_ENERGY_COLUMNS minus "source" (added internally).
#           Creates file+header on first write; appends thereafter.
#           Atomic-enough for single-writer: write via temp file + os.replace.
#
# data_pipeline.india_grid:
#   load_clean_trace(path: str) -> CarbonIntensityTrace
#       Reads CSV with CARBON_TRACE_COLUMNS (extra columns ignored; column
#       order may differ — map by header name). Cleans: drops rows with
#       non-finite or negative CI, unparseable timestamps, duplicate epochs;
#       sorts by epoch; returns trace with source from the file's "source" col
#       or "csv".
#   make_synthetic_trace(start_epoch: float, hours: float,
#                        resolution_s: float = 900.0,
#                        base_ci: float = 400.0,
#                        amplitude: float = 150.0,
#                        zone: str = "IN") -> CarbonIntensityTrace
#       Deterministic sinusoid-ish daily pattern for tests/demos:
#       ci(t) = base + amplitude * sin(2*pi*(t/86400) - pi/2)  (min at ~06:00,
#       max at ~18:00 local-agnostic). Must satisfy trace invariants.
#
# data_pipeline.smart_city:
#   preprocess_smart_city_csv(path: str) -> List[dict]
#       Accepts CSVs with columns {timestamp_epoch|timestamp, zone?,
#       traffic_flow?, air_quality?, ...}. Normalizes: epoch seconds float,
#       drops malformed rows, returns list of row dicts sorted by epoch with
#       keys lowercased/stripped. Unknown columns pass through unchanged.
#
# data_pipeline.dsfs:
#   segregate(rows: List[dict], energy_threshold_j: float) -> Tuple[List[dict], List[dict]]
#       DSFS-style split (Ishak et al. 2024): rows with energy_j >= threshold
#       -> "hot" list; else "cold". Stable order preserved. Rows missing
#       energy_j are treated as 0.0 (cold).
#
# baselines:
#   baselines.fifo.run(dag: DAGSpec, durations: Dict[str, float],
#                      trace: CarbonIntensityTrace, now_epoch: float) -> JobResult
#       ASAP schedule ignoring CI; energy from durations*avg_power_w (default
#       200.0 W const); gCO2 from time-weighted CI over the run window.
#   baselines.dsfs_energy.run(...) -> JobResult
#       Orders stages by energy descending (DSFS energy-only idea), no CI look.
#   baselines.naive_carbon.run(...) -> JobResult
#       Greedy: always wait for the next global CI minimum within deadline
#       slack, ignoring precedence feasibility beyond a simple chain check.
#       (Deliberately naive — it is a comparison baseline, not the contribution.)
#
# experiments.aggregate:
#   summarize(results: List[JobResult]) -> Dict[str, dict]
#       Per-scheduler: mean wall_s, mean energy_j, mean gco2_total,
#       deadline_miss_rate, mean carbon_reduction_pct (vs fifo), n.
#   results_to_csv(results: List[JobResult], path: str) -> None
#       Writes RESULTS_COLUMNS header + rows (bool -> "true"/"false").
#
# experiments.plots:
#   make_plots(summaries: Dict[str, dict], results: List[JobResult],
#              out_dir: str) -> List[str]
#       matplotlib (Agg backend), writes PNGs: carbon_by_scheduler.png,
#       energy_by_scheduler.png, makespan_by_scheduler.png,
#       deadline_miss_rate.png. Returns sorted list of written paths.
#       Must NOT require a display; use matplotlib.use("Agg").
#
# ---------------------------------------------------------------------------
# 4. Worker report JSON schema (.agent-ops/reports/<task-id>.json)
# ---------------------------------------------------------------------------

REPORT_REQUIRED_KEYS = [
    "task_id",            # str
    "lane",               # "lane_a" | "lane_b"
    "harness",            # "hermes" | "opencode"
    "model_used",         # str
    "status",             # "done" | "blocked" | "failed"
    "branch",             # str (git frozen: use "main" placeholder)
    "commit_sha",         # str (git frozen: "" allowed)
    "pushed_to_remote",   # bool (git frozen: false)
    "files_changed",      # List[str]
    "tests_run",          # str, the exact pytest command used
    "tests_passed",       # bool
    "summary",            # str
    "blocker_type",       # None | "icr_required" | "test_failure" | "rate_limit"
    "notes_for_orchestrator",  # str
]

HEARTBEAT_REQUIRED_KEYS = [
    "task_id", "harness", "model", "pid", "state",
    "progress_pct", "current_step", "updated_at_epoch",
]
HEARTBEAT_STATES = [
    "queued", "starting", "running", "testing", "committed",
    "rate_limited", "blocked", "failed", "done",
]

# Energy <-> carbon conversion helpers (single source of truth).
JOULES_PER_KWH = 3.6e6


def energy_j_to_gco2(energy_j: float, ci_gco2_per_kwh: float) -> float:
    """Convert stage energy (J) + CI (gCO2/kWh) -> operational carbon (gCO2)."""
    return energy_j / JOULES_PER_KWH * ci_gco2_per_kwh


def gco2_to_energy_j(gco2: float, ci_gco2_per_kwh: float) -> float:
    """Inverse of energy_j_to_gco2. Raises ValueError on non-positive CI."""
    if ci_gco2_per_kwh <= 0:
        raise ValueError("CI must be positive")
    return gco2 / ci_gco2_per_kwh * JOULES_PER_KWH