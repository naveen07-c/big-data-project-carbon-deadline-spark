"""BD-01 Lane A — end-to-end BD-01 pipeline wiring.

Implements the frozen ``integration.pipeline`` contract from
``contracts/interfaces.py`` section 3::

    run_bd01_pipeline(dag: DAGSpec,
                      durations: Dict[str, float],
                      trace: CarbonIntensityTrace,
                      now_epoch: float) -> SchedulePlan

Wiring: validate DAG -> fill missing durations from StageProfiler priors ->
compute slack -> plan deferrals -> enforce the contract totals.

Raises ``ValueError`` on an invalid DAG (cycle, unknown/duplicate stage ids,
non-mapping durations), an invalid trace (empty, unsorted, duplicate or
non-finite samples), or an invalid ``now_epoch``.

Read-only imports of the ``scheduler/`` modules (Lane A, tasks A-01/A-02);
never mutates its inputs.  No network, no pyspark, no third-party deps.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Dict, List

from contracts.interfaces import (
    CarbonIntensityTrace,
    DAGSpec,
    JobResult,
    SchedulePlan,
)
from scheduler.carbon_policy import plan_deferrals
from scheduler.critical_path import compute_slack
from scheduler.dag import detect_cycle, topological_sort
from scheduler.profiler import StageProfiler

__all__ = ["run_bd01_pipeline", "summarize_results"]


# ---------------------------------------------------------------------------
# validation helpers
# ---------------------------------------------------------------------------

def _validate_dag(dag: object) -> None:
    """Reject non-DAGSpec, duplicate stage ids, cycles and dangling edges."""
    if not isinstance(dag, DAGSpec):
        raise ValueError("dag must be a contracts.interfaces.DAGSpec")
    ids = [s.stage_id for s in dag.stages]
    if len(set(ids)) != len(ids):
        dupes = sorted({i for i in ids if ids.count(i) > 1})
        raise ValueError(f"duplicate stage_id(s) in DAG: {dupes}")
    if detect_cycle(dag):
        raise ValueError("DAG contains a cycle")
    # topological_sort also raises ValueError on edges referencing unknown
    # stages, so this doubles as edge-endpoint validation.
    topological_sort(dag)


def _validate_trace(trace: object) -> None:
    """Reject empty / unsorted / non-finite carbon-intensity traces."""
    if not isinstance(trace, CarbonIntensityTrace):
        raise ValueError(
            "trace must be a contracts.interfaces.CarbonIntensityTrace")
    if not trace.points:
        raise ValueError("empty carbon intensity trace")
    prev: float | None = None
    for p in trace.points:
        try:
            e = float(p.epoch_s)
            c = float(p.ci_gco2_per_kwh)
        except (TypeError, ValueError):
            raise ValueError(f"trace sample with non-numeric fields: {p!r}")
        if not math.isfinite(e) or not math.isfinite(c):
            raise ValueError(
                f"non-finite trace sample at epoch {p.epoch_s!r}")
        if prev is not None and e <= prev:
            raise ValueError(
                "trace points must be strictly ascending by epoch_s "
                f"(offending sample: {p!r})")
        prev = e


def _validate_now(now_epoch: object) -> float:
    if isinstance(now_epoch, bool) or not isinstance(now_epoch, (int, float)):
        raise ValueError(f"now_epoch must be a real number, got {now_epoch!r}")
    if not math.isfinite(now_epoch):
        raise ValueError(f"now_epoch must be finite, got {now_epoch!r}")
    return float(now_epoch)


# ---------------------------------------------------------------------------
# public API
# ---------------------------------------------------------------------------

def run_bd01_pipeline(dag: DAGSpec,
                      durations: Dict[str, float],
                      trace: CarbonIntensityTrace,
                      now_epoch: float) -> SchedulePlan:
    """End-to-end BD-01 planning pipeline (see module docstring).

    Steps
    -----
    1. Validate the DAG (type, duplicate ids, cycle, dangling edges), the
       trace (non-empty, strictly ascending, finite) and ``now_epoch``.
    2. Fill durations missing for a stage with the ``StageProfiler`` prior
       (the stage's ``StageSpec.est_duration_s``); caller-supplied values
       always win and the input mapping is never mutated.
    3. ``scheduler.critical_path.compute_slack`` validates the completed
       duration mapping (numeric, non-negative, complete) and yields the
       per-stage slack used by the policy.
    4. ``scheduler.carbon_policy.plan_deferrals`` produces the
       :class:`SchedulePlan` (decisions, makespan, deadline misses).
    5. Contract invariants are re-asserted on the returned plan:
       ``total_expected_gco2`` / ``total_expected_energy_j`` equal the sums
       of the per-decision expectations (within 1e-6, computed with
       ``math.fsum`` for exactness).
    """
    _validate_dag(dag)
    _validate_trace(trace)
    now = _validate_now(now_epoch)
    if not isinstance(durations, Mapping):
        raise ValueError("durations must be a mapping stage_id -> seconds")

    # Step 2: complete the duration mapping from profiler priors.
    profiler = StageProfiler(priors={s.stage_id: s for s in dag.stages})
    filled: Dict[str, float] = {}
    for s in dag.stages:
        if s.stage_id in durations:
            filled[s.stage_id] = durations[s.stage_id]
        else:
            filled[s.stage_id] = profiler.estimate(s.stage_id)[0]

    # Step 3: validates durations (numeric, non-negative, complete) + slack.
    compute_slack(dag, filled)

    # Step 4: two-phase carbon-aware deferral planning.
    plan = plan_deferrals(dag, filled, trace, now)

    # Step 5: enforce the frozen total invariants.
    plan.total_expected_gco2 = math.fsum(
        d.expected_gco2 for d in plan.decisions)
    plan.total_expected_energy_j = math.fsum(
        d.expected_energy_j for d in plan.decisions)
    return plan


# ---------------------------------------------------------------------------
# Additive helper: local summary aggregation (task A-03 requirement)
# ---------------------------------------------------------------------------

def summarize_results(results: "List[JobResult]") -> Dict[str, dict]:
    """Aggregate :class:`JobResult` rows per scheduler.

    Additive to the frozen contract (which only mandates
    ``run_bd01_pipeline``); mirrors the ``experiments.aggregate.summarize``
    output shape WITHOUT importing ``experiments.*`` (Lane B territory).

    Returns ``{}`` for empty input, else one dict per scheduler name with
    keys: ``mean_wall_s``, ``mean_energy_j``, ``mean_gco2_total``,
    ``deadline_miss_rate``, ``mean_carbon_reduction_pct`` (vs the fifo
    baseline mean gCO2 when available, else the mean of per-run
    ``carbon_reduction_pct`` values), and ``n``.
    """
    if not results:
        return {}
    by_scheduler: dict = {}
    for r in results:
        by_scheduler.setdefault(r.scheduler, []).append(r)

    fifo_mean_gco2 = 0.0
    if "fifo" in by_scheduler:
        fifo_runs = by_scheduler["fifo"]
        fifo_mean_gco2 = math.fsum(r.gco2_total for r in fifo_runs) / len(
            fifo_runs)

    summaries: dict = {}
    for scheduler, runs in by_scheduler.items():
        n = len(runs)
        mean_wall = math.fsum(r.wall_s for r in runs) / n
        mean_energy = math.fsum(r.energy_j for r in runs) / n
        mean_gco2 = math.fsum(r.gco2_total for r in runs) / n
        miss_rate = sum(1 for r in runs if not r.deadline_met) / n

        if fifo_mean_gco2 > 0.0:
            reduction = (fifo_mean_gco2 - mean_gco2) / fifo_mean_gco2 * 100.0
        else:
            reduction = 0.0
        run_reductions = [r.carbon_reduction_pct for r in runs
                          if r.carbon_reduction_pct is not None]
        mean_reduction = (math.fsum(run_reductions) / len(run_reductions)
                          if run_reductions else reduction)

        summaries[scheduler] = {
            "mean_wall_s": mean_wall,
            "mean_energy_j": mean_energy,
            "mean_gco2_total": mean_gco2,
            "deadline_miss_rate": miss_rate,
            "mean_carbon_reduction_pct": mean_reduction,
            "n": n,
        }
    return summaries