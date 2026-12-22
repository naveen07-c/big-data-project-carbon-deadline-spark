"""Naive Carbon-aware baseline scheduler for BD-01.

Greedy: for each stage, wait for the next global CI minimum within its
deadline slack. Ignores precedence feasibility beyond a simple chain check.
Deliberately naive — a comparison baseline, not the contribution.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Set, Tuple

from contracts.interfaces import (
    DAGSpec,
    StageSpec,
    CarbonIntensityTrace,
    JobResult,
    energy_j_to_gco2,
)


DEFAULT_POWER_W = 200.0


def _stage_energy(stage: StageSpec, duration: float) -> float:
    return stage.energy_j if stage.energy_j is not None else duration * DEFAULT_POWER_W


def _find_next_ci_minimum(
    trace: CarbonIntensityTrace,
    start_epoch: float,
    latest_start: float,
) -> float:
    """Find the time of the next CI minimum within [start_epoch, latest_start].

    Samples the trace at its resolution to find the minimum. If the trace
    doesn't cover the window, returns start_epoch (run now).
    """
    if not trace.points:
        return start_epoch

    # If trace doesn't extend to latest_start, can't look ahead
    trace_end = trace.points[-1].epoch_s
    if trace_end < start_epoch:
        return start_epoch

    # Sample at trace resolution (or 1 minute if not available)
    try:
        resolution = trace.resolution_s()
    except ValueError:
        resolution = 60.0

    # Clamp search window to trace range
    search_end = min(latest_start, trace_end)
    if search_end <= start_epoch:
        return start_epoch

    best_t = start_epoch
    best_ci = trace.ci_at(start_epoch)

    t = start_epoch
    while t <= search_end:
        ci = trace.ci_at(t)
        if ci < best_ci:
            best_ci = ci
            best_t = t
        t += resolution

    return best_t


def run(
    dag: DAGSpec,
    durations: Dict[str, float],
    trace: CarbonIntensityTrace,
    now_epoch: float,
) -> JobResult:
    """Execute naive carbon-aware schedule and return measured JobResult."""
    # Precompute energy and deadlines for each stage
    stage_energy: Dict[str, float] = {}
    stage_deadline: Dict[str, Optional[float]] = {}
    for stage in dag.stages:
        dur = durations.get(stage.stage_id, stage.est_duration_s)
        stage_energy[stage.stage_id] = _stage_energy(stage, dur)
        stage_deadline[stage.stage_id] = stage.deadline_s

    completed: Set[str] = set()
    finish_time: Dict[str, float] = {}
    stage_results: List[dict] = []
    current_time = now_epoch

    all_stages = set(dag.stage_ids())

    # Process stages in topological order (simple chain check)
    # But for each stage, defer to next CI minimum within its slack
    # Topological order for deterministic processing
    in_degree: Dict[str, int] = {s.stage_id: 0 for s in dag.stages}
    for p, c in dag.edges:
        in_degree[c] += 1
    queue = [s for s in dag.stage_ids() if in_degree[s] == 0]
    queue.sort()
    topo_order: List[str] = []
    while queue:
        sid = queue.pop(0)
        topo_order.append(sid)
        for child in dag.children(sid):
            in_degree[child] -= 1
            if in_degree[child] == 0:
                queue.append(child)
        queue.sort()

    if len(topo_order) != len(dag.stages):
        raise ValueError("DAG has a cycle")

    for sid in topo_order:
        stage = dag.get_stage(sid)
        dur = durations.get(sid, stage.est_duration_s)
        energy_j = stage_energy[sid]
        deadline = stage_deadline[sid]

        # Earliest start respecting parents (simple chain check)
        parent_finish = max((finish_time[p] for p in dag.parents(sid)), default=now_epoch)
        earliest_start = max(current_time, parent_finish)

        # Latest start = deadline - duration (if deadline exists)
        if deadline is not None:
            latest_start = deadline - dur
            if latest_start < earliest_start:
                latest_start = earliest_start  # deadline already missed, run ASAP
        else:
            # No deadline: look ahead up to 24 hours or trace end
            trace_end = trace.points[-1].epoch_s if trace.points else earliest_start + 86400
            latest_start = min(earliest_start + 86400, trace_end)

        # Find next CI minimum within slack window
        target_start = _find_next_ci_minimum(trace, earliest_start, latest_start)

        # Wait until target_start (but not before parents done)
        start = max(target_start, parent_finish)
        end = start + dur

        # Carbon at midpoint
        mid = start + dur / 2.0
        ci = trace.ci_at(mid)
        gco2 = energy_j_to_gco2(energy_j, ci)

        finish_time[sid] = end
        current_time = max(current_time, end)
        completed.add(sid)

        stage_results.append({
            "stage_id": sid,
            "start": start,
            "end": end,
            "energy_j": energy_j,
            "gco2": gco2,
            "ci": ci,
            "deadline_s": deadline,
        })

    # Compute aggregates
    wall_s = max((r["end"] for r in stage_results), default=now_epoch) - now_epoch
    total_energy_j = sum(r["energy_j"] for r in stage_results)
    total_gco2 = sum(r["gco2"] for r in stage_results)

    deadline_met = all(
        (r["deadline_s"] is None or r["end"] <= r["deadline_s"])
        for r in stage_results
    )

    run_start = min((r["start"] for r in stage_results), default=now_epoch)
    run_end = max((r["end"] for r in stage_results), default=now_epoch)
    if run_end > run_start:
        weighted_ci_sum = sum(r["ci"] * (r["end"] - r["start"]) for r in stage_results)
        avg_ci = weighted_ci_sum / (run_end - run_start)
    else:
        avg_ci = trace.ci_at(now_epoch)

    job_id = dag.stages[0].stage_id.split("_")[0] if dag.stages else "job"

    return JobResult(
        job_id=job_id,
        scheduler="naive_carbon",
        wall_s=wall_s,
        energy_j=total_energy_j,
        gco2_total=total_gco2,
        deadline_s=None,
        deadline_met=deadline_met,
        avg_ci=avg_ci,
        carbon_reduction_pct=None,
    )