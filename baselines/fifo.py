"""FIFO/ASAP baseline scheduler for BD-01.

Runs stages as soon as their predecessors finish, ignoring carbon intensity.
Energy uses StageSpec.energy_j when present, else duration_s * 200.0 W.
Carbon uses time-weighted CI at each stage's execution window midpoint.
"""
from __future__ import annotations

from typing import Dict, List, Optional

from contracts.interfaces import (
    DAGSpec,
    StageSpec,
    CarbonIntensityTrace,
    JobResult,
    energy_j_to_gco2,
)


DEFAULT_POWER_W = 200.0


def _topological_order(dag: DAGSpec) -> List[str]:
    """Return stages in topological order (parents before children)."""
    # Kahn's algorithm
    in_degree: Dict[str, int] = {s.stage_id: 0 for s in dag.stages}
    for p, c in dag.edges:
        in_degree[c] += 1

    queue = [s for s in dag.stage_ids() if in_degree[s] == 0]
    queue.sort()  # deterministic tie-breaking

    order: List[str] = []
    while queue:
        sid = queue.pop(0)
        order.append(sid)
        for child in dag.children(sid):
            in_degree[child] -= 1
            if in_degree[child] == 0:
                queue.append(child)
        queue.sort()

    if len(order) != len(dag.stages):
        raise ValueError("DAG has a cycle")
    return order


def run(
    dag: DAGSpec,
    durations: Dict[str, float],
    trace: CarbonIntensityTrace,
    now_epoch: float,
) -> JobResult:
    """Execute FIFO/ASAP schedule and return measured JobResult."""
    order = _topological_order(dag)

    # Track finish time per stage
    finish_time: Dict[str, float] = {}
    stage_results: List[dict] = []  # each: stage_id, start, end, energy_j, gco2

    current_time = now_epoch

    for sid in order:
        stage = dag.get_stage(sid)
        dur = durations.get(sid, stage.est_duration_s)

        # Earliest start = max(now, all parents finished)
        parent_finish = max((finish_time[p] for p in dag.parents(sid)), default=now_epoch)
        start = max(current_time, parent_finish)
        end = start + dur

        # Energy: StageSpec.energy_j if present, else duration * 200W
        energy_j = stage.energy_j if stage.energy_j is not None else dur * DEFAULT_POWER_W

        # Carbon: CI at window midpoint
        mid = start + dur / 2.0
        ci = trace.ci_at(mid)
        gco2 = energy_j_to_gco2(energy_j, ci)

        finish_time[sid] = end
        current_time = max(current_time, end)

        stage_results.append({
            "stage_id": sid,
            "start": start,
            "end": end,
            "energy_j": energy_j,
            "gco2": gco2,
            "ci": ci,
            "deadline_s": stage.deadline_s,
        })

    # Compute aggregates
    wall_s = max((r["end"] for r in stage_results), default=now_epoch) - now_epoch
    total_energy_j = sum(r["energy_j"] for r in stage_results)
    total_gco2 = sum(r["gco2"] for r in stage_results)

    # Deadline met: all stages with deadlines finish before their deadline
    deadline_met = all(
        (r["deadline_s"] is None or r["end"] <= r["deadline_s"])
        for r in stage_results
    )

    # Time-weighted average CI over the run window
    run_start = min((r["start"] for r in stage_results), default=now_epoch)
    run_end = max((r["end"] for r in stage_results), default=now_epoch)
    if run_end > run_start:
        # Approximate by sampling at each stage midpoint weighted by duration
        weighted_ci_sum = sum(r["ci"] * (r["end"] - r["start"]) for r in stage_results)
        avg_ci = weighted_ci_sum / (run_end - run_start)
    else:
        avg_ci = trace.ci_at(now_epoch)

    # Job ID from first stage or default
    job_id = dag.stages[0].stage_id.split("_")[0] if dag.stages else "job"

    return JobResult(
        job_id=job_id,
        scheduler="fifo",
        wall_s=wall_s,
        energy_j=total_energy_j,
        gco2_total=total_gco2,
        deadline_s=None,  # job-level deadline not specified in DAGSpec
        deadline_met=deadline_met,
        avg_ci=avg_ci,
        carbon_reduction_pct=None,  # baseline, no comparison
    )