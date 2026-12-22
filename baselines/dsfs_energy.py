"""DSFS Energy-only baseline scheduler for BD-01.

Orders runnable stages by energy descending (DSFS energy-only idea from Ishak et al. 2024),
no carbon intensity look-ahead. Respects precedence constraints.
"""
from __future__ import annotations

from typing import Dict, List, Set

from contracts.interfaces import (
    DAGSpec,
    StageSpec,
    CarbonIntensityTrace,
    JobResult,
    energy_j_to_gco2,
)


DEFAULT_POWER_W = 200.0


def _stage_energy(stage: StageSpec, duration: float) -> float:
    """Return stage energy: StageSpec.energy_j if present, else duration * 200W."""
    return stage.energy_j if stage.energy_j is not None else duration * DEFAULT_POWER_W


def run(
    dag: DAGSpec,
    durations: Dict[str, float],
    trace: CarbonIntensityTrace,
    now_epoch: float,
) -> JobResult:
    """Execute DSFS energy-descending schedule and return measured JobResult."""
    # Precompute energy for each stage
    stage_energy: Dict[str, float] = {}
    for stage in dag.stages:
        dur = durations.get(stage.stage_id, stage.est_duration_s)
        stage_energy[stage.stage_id] = _stage_energy(stage, dur)

    # Track state
    completed: Set[str] = set()
    finish_time: Dict[str, float] = {}
    stage_results: List[dict] = []
    current_time = now_epoch

    # All stage IDs
    all_stages = set(dag.stage_ids())

    while completed != all_stages:
        # Find runnable stages: all parents completed
        runnable = [
            sid for sid in all_stages - completed
            if all(p in completed for p in dag.parents(sid))
        ]

        if not runnable:
            raise ValueError("DAG has a cycle or unsatisfiable dependencies")

        # Pick highest energy stage
        runnable.sort(key=lambda s: (-stage_energy[s], s))  # energy desc, then id for tie-break
        sid = runnable[0]

        stage = dag.get_stage(sid)
        dur = durations.get(sid, stage.est_duration_s)
        energy_j = stage_energy[sid]

        # Earliest start = max(now, all parents finished)
        parent_finish = max((finish_time[p] for p in dag.parents(sid)), default=now_epoch)
        start = max(current_time, parent_finish)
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
            "deadline_s": stage.deadline_s,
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
        scheduler="dsfs_energy",
        wall_s=wall_s,
        energy_j=total_energy_j,
        gco2_total=total_gco2,
        deadline_s=None,
        deadline_met=deadline_met,
        avg_ci=avg_ci,
        carbon_reduction_pct=None,
    )