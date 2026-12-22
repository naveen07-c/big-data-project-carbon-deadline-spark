"""Results aggregation and CSV export for BD-01 experiments."""
from __future__ import annotations

from typing import Dict, List

from contracts.interfaces import JobResult, RESULTS_COLUMNS


def summarize(results: List[JobResult]) -> Dict[str, dict]:
    """Compute per-scheduler summary statistics.

    Returns dict keyed by scheduler name with:
      - mean_wall_s
      - mean_energy_j
      - mean_gco2_total
      - deadline_miss_rate
      - mean_carbon_reduction_pct (vs fifo baseline)
      - n (number of runs)
    """
    if not results:
        return {}

    # Group by scheduler
    by_scheduler: Dict[str, List[JobResult]] = {}
    for r in results:
        by_scheduler.setdefault(r.scheduler, []).append(r)

    # Find FIFO baseline mean gco2 for carbon reduction calculation
    fifo_gco2_mean = 0.0
    if "fifo" in by_scheduler:
        fifo_runs = by_scheduler["fifo"]
        fifo_gco2_mean = sum(r.gco2_total for r in fifo_runs) / len(fifo_runs)

    summaries = {}
    for scheduler, runs in by_scheduler.items():
        n = len(runs)
        mean_wall_s = sum(r.wall_s for r in runs) / n
        mean_energy_j = sum(r.energy_j for r in runs) / n
        mean_gco2_total = sum(r.gco2_total for r in runs) / n
        deadline_miss_rate = sum(1 for r in runs if not r.deadline_met) / n

        # Carbon reduction vs FIFO (positive = reduction)
        if fifo_gco2_mean > 0:
            carbon_reduction_pct = (fifo_gco2_mean - mean_gco2_total) / fifo_gco2_mean * 100.0
        else:
            carbon_reduction_pct = 0.0

        # Mean carbon_reduction_pct from individual runs (if they have it)
        run_reductions = [r.carbon_reduction_pct for r in runs if r.carbon_reduction_pct is not None]
        if run_reductions:
            mean_carbon_reduction_pct = sum(run_reductions) / len(run_reductions)
        else:
            mean_carbon_reduction_pct = carbon_reduction_pct

        summaries[scheduler] = {
            "mean_wall_s": mean_wall_s,
            "mean_energy_j": mean_energy_j,
            "mean_gco2_total": mean_gco2_total,
            "deadline_miss_rate": deadline_miss_rate,
            "mean_carbon_reduction_pct": mean_carbon_reduction_pct,
            "n": n,
        }

    return summaries


def results_to_csv(results: List[JobResult], path: str) -> None:
    """Write JobResult list to CSV with RESULTS_COLUMNS header.

    Booleans written as "true"/"false".
    """
    import csv

    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(RESULTS_COLUMNS)
        for r in results:
            row = [
                r.job_id,
                r.scheduler,
                f"{r.wall_s:.6f}",
                f"{r.energy_j:.6f}",
                f"{r.gco2_total:.6f}",
                f"{r.deadline_s:.6f}" if r.deadline_s is not None else "",
                "true" if r.deadline_met else "false",
                f"{r.avg_ci:.6f}",
                f"{r.carbon_reduction_pct:.6f}" if r.carbon_reduction_pct is not None else "",
            ]
            writer.writerow(row)