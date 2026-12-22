"""Plotting utilities for BD-01 experiment results.

Uses matplotlib Agg backend (no display required).
"""
from __future__ import annotations

import os
from typing import Dict, List

import matplotlib
matplotlib.use("Agg")  # Must be before pyplot import
import matplotlib.pyplot as plt

from contracts.interfaces import JobResult


def make_plots(
    summaries: Dict[str, dict],
    results: List[JobResult],
    out_dir: str,
) -> List[str]:
    """Generate 4 comparison plots and return sorted list of written paths.

    Args:
        summaries: per-scheduler dict from aggregate.summarize()
        results: list of JobResult (unused, kept for signature compatibility)
        out_dir: directory to write PNG files

    Returns:
        Sorted list of absolute paths to the 4 generated PNG files.
    """
    os.makedirs(out_dir, exist_ok=True)

    # Extract scheduler names in consistent order
    schedulers = sorted(summaries.keys())

    # 1. Carbon by scheduler
    fig, ax = plt.subplots(figsize=(8, 5))
    carbon_vals = [summaries[s]["mean_gco2_total"] for s in schedulers]
    bars = ax.bar(schedulers, carbon_vals, color=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"][:len(schedulers)])
    ax.set_ylabel("Total Carbon (gCO2)")
    ax.set_title("Carbon Emissions by Scheduler")
    ax.bar_label(bars, fmt="%.2f")
    plt.tight_layout()
    carbon_path = os.path.join(out_dir, "carbon_by_scheduler.png")
    fig.savefig(carbon_path, dpi=150)
    plt.close(fig)

    # 2. Energy by scheduler
    fig, ax = plt.subplots(figsize=(8, 5))
    energy_vals = [summaries[s]["mean_energy_j"] for s in schedulers]
    bars = ax.bar(schedulers, energy_vals, color=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"][:len(schedulers)])
    ax.set_ylabel("Energy (J)")
    ax.set_title("Energy Consumption by Scheduler")
    ax.bar_label(bars, fmt="%.2f")
    plt.tight_layout()
    energy_path = os.path.join(out_dir, "energy_by_scheduler.png")
    fig.savefig(energy_path, dpi=150)
    plt.close(fig)

    # 3. Makespan by scheduler
    fig, ax = plt.subplots(figsize=(8, 5))
    makespan_vals = [summaries[s]["mean_wall_s"] for s in schedulers]
    bars = ax.bar(schedulers, makespan_vals, color=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"][:len(schedulers)])
    ax.set_ylabel("Makespan (s)")
    ax.set_title("Makespan by Scheduler")
    ax.bar_label(bars, fmt="%.2f")
    plt.tight_layout()
    makespan_path = os.path.join(out_dir, "makespan_by_scheduler.png")
    fig.savefig(makespan_path, dpi=150)
    plt.close(fig)

    # 4. Deadline miss rate by scheduler
    fig, ax = plt.subplots(figsize=(8, 5))
    miss_vals = [summaries[s]["deadline_miss_rate"] * 100 for s in schedulers]
    bars = ax.bar(schedulers, miss_vals, color=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"][:len(schedulers)])
    ax.set_ylabel("Deadline Miss Rate (%)")
    ax.set_title("Deadline Miss Rate by Scheduler")
    ax.bar_label(bars, fmt="%.1f%%")
    plt.tight_layout()
    miss_path = os.path.join(out_dir, "deadline_miss_rate.png")
    fig.savefig(miss_path, dpi=150)
    plt.close(fig)

    return sorted([carbon_path, energy_path, makespan_path, miss_path])