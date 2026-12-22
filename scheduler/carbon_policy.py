"""BD-01 Lane A — carbon-aware two-phase deferral policy.

Implements the frozen ``scheduler.carbon_policy`` contract from
``contracts/interfaces.py`` section 3:

  ``plan_deferrals(dag, durations, trace, now_epoch,
                   capacity_stages_per_slot=1, ci_lookahead_s=3600.0)
      -> SchedulePlan``

Phase 1 (profile): compute slack + critical classification via
``scheduler.critical_path``.

Phase 2 (defer): process stages in deterministic topological order. For
each stage compute its earliest feasible start (precedence: a child never
starts before ALL parents finish). Non-deferrable and critical stages run
now (at their earliest feasible start). Non-critical, deferrable stages may
shift to the lowest-carbon-intensity start window within their slack, while
never being deferred past their own deadline and never consuming a capacity
slot already taken by another deferred stage in the same lookahead slot.

Determinism: identical inputs always produce an identical plan (stage order,
candidate sampling, tie-breaking by lowest CI then earliest epoch, and slot
occupancy are all deterministic).

Invariants enforced:
  * ``plan.total_expected_gco2 == sum(decision.expected_gco2)`` (within 1e-6)
  * carbon math uses ``contracts.interfaces.energy_j_to_gco2``
  * CI lookups use ``trace.ci_at`` (interpolation + clamping)
  * stage energy = ``StageSpec.energy_j`` when present, else
    ``est_duration_s * 200.0`` W.
"""
from __future__ import annotations

import math
from typing import Dict, List, Optional, Tuple

from contracts.interfaces import (
    CarbonIntensityTrace,
    DAGSpec,
    DeferralDecision,
    SchedulePlan,
    energy_j_to_gco2,
)
from scheduler.critical_path import classify_critical, compute_slack
from scheduler.dag import topological_sort

__all__ = ["plan_deferrals"]

# Fallback stage power draw when StageSpec.energy_j is not supplied (W).
_FALLBACK_POWER_W = 200.0


def _stage_energy_j(stage, duration_s: float) -> float:
    """Stage energy in joules: measured/predicted value if present, else
    fallback power * duration."""
    if stage.energy_j is not None:
        return float(stage.energy_j)
    return duration_s * _FALLBACK_POWER_W


def _candidate_starts(es: float, window: float,
                     trace: CarbonIntensityTrace,
                     ci_lookahead_s: float) -> List[float]:
    """Deterministic, sorted candidate start epochs within [es, es+window].

    Candidates: the window edges, every trace sample inside the window, and
    a coarse grid anchored at ``es`` with step ``ci_lookahead_s``. Duplicates
    are collapsed (1e-9 tolerance) and the list is sorted ascending.
    """
    if window <= 0.0:
        return [es]
    cands = {es, es + window}
    step = ci_lookahead_s if ci_lookahead_s > 0 else 0.0
    if step > 0:
        k = 0
        while True:
            t = es + k * step
            if t > es + window + 1e-9:
                break
            cands.add(min(t, es + window))
            k += 1
    for pt in trace.points:
        if es <= pt.epoch_s <= es + window:
            cands.add(pt.epoch_s)
    # Collapse near-duplicates deterministically (keep the smallest epoch).
    out: List[float] = []
    for t in sorted(cands):
        if not out or t - out[-1] > 1e-9:
            out.append(t)
    return out


def plan_deferrals(dag: DAGSpec,
                   durations: Dict[str, float],
                   trace: CarbonIntensityTrace,
                   now_epoch: float,
                   capacity_stages_per_slot: int = 1,
                   ci_lookahead_s: float = 3600.0) -> SchedulePlan:
    """Two-phase carbon-aware deferral planning. See module docstring."""
    # ---- Phase 1: profile -------------------------------------------------
    order = topological_sort(dag)  # ValueError on cycle / bad edges
    slack = compute_slack(dag, durations)
    critical = classify_critical(dag, durations)

    capacity = max(1, int(capacity_stages_per_slot))
    slot_width = float(ci_lookahead_s) if ci_lookahead_s > 0 else 0.0
    slot_used: Dict[int, int] = {}

    # ---- Phase 2: schedule ------------------------------------------------
    decisions: List[DeferralDecision] = []
    es: Dict[str, float] = {}      # chosen start epoch per stage
    ef: Dict[str, float] = {}      # chosen finish epoch per stage
    total_gco2 = 0.0
    total_energy_j = 0.0
    deadline_misses = 0

    for sid in order:
        stage = dag.get_stage(sid)
        dur = float(durations[sid])
        energy_j = _stage_energy_j(stage, dur)

        # Precedence: child never starts before ALL parents finish.
        earliest = now_epoch
        for p in dag.parents(sid):
            earliest = max(earliest, ef[p])

        own_finish = earliest + dur
        miss = stage.deadline_s is not None and own_finish > stage.deadline_s
        if miss:
            deadline_misses += 1

        window = 0.0
        reason = ""
        start = earliest
        deferred = False

        if critical[sid]:
            reason = "critical path: no slack to defer"
        elif not stage.deferrable:
            reason = "non-deferrable: runs as soon as possible"
        else:
            # Deferrable + non-critical: window = min(slack, deadline headroom).
            window = slack[sid]
            if stage.deadline_s is not None:
                headroom = stage.deadline_s - dur - earliest
                window = min(window, max(0.0, headroom))
            if window <= 0.0:
                reason = ("deferrable but no feasible defer window "
                          "(slack/deadline exhausted): runs now")
            else:
                best: Optional[Tuple[float, float]] = None  # (ci, epoch)
                for t in _candidate_starts(earliest, window, trace, slot_width):
                    if slot_width > 0:
                        slot = int(math.floor((t - now_epoch) / slot_width))
                        if slot_used.get(slot, 0) >= capacity:
                            continue  # slot full: capacity-respecting skip
                    ci = trace.ci_at(t)
                    if best is None or (ci, t) < (best[0], best[1]):
                        best = (ci, t)
                if best is None:
                    reason = ("no capacity-feasible low-CI window inside "
                              "slack: runs now")
                else:
                    ci, t = best
                    if t > earliest + 1e-9:
                        deferred = True
                        start = t
                        reason = (f"deferred to lowest-CI window "
                                  f"(CI={ci:.2f} gCO2/kWh at t+{t - now_epoch:.0f}s "
                                  f"within {window:.0f}s slack)")
                    else:
                        reason = (f"earliest feasible start already lowest-CI "
                                  f"(CI={ci:.2f} gCO2/kWh)")
                    if slot_width > 0:
                        slot = int(math.floor((start - now_epoch) / slot_width))
                        slot_used[slot] = slot_used.get(slot, 0) + 1

        ci_start = trace.ci_at(start)
        gco2 = energy_j_to_gco2(energy_j, ci_start)
        es[sid] = start
        ef[sid] = start + dur
        total_gco2 += gco2
        total_energy_j += energy_j

        decisions.append(DeferralDecision(
            stage_id=sid,
            action="defer_until" if deferred else "run_now",
            defer_until_epoch=start if deferred else None,
            expected_ci=ci_start,
            expected_energy_j=energy_j,
            expected_gco2=gco2,
            slack_s=slack[sid],
            critical=critical[sid],
            reason=reason,
        ))

    makespan = max(ef.values()) - now_epoch if ef else 0.0
    return SchedulePlan(
        decisions=decisions,
        total_expected_gco2=total_gco2,
        total_expected_energy_j=total_energy_j,
        makespan_s=max(0.0, makespan),
        deadline_misses=deadline_misses,
    )