"""BD-01 Lane A — Spark fair-scheduler XML + executor ramp rendering.

Implements the frozen ``integration.spark_driver`` contract from
``contracts/interfaces.py`` section 3::

    build_fair_scheduler_xml(plan: SchedulePlan, critical_weight: int = 1000,
                             flex_weight: int = 1) -> str
    build_executor_plan(plan: SchedulePlan, now_epoch: float,
                        window_s: float = 3600.0,
                        trace: CarbonIntensityTrace | None = None
                        ) -> List[Tuple[float, int]]

The frozen positional signatures are unchanged.  ``trace`` is an *additive
optional* parameter (task A-03) so window classification can use
``trace.ci_at`` when the caller has the trace at hand; without it, windows
are classified from the plan's own ``expected_ci`` values.

``build_fair_scheduler_xml`` renders a standard Spark 3.5
``fairscheduler.xml`` (``<allocations>`` root, ``<pool>`` elements with
``schedulingMode``/``weight``/``minShare``).  Stage -> pool mapping rule
(deterministic): critical stages (``DeferralDecision.critical``) go to the
``critical`` pool weighted ``critical_weight``; carbon-flex (non-critical)
stages go to the ``flex`` pool weighted ``flex_weight``.  A trailing
``<stageAssignments>`` element records the mapping explicitly (Spark's
``FairSchedulableBuilder`` only reads ``pool`` elements, so it is ignored at
runtime); assignments are sorted by stage id within each pool group.

``build_executor_plan`` returns a deterministic ``(start_epoch,
executor_count)`` ramp over ``window_s``-long windows anchored at
``now_epoch``.  A window gets FULL_CAPACITY_EXECUTORS when it contains at
least one stage execution start *and* its carbon intensity is at or below
the reference mean CI (low-CI execution window); otherwise MIN_EXECUTORS
(high-CI windows, deferral gaps, idle windows).  Reference mean CI: mean of
the trace samples when ``trace`` is given, else mean of the plan's
``expected_ci`` values.  An empty plan yields a single minimum window.

No network, no pyspark, no third-party deps.
"""
from __future__ import annotations

import math
from statistics import mean
from typing import List, Optional, Tuple

from contracts.interfaces import CarbonIntensityTrace, SchedulePlan

__all__ = [
    "build_executor_plan",
    "build_fair_scheduler_xml",
    "CRITICAL_POOL",
    "FLEX_POOL",
    "FULL_CAPACITY_EXECUTORS",
    "MIN_EXECUTORS",
]

CRITICAL_POOL = "critical"
FLEX_POOL = "flex"

# Cluster capacity model (contract does not fix a number; documented and
# deterministic): full capacity when running in a low-CI window, minimum
# (kept-alive / deferral-gap) capacity otherwise.
FULL_CAPACITY_EXECUTORS = 8
MIN_EXECUTORS = 1


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _decisions(plan: object) -> list:
    if not isinstance(plan, SchedulePlan):
        raise ValueError("plan must be a contracts.interfaces.SchedulePlan")
    if not isinstance(plan.decisions, list):
        raise ValueError("plan.decisions must be a list")
    return plan.decisions


def _validate_weight(name: str, value: object) -> int:
    # Spark requires integer pool weights; reject bools, floats, strings.
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {value!r}")
    return int(value)


def _as_epoch(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a real number, got {value!r}")
    v = float(value)
    if not math.isfinite(v):
        raise ValueError(f"{name} must be finite, got {value!r}")
    return v


def _stage_start(decision, now_epoch: float) -> float:
    """Planned execution start of one decision (never before ``now``)."""
    if (decision.action == "defer_until"
            and decision.defer_until_epoch is not None):
        return max(_as_epoch(decision.defer_until_epoch, "defer_until_epoch"),
                   now_epoch)
    return now_epoch


# ---------------------------------------------------------------------------
# public API
# ---------------------------------------------------------------------------

def build_fair_scheduler_xml(plan: SchedulePlan,
                             critical_weight: int = 1000,
                             flex_weight: int = 1) -> str:
    """Render a Spark 3.5 ``fairscheduler.xml`` for *plan* (see docstring).

    Raises ``ValueError`` if *plan* is not a SchedulePlan or either weight
    is not a positive integer.
    """
    decisions = _decisions(plan)
    cw = _validate_weight("critical_weight", critical_weight)
    fw = _validate_weight("flex_weight", flex_weight)

    critical = sorted(d.stage_id for d in decisions if d.critical)
    flex = sorted(d.stage_id for d in decisions if not d.critical)

    # Build with ElementTree so the output is guaranteed well-formed.
    from xml.etree.ElementTree import Element, SubElement, tostring
    root = Element("allocations")
    for pool_name, weight, min_share in (
            (CRITICAL_POOL, cw, 1), (FLEX_POOL, fw, 0)):
        pool = SubElement(root, "pool", {"name": pool_name})
        SubElement(pool, "schedulingMode").text = "FAIR"
        SubElement(pool, "weight").text = str(weight)
        SubElement(pool, "minShare").text = str(min_share)
    assignments = SubElement(root, "stageAssignments")
    for sid in critical:
        SubElement(assignments, "stage",
                   {"name": sid, "pool": CRITICAL_POOL})
    for sid in flex:
        SubElement(assignments, "stage", {"name": sid, "pool": FLEX_POOL})

    body = tostring(root, encoding="unicode")
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + body + "\n"


def build_executor_plan(plan: SchedulePlan,
                        now_epoch: float,
                        window_s: float = 3600.0,
                        trace: Optional[CarbonIntensityTrace] = None
                        ) -> List[Tuple[float, int]]:
    """Deterministic executor-count ramp for *plan* (see module docstring).

    Returns a list of ``(start_epoch, executor_count)`` tuples, one per
    ``window_s`` window, starting at ``now_epoch`` and covering at least
    through the latest deferred stage start plus one window.

    Raises ``ValueError`` on invalid plan / ``now_epoch`` / ``window_s`` /
    empty-trace-with-trace-argument.
    """
    decisions = _decisions(plan)
    now = _as_epoch(now_epoch, "now_epoch")
    window = _as_epoch(window_s, "window_s")
    if window <= 0.0:
        raise ValueError(f"window_s must be positive, got {window_s!r}")

    if trace is not None:
        if not isinstance(trace, CarbonIntensityTrace):
            raise ValueError(
                "trace must be a contracts.interfaces.CarbonIntensityTrace")
        if not trace.points:
            raise ValueError("empty carbon intensity trace")

    if not decisions:
        return [(now, MIN_EXECUTORS)]

    # Planned execution starts per decision.
    starts: List[Tuple[float, float]] = [
        (_stage_start(d, now), float(d.expected_ci)) for d in decisions
    ]

    # Reference mean CI: trace samples when given, else plan expectations.
    if trace is not None:
        threshold = mean(float(p.ci_gco2_per_kwh) for p in trace.points)
    else:
        threshold = mean(ci for _, ci in starts)

    # Horizon: at least one window; cover the latest start plus one window.
    last_start = max(s for s, _ in starts)
    horizon_end = max(now + window, last_start + window)
    n_windows = max(1, math.ceil((horizon_end - now) / window))

    ramp: List[Tuple[float, int]] = []
    for k in range(n_windows):
        t0 = now + k * window
        t1 = t0 + window
        mid = t0 + window / 2.0
        window_starts = [(s, ci) for s, ci in starts if t0 <= s < t1]
        if trace is not None:
            ci_window = trace.ci_at(mid)
        elif window_starts:
            ci_window = mean(ci for _, ci in window_starts)
        else:
            ci_window = None  # idle / deferral gap -> minimum capacity
        has_execution = bool(window_starts)
        low_ci = ci_window is not None and ci_window <= threshold
        count = (FULL_CAPACITY_EXECUTORS
                 if (has_execution and low_ci) else MIN_EXECUTORS)
        ramp.append((t0, count))
    return ramp