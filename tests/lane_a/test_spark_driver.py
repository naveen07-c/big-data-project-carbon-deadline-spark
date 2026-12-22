"""Tests for integration.spark_driver (BD-01 Lane A, A-03).

Covers build_fair_scheduler_xml (valid Spark fairscheduler XML: pools,
weights, names, deterministic stage->pool mapping, parses with
xml.etree) and build_executor_plan (deterministic, monotone-within-window
executor ramp using trace.ci_at for low-CI window classification).

Fixtures built directly from contracts.interfaces dataclasses — no
data_pipeline.* imports (Lane B's surface).
"""
import xml.etree.ElementTree as ET

import pytest

from contracts.interfaces import (
    CarbonIntensityPoint,
    CarbonIntensityTrace,
    DeferralDecision,
    SchedulePlan,
)
from integration.spark_driver import (
    CRITICAL_POOL,
    FLEX_POOL,
    FULL_CAPACITY_EXECUTORS,
    MIN_EXECUTORS,
    build_executor_plan,
    build_fair_scheduler_xml,
)

T0 = 1_700_000_000.0


def make_plan(critical_ids=("a",), flex_ids=("b", "c"),
              defer_b_until=None, ci=300.0, energy=20000.0):
    decisions = []
    for sid in critical_ids:
        decisions.append(DeferralDecision(
            stage_id=sid, action="run_now", expected_ci=ci,
            expected_energy_j=energy,
            expected_gco2=energy / 3.6e6 * ci, slack_s=0.0,
            critical=True, reason="critical path"))
    for sid in flex_ids:
        deferred = (sid == "b" and defer_b_until is not None)
        decisions.append(DeferralDecision(
            stage_id=sid,
            action="defer_until" if deferred else "run_now",
            defer_until_epoch=defer_b_until if deferred else None,
            expected_ci=ci, expected_energy_j=energy,
            expected_gco2=energy / 3.6e6 * ci, slack_s=500.0,
            critical=False, reason="flex"))
    return SchedulePlan(decisions=decisions)


def flat_trace(ci=300.0, hours=24, step_s=3600.0):
    pts = [CarbonIntensityPoint(T0 + k * step_s, ci)
           for k in range(int(hours * 3600 / step_s) + 1)]
    return CarbonIntensityTrace(points=pts, source="synthetic")


# ---------------------------------------------------------------------------
# build_fair_scheduler_xml — structure & validity
# ---------------------------------------------------------------------------

def test_xml_parses_with_elementtree():
    xml = build_fair_scheduler_xml(make_plan())
    root = ET.fromstring(xml)  # must not raise
    assert root.tag == "allocations"


def test_xml_has_pools_with_names_and_weights():
    xml = build_fair_scheduler_xml(make_plan())
    root = ET.fromstring(xml)
    pools = {p.get("name"): p for p in root.findall("pool")}
    assert CRITICAL_POOL in pools and FLEX_POOL in pools
    crit = pools[CRITICAL_POOL]
    flex = pools[FLEX_POOL]
    assert crit.findtext("weight") == "1000"   # default critical_weight
    assert flex.findtext("weight") == "1"      # default flex_weight
    assert crit.findtext("schedulingMode") == "FAIR"
    assert flex.findtext("schedulingMode") == "FAIR"


def test_xml_custom_weights():
    xml = build_fair_scheduler_xml(make_plan(), critical_weight=7,
                                   flex_weight=3)
    root = ET.fromstring(xml)
    pools = {p.get("name"): p for p in root.findall("pool")}
    assert pools[CRITICAL_POOL].findtext("weight") == "7"
    assert pools[FLEX_POOL].findtext("weight") == "3"


def test_xml_stage_pool_mapping_deterministic_and_complete():
    plan = make_plan(critical_ids=("a", "z"), flex_ids=("m", "b"))
    xml1 = build_fair_scheduler_xml(plan)
    xml2 = build_fair_scheduler_xml(plan)
    assert xml1 == xml2  # deterministic rendering
    root = ET.fromstring(xml1)
    assigned = {s.get("name"): s.get("pool")
                for s in root.find("stageAssignments").findall("stage")}
    assert assigned == {"a": CRITICAL_POOL, "z": CRITICAL_POOL,
                        "b": FLEX_POOL, "m": FLEX_POOL}
    # names present in the XML document
    for name in ("a", "z", "m", "b", CRITICAL_POOL, FLEX_POOL):
        assert name in xml1


def test_xml_empty_plan_still_valid():
    xml = build_fair_scheduler_xml(SchedulePlan(decisions=[]))
    root = ET.fromstring(xml)
    assert root.tag == "allocations"
    assert len(root.findall("pool")) == 2
    assert root.find("stageAssignments") is not None


def test_xml_rejects_bad_weights():
    for bad in (0, -1, 1.5, "1000", None, True):
        with pytest.raises(ValueError):
            build_fair_scheduler_xml(make_plan(), critical_weight=bad)
        with pytest.raises(ValueError):
            build_fair_scheduler_xml(make_plan(), flex_weight=bad)


def test_xml_rejects_non_plan():
    with pytest.raises(ValueError):
        build_fair_scheduler_xml({"decisions": []})
    with pytest.raises(ValueError):
        build_fair_scheduler_xml(None)


# ---------------------------------------------------------------------------
# build_executor_plan — determinism & ramp semantics
# ---------------------------------------------------------------------------

def test_executor_plan_deterministic():
    plan = make_plan(defer_b_until=T0 + 7200.0)
    trace = flat_trace()
    r1 = build_executor_plan(plan, T0, 3600.0, trace)
    r2 = build_executor_plan(plan, T0, 3600.0, trace)
    assert r1 == r2


def test_executor_plan_shape_and_starts():
    plan = make_plan(defer_b_until=T0 + 7200.0)
    ramp = build_executor_plan(plan, T0, 3600.0, flat_trace())
    assert all(isinstance(t, tuple) and len(t) == 2 for t in ramp)
    assert all(isinstance(s, float) and isinstance(n, int)
               for s, n in ramp)
    # starts anchor at now_epoch and step by window_s, ascending
    starts = [s for s, _ in ramp]
    assert starts[0] == T0
    for prev, cur in zip(starts, starts[1:]):
        assert cur == pytest.approx(prev + 3600.0)
    # covers through the latest deferred start + one window
    assert starts[-1] >= T0 + 7200.0


def test_executor_plan_low_ci_window_gets_full_capacity():
    """Flat low-CI trace == threshold -> execution windows at full capacity."""
    trace = flat_trace(ci=300.0)
    plan = make_plan()  # all run_now at T0
    ramp = build_executor_plan(plan, T0, 3600.0, trace)
    # window containing T0 has an execution and CI <= mean -> full
    assert ramp[0] == (T0, FULL_CAPACITY_EXECUTORS)


def test_executor_plan_high_ci_execution_window_gets_minimum():
    """CI above the reference mean -> minimum executors (carbon-throttled)."""
    # Trace: first 3 samples high (600), rest low (100).
    # mean = (3*600 + 22*100)/25 = 160; ci_at(window-0 midpoint) = 600
    # (interpolated between two 600-samples) > 160 -> minimum capacity.
    pts = [CarbonIntensityPoint(T0 + k * 3600.0,
                                600.0 if k <= 2 else 100.0)
           for k in range(25)]
    trace = CarbonIntensityTrace(points=pts, source="synthetic")
    plan = make_plan()
    ramp = build_executor_plan(plan, T0, 3600.0, trace)
    assert ramp[0][1] == MIN_EXECUTORS


def test_executor_plan_deferral_gap_is_minimum():
    """Windows with no execution (deferral gaps) run at minimum capacity."""
    # All stages deferred far into the future: early windows are gaps.
    plan = SchedulePlan(decisions=[
        DeferralDecision(stage_id="a", action="defer_until",
                         defer_until_epoch=T0 + 4 * 3600.0,
                         expected_ci=300.0, expected_energy_j=20000.0,
                         expected_gco2=300.0 * 20000.0 / 3.6e6,
                         slack_s=99999.0, critical=False, reason="deferred"),
    ])
    trace = flat_trace(ci=300.0)
    ramp = build_executor_plan(plan, T0, 3600.0, trace)
    # windows before the deferred start have no execution -> minimum
    assert ramp[0] == (T0, MIN_EXECUTORS)
    assert ramp[1] == (T0 + 3600.0, MIN_EXECUTORS)
    # the window containing the start has execution at CI == mean -> full
    assert ramp[4] == (T0 + 4 * 3600.0, FULL_CAPACITY_EXECUTORS)


def test_executor_plan_monotone_within_equal_ci_regions():
    """Classification is consistent within an equal-CI region.

    Constant-CI trace (CI == mean): every window containing an execution
    start must classify identically (here FULL, since CI == threshold),
    while gap windows (no execution) stay at MIN per the contract's
    'minimum during deferral gaps'.  No oscillation *among execution
    windows*: they never disagree inside one identical-CI region.
    """
    trace = flat_trace(ci=300.0)
    # starts: a, c at T0 (window 0); b deferred to T0+2h (window 2).
    # Window 1 is a pure deferral gap.
    plan = make_plan(defer_b_until=T0 + 2 * 3600.0)
    ramp = build_executor_plan(plan, T0, 3600.0, trace)
    counts = [n for _, n in ramp]
    assert set(counts) <= {MIN_EXECUTORS, FULL_CAPACITY_EXECUTORS}
    # one entry per window, starts strictly increasing (monotone ramp)
    starts = [s for s, _ in ramp]
    assert starts == sorted(starts) and len(set(starts)) == len(starts)
    # execution windows (0: a,c @T0; 2: b @T0+2h) agree with each other
    exec_counts = {counts[0], counts[2]}
    assert len(exec_counts) == 1
    # ... and with CI == mean they are FULL; the gap window is MIN
    assert counts[0] == FULL_CAPACITY_EXECUTORS
    assert counts[1] == MIN_EXECUTORS
    assert counts[2] == FULL_CAPACITY_EXECUTORS


def test_executor_plan_without_trace_uses_expected_ci():
    plan = make_plan()  # expected_ci=300 for all -> mean 300
    ramp = build_executor_plan(plan, T0, 3600.0)  # no trace argument
    assert ramp[0] == (T0, FULL_CAPACITY_EXECUTORS)


def test_executor_plan_empty_plan_single_minimum_window():
    ramp = build_executor_plan(SchedulePlan(decisions=[]), T0, 3600.0)
    assert ramp == [(T0, MIN_EXECUTORS)]


def test_executor_plan_window_s_respected():
    plan = make_plan(defer_b_until=T0 + 3 * 1800.0)
    ramp = build_executor_plan(plan, T0, 1800.0)
    starts = [s for s, _ in ramp]
    for prev, cur in zip(starts, starts[1:]):
        assert cur == pytest.approx(prev + 1800.0)
    assert starts[-1] >= T0 + 3 * 1800.0


def test_executor_plan_rejects_bad_inputs():
    plan = make_plan()
    with pytest.raises(ValueError):
        build_executor_plan(plan, T0, 0.0)
    with pytest.raises(ValueError):
        build_executor_plan(plan, T0, -100.0)
    with pytest.raises(ValueError):
        build_executor_plan(plan, float("nan"))
    with pytest.raises(ValueError):
        build_executor_plan(plan, "now")
    with pytest.raises(ValueError):
        build_executor_plan(None, T0)
    with pytest.raises(ValueError):
        build_executor_plan(plan, T0, 3600.0,
                            CarbonIntensityTrace(points=[]))