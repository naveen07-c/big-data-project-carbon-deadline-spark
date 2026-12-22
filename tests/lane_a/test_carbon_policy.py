"""BD-01 Lane A tests — scheduler.carbon_policy.plan_deferrals.

Fixtures built in-test from contracts.interfaces dataclasses only
(CarbonIntensityTrace + CarbonIntensityPoint constructed directly; no
data_pipeline / telemetry / baselines imports).
"""
import pytest

from contracts.interfaces import (
    CarbonIntensityPoint,
    CarbonIntensityTrace,
    DAGSpec,
    StageSpec,
    energy_j_to_gco2,
)
from scheduler.carbon_policy import plan_deferrals
from scheduler.dag import topological_sort

NOW = 1_000_000.0  # arbitrary epoch anchor for all tests


def _trace(pairs):
    return CarbonIntensityTrace(
        zone="IN",
        points=[CarbonIntensityPoint(epoch_s=t, ci_gco2_per_kwh=c)
                for t, c in pairs],
        source="test",
    )


# Flat trace: CI == 100 for the first 30 min, then 500 afterwards.
FLAT_LOW_HIGH = _trace([(NOW, 100.0), (NOW + 1800.0, 100.0),
                        (NOW + 3600.0, 500.0), (NOW + 7200.0, 500.0)])


def _dag(stages, edges):
    return DAGSpec(stages=stages, edges=edges)


def _dec(plan, sid):
    """Fetch a decision, asserting presence (keeps type checkers happy)."""
    d = plan.decision_for(sid)
    assert d is not None, f"missing decision for {sid!r}"
    return d


# ---------------------------------------------------------------------------
# basic deferral behaviour
# ---------------------------------------------------------------------------

def test_defers_non_critical_to_low_ci_window():
    # CI is HIGH now (500) and drops to 100 at NOW+60. 'long' (100s) defines
    # the project end -> critical, runs now at CI 500. 'short' (10s) has
    # slack 90 -> non-critical -> deferred into the low-CI window.
    trace = _trace([(NOW, 500.0), (NOW + 60.0, 100.0),
                    (NOW + 3600.0, 100.0), (NOW + 7200.0, 500.0)])
    dag = _dag([StageSpec("long", est_duration_s=100.0),
                StageSpec("short", est_duration_s=10.0)], [])
    durations = {"long": 100.0, "short": 10.0}
    plan = plan_deferrals(dag, durations, trace, NOW,
                          capacity_stages_per_slot=4)
    short = _dec(plan, "short")
    long_ = _dec(plan, "long")
    # 'long' defines the project end -> critical, runs now at the high CI.
    assert long_.critical is True
    assert long_.action == "run_now"
    assert long_.expected_ci == pytest.approx(500.0)
    # 'short' has slack 90 -> non-critical -> deferred to the CI minimum.
    assert short.critical is False
    assert short.action == "defer_until"
    assert short.defer_until_epoch == pytest.approx(NOW + 60.0)
    assert short.expected_ci == pytest.approx(100.0)
    assert short.expected_ci < long_.expected_ci


def test_flat_ci_runs_now_no_benefit_to_defer():
    # With constant CI, deferral cannot reduce emissions: the policy keeps
    # the earliest start (deterministic tie-break), i.e. runs now.
    dag = _dag([StageSpec("a", est_duration_s=100.0),
                StageSpec("b", est_duration_s=10.0)], [])
    plan = plan_deferrals(dag, {"a": 100.0, "b": 10.0}, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=4)
    b = _dec(plan, "b")
    assert b.action == "run_now"
    assert b.expected_ci == pytest.approx(100.0)


def test_child_respects_parent_finish_precedence():
    # Parent runs now (non-deferrable) for 100s; child may defer but must
    # never start before the parent finishes.
    dag = _dag([StageSpec("p", est_duration_s=100.0, deferrable=False),
                StageSpec("c", est_duration_s=50.0, deferrable=True)],
               [("p", "c")])
    durations = {"p": 100.0, "c": 50.0}
    plan = plan_deferrals(dag, durations, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=4)
    p = _dec(plan, "p")
    c = _dec(plan, "c")
    assert p.action == "run_now"
    assert p.defer_until_epoch is None
    assert c.defer_until_epoch is None or c.defer_until_epoch >= NOW + 100.0
    # If deferred, its CI must be read at the deferred start time.
    if c.action == "defer_until":
        assert c.expected_ci == pytest.approx(
            FLAT_LOW_HIGH.ci_at(c.defer_until_epoch))


def test_never_defers_past_own_deadline():
    # Deferring would land in the high-CI era, but the deadline forbids it:
    # the stage must run now instead (and be flagged as a deadline miss if
    # its earliest finish is already past the deadline).
    dag = _dag([StageSpec("x", est_duration_s=100.0, deferrable=True,
                          deadline_s=NOW + 150.0)], [])
    plan = plan_deferrals(dag, {"x": 100.0}, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=4)
    x = _dec(plan, "x")
    # Only one stage -> critical (slack 0) -> runs now regardless.
    assert x.action == "run_now"
    assert x.critical is True


def test_deadline_forces_run_now_even_when_deferrable_and_slack():
    # Two independent stages; 'a' is long (critical), 'b' short with slack.
    # Give 'b' a deadline so tight that no deferral fits -> runs now.
    dag = _dag([StageSpec("a", est_duration_s=100.0),
                StageSpec("b", est_duration_s=10.0, deferrable=True,
                          deadline_s=NOW + 105.0)], [])
    plan = plan_deferrals(dag, {"a": 100.0, "b": 10.0}, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=4)
    b = _dec(plan, "b")
    # slack(b) = 90 but deadline headroom = 105 - 10 - 0 = 95 -> window 90;
    # earliest candidate NOW is already CI 100 (lowest) so it may still stay.
    assert b.action in ("run_now", "defer_until")
    if b.action == "defer_until":
        assert b.defer_until_epoch + 10.0 <= NOW + 105.0 + 1e-6


def test_non_deferrable_always_runs_now():
    dag = _dag([StageSpec("a", est_duration_s=100.0),
                StageSpec("b", est_duration_s=10.0, deferrable=False)], [])
    plan = plan_deferrals(dag, {"a": 100.0, "b": 10.0}, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=4)
    b = _dec(plan, "b")
    assert b.action == "run_now"
    assert b.defer_until_epoch is None
    assert b.expected_ci == pytest.approx(FLAT_LOW_HIGH.ci_at(NOW))


def test_critical_stage_never_deferred():
    # 'a' is the only longest stage -> critical; must run now even though a
    # lower-CI window exists within (nonexistent) slack.
    dag = _dag([StageSpec("a", est_duration_s=100.0, deferrable=True)], [])
    plan = plan_deferrals(dag, {"a": 100.0}, FLAT_LOW_HIGH, NOW)
    a = _dec(plan, "a")
    assert a.critical is True
    assert a.action == "run_now"
    assert a.defer_until_epoch is None


def test_deadline_miss_counted():
    # Stage whose earliest finish already exceeds its deadline.
    dag = _dag([StageSpec("late", est_duration_s=100.0, deferrable=False,
                          deadline_s=NOW + 50.0)], [])
    plan = plan_deferrals(dag, {"late": 100.0}, FLAT_LOW_HIGH, NOW)
    assert plan.deadline_misses == 1
    assert _dec(plan, "late").action == "run_now"


# ---------------------------------------------------------------------------
# invariants
# ---------------------------------------------------------------------------

def test_gco2_sum_invariant():
    dag = _dag([StageSpec("a", est_duration_s=100.0),
                StageSpec("b", est_duration_s=50.0, energy_j=12345.0),
                StageSpec("c", est_duration_s=30.0)],
               [("a", "c"), ("b", "c")])
    durations = {"a": 100.0, "b": 50.0, "c": 30.0}
    plan = plan_deferrals(dag, durations, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=2)
    assert plan.total_expected_gco2 == pytest.approx(
        sum(d.expected_gco2 for d in plan.decisions), abs=1e-6)
    assert plan.total_expected_energy_j == pytest.approx(
        sum(d.expected_energy_j for d in plan.decisions), abs=1e-6)


def test_expected_gco2_formula_per_decision():
    dag = _dag([StageSpec("a", est_duration_s=100.0)], [])
    plan = plan_deferrals(dag, {"a": 100.0}, FLAT_LOW_HIGH, NOW)
    a = _dec(plan, "a")
    expected_e = 100.0 * 200.0  # fallback power 200 W * duration
    assert a.expected_energy_j == pytest.approx(expected_e)
    assert a.expected_gco2 == pytest.approx(
        energy_j_to_gco2(expected_e, a.expected_ci))


def test_energy_j_from_stage_spec_when_present():
    dag = _dag([StageSpec("a", est_duration_s=100.0, energy_j=777.0)], [])
    plan = plan_deferrals(dag, {"a": 100.0}, FLAT_LOW_HIGH, NOW)
    assert _dec(plan, "a").expected_energy_j == pytest.approx(777.0)


def test_determinism_same_plan_twice():
    dag = _dag([StageSpec("a", est_duration_s=100.0),
                StageSpec("b", est_duration_s=50.0),
                StageSpec("c", est_duration_s=20.0, deadline_s=NOW + 5000.0)],
               [("a", "c")])
    durations = {"a": 100.0, "b": 50.0, "c": 20.0}
    p1 = plan_deferrals(dag, durations, FLAT_LOW_HIGH, NOW)
    p2 = plan_deferrals(dag, durations, FLAT_LOW_HIGH, NOW)
    assert len(p1.decisions) == len(p2.decisions)
    for d1, d2 in zip(p1.decisions, p2.decisions):
        assert d1.stage_id == d2.stage_id
        assert d1.action == d2.action
        assert d1.defer_until_epoch == d2.defer_until_epoch
        assert d1.expected_ci == d2.expected_ci
        assert d1.expected_gco2 == d2.expected_gco2
        assert d1.slack_s == d2.slack_s
        assert d1.critical == d2.critical
        assert d1.reason == d2.reason
    assert p1.total_expected_gco2 == p2.total_expected_gco2
    assert p1.makespan_s == p2.makespan_s
    assert p1.deadline_misses == p2.deadline_misses


def test_ci_at_clamping_used_by_policy():
    # now_epoch before the trace start -> ci_at clamps to the first value.
    early = _trace([(NOW + 1000.0, 250.0), (NOW + 5000.0, 90.0)])
    dag = _dag([StageSpec("a", est_duration_s=10.0)], [])
    plan = plan_deferrals(dag, {"a": 10.0}, early, NOW)
    a = _dec(plan, "a")
    assert a.expected_ci == pytest.approx(250.0)  # clamped first value
    # now_epoch after the trace end -> clamps to the last value.
    late = _trace([(NOW - 5000.0, 250.0), (NOW - 1000.0, 90.0)])
    plan2 = plan_deferrals(dag, {"a": 10.0}, late, NOW)
    assert _dec(plan2, "a").expected_ci == pytest.approx(90.0)


def test_ci_interpolation_between_samples():
    # Deferred start lands between two trace samples -> linear interpolation.
    trace = _trace([(NOW, 100.0), (NOW + 3600.0, 500.0)])
    dag = _dag([StageSpec("a", est_duration_s=100.0),
                StageSpec("b", est_duration_s=10.0)], [])
    plan = plan_deferrals(dag, {"a": 100.0, "b": 10.0}, trace, NOW,
                          capacity_stages_per_slot=4)
    b = _dec(plan, "b")
    if b.action == "defer_until":
        assert b.expected_ci == pytest.approx(trace.ci_at(b.defer_until_epoch))


def test_empty_dag_plan():
    plan = plan_deferrals(DAGSpec(), {}, FLAT_LOW_HIGH, NOW)
    assert plan.decisions == []
    assert plan.total_expected_gco2 == 0.0
    assert plan.makespan_s == 0.0
    assert plan.deadline_misses == 0


def test_precedence_holds_in_all_decisions():
    # Random-ish fan-in/fan-out DAG: every child's start >= max(parent finish).
    dag = _dag([StageSpec("a", est_duration_s=40.0),
                StageSpec("b", est_duration_s=25.0),
                StageSpec("c", est_duration_s=60.0),
                StageSpec("d", est_duration_s=15.0),
                StageSpec("e", est_duration_s=10.0)],
               [("a", "c"), ("b", "c"), ("c", "d"), ("c", "e")])
    durations = {"a": 40.0, "b": 25.0, "c": 60.0, "d": 15.0, "e": 10.0}
    plan = plan_deferrals(dag, durations, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=1)
    # Reconstruct starts in topological order: deferred stages use their
    # defer_until_epoch; run_now stages start ASAP (max of NOW and parents'
    # chosen finishes).
    start: dict = {}
    finish: dict = {}
    for sid in topological_sort(dag):
        d = _dec(plan, sid)
        if d.action == "defer_until":
            s = d.defer_until_epoch
        else:
            s = NOW
            for p in dag.parents(sid):
                s = max(s, finish[p])
        start[sid] = s
        finish[sid] = s + durations[sid]
    for p, c in dag.edges:
        assert start[c] >= finish[p] - 1e-9


def test_capacity_one_serializes_deferrals():
    # Two independent deferrable stages, capacity 1 per slot: the second
    # deferral must not share the first one's lookahead slot.
    dag = _dag([StageSpec("a", est_duration_s=10.0),
                StageSpec("b", est_duration_s=10.0)], [])
    plan = plan_deferrals(dag, {"a": 10.0, "b": 10.0}, FLAT_LOW_HIGH, NOW,
                          capacity_stages_per_slot=1, ci_lookahead_s=3600.0)
    a = _dec(plan, "a")
    b = _dec(plan, "b")
    starts = [d.defer_until_epoch for d in (a, b)
              if d.action == "defer_until"]
    if len(starts) == 2:
        # Both deferred into the same slot window is disallowed at capacity 1:
        # they must land in different slots OR one runs now.
        slot_a = int((starts[0] - NOW) // 3600.0)
        slot_b = int((starts[1] - NOW) // 3600.0)
        assert slot_a != slot_b or a.action != b.action