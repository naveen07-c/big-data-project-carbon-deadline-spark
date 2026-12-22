"""Tests for integration.pipeline.run_bd01_pipeline (BD-01 Lane A, A-03).

Fixtures are built DIRECTLY from contracts.interfaces dataclasses
(CarbonIntensityTrace(points=[CarbonIntensityPoint(epoch, ci), ...])) —
no data_pipeline.* imports (that is Lane B's surface).

Covers: end-to-end diamond-DAG pipeline, deadline/precedence invariants,
missing-duration profiler-prior fill, determinism, and ValueError cases.
"""
import math

import pytest

from contracts.interfaces import (
    CarbonIntensityPoint,
    CarbonIntensityTrace,
    DAGSpec,
    DeferralDecision,
    JobResult,
    SchedulePlan,
    StageSpec,
    energy_j_to_gco2,
)
from integration.pipeline import run_bd01_pipeline, summarize_results

# Fixed synthetic trace base (deterministic; arbitrary epoch).
T0 = 1_700_000_000.0  # UTC epoch seconds


def make_trace(hours=24, step_s=3600.0, base=400.0, amplitude=150.0):
    """Synthetic sinusoid-ish trace built straight from the contract."""
    pts = []
    t = T0
    n = int(hours * 3600 / step_s)
    for k in range(n + 1):
        epoch = T0 + k * step_s
        ci = base + amplitude * math.sin(2 * math.pi * (epoch / 86400.0)
                                         - math.pi / 2)
        pts.append(CarbonIntensityPoint(epoch_s=epoch,
                                        ci_gco2_per_kwh=ci))
    return CarbonIntensityTrace(zone="IN", points=pts, source="synthetic")


def diamond_dag(deadlines=None, deferrable=None, energies=None):
    """Small diamond DAG: a -> {b, c} -> d, built from StageSpec directly."""
    ids = ["a", "b", "c", "d"]
    stages = []
    for i, sid in enumerate(ids):
        stages.append(StageSpec(
            stage_id=sid,
            num_tasks=2,
            est_duration_s=100.0 + 50.0 * i,
            deadline_s=(deadlines or {}).get(sid),
            deferrable=True if deferrable is None else deferrable.get(sid, True),
            energy_j=(energies or {}).get(sid),
        ))
    edges = [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")]
    return DAGSpec(stages=stages, edges=edges)


DURATIONS = {"a": 100.0, "b": 150.0, "c": 200.0, "d": 250.0}


# ---------------------------------------------------------------------------
# happy path / contract invariants
# ---------------------------------------------------------------------------

def test_pipeline_returns_schedule_plan_with_all_stages():
    plan = run_bd01_pipeline(diamond_dag(), dict(DURATIONS), make_trace(),
                             T0)
    assert isinstance(plan, SchedulePlan)
    assert {d.stage_id for d in plan.decisions} == {"a", "b", "c", "d"}
    assert len(plan.decisions) == 4
    # every decision carries the contract fields
    for d in plan.decisions:
        assert d.action in ("run_now", "defer_until")
        assert d.expected_ci >= 0.0
        assert d.expected_energy_j > 0.0
        assert d.slack_s >= 0.0
        assert d.reason  # non-empty justification


def test_totals_equal_sum_of_decisions():
    plan = run_bd01_pipeline(diamond_dag(), dict(DURATIONS), make_trace(),
                             T0)
    assert plan.total_expected_gco2 == pytest.approx(
        sum(d.expected_gco2 for d in plan.decisions), abs=1e-6)
    assert plan.total_expected_energy_j == pytest.approx(
        sum(d.expected_energy_j for d in plan.decisions), abs=1e-6)
    assert plan.total_expected_gco2 > 0.0
    assert plan.makespan_s > 0.0
    assert plan.deadline_misses >= 0


def test_expected_gco2_matches_contract_formula():
    """expected_gco2 == energy_j / 3.6e6 * expected_ci (contract §1)."""
    plan = run_bd01_pipeline(diamond_dag(), dict(DURATIONS), make_trace(),
                             T0)
    for d in plan.decisions:
        assert d.expected_gco2 == pytest.approx(
            energy_j_to_gco2(d.expected_energy_j, d.expected_ci), abs=1e-9)


def test_deadline_and_precedence_invariants():
    """No deferral past a stage deadline; children start after parents.

    Sound precedence checks given the plan surface (run_now start epochs
    are not recorded, only deferral epochs):
      * deferred child of a run_now parent: defer_until >= T0 + dur(parent)
        (the parent starts at >= T0, so it finishes at >= T0 + dur).
      * deferred child of a deferred parent: defer_until(child) >=
        defer_until(parent) + dur(parent).
    """
    deadlines = {"a": T0 + 500.0, "b": T0 + 900.0,
                 "c": T0 + 900.0, "d": T0 + 5000.0}
    dag = diamond_dag(deadlines=deadlines)
    plan = run_bd01_pipeline(dag, dict(DURATIONS), make_trace(), T0)
    for d in plan.decisions:
        if d.action == "defer_until":
            assert d.defer_until_epoch is not None
            assert d.defer_until_epoch >= T0
            stage = dag.get_stage(d.stage_id)
            if stage.deadline_s is not None:
                # never deferred past its own deadline
                assert d.defer_until_epoch <= stage.deadline_s
    by_id = {d.stage_id: d for d in plan.decisions}
    checked = 0
    for parent, child in dag.edges:
        cd = by_id[child]
        if cd.action != "defer_until":
            continue  # run_now start epochs are not recorded in the plan
        pd = by_id[parent]
        p_dur = DURATIONS[parent]
        if pd.action == "defer_until":
            assert cd.defer_until_epoch >= pd.defer_until_epoch + p_dur - 1e-9
        else:
            assert cd.defer_until_epoch >= T0 + p_dur - 1e-9
        checked += 1
    # the sinusoidal trace + these deadlines must exercise at least one
    # deferral, otherwise the precedence checks above were vacuous
    assert checked >= 1


def test_critical_stage_runs_now_never_deferred():
    """A stage on the critical path (slack 0) must not be deferred."""
    dag = diamond_dag()
    plan = run_bd01_pipeline(dag, dict(DURATIONS), make_trace(), T0)
    # a -> c -> d is the longest chain (100+200+250=550 vs 100+150+250=500)
    # so 'a', 'c', 'd' have zero slack and must run now.
    for sid in ("a", "c", "d"):
        d = plan.decision_for(sid)
        assert d.critical is True
        assert d.action == "run_now"
        assert d.defer_until_epoch is None


def test_non_deferrable_stage_runs_now():
    dag = diamond_dag(deferrable={"b": False, "c": False})
    plan = run_bd01_pipeline(dag, dict(DURATIONS), make_trace(), T0)
    for sid in ("b", "c"):
        d = plan.decision_for(sid)
        assert d.action == "run_now"


def test_deferral_to_lower_ci_window_within_slack():
    """A stage with large slack is deferred into a lower-CI window.

    Construction: make 'c' very slow so the critical path is a->c->d and
    'b' (off the critical path) gains ~3850 s of slack — enough for the
    policy to consider starts up to T0+3950, which covers the low-CI
    region of the sinusoidal trace.  The trace CI is strictly decreasing
    over [T0, T0+4000] (phase check: the sinusoid minimum sits at
    ~T0+6400), so the best candidate inside the slack window is strictly
    lower-CI than the earliest start — deferral must happen.
    """
    durations = {"a": 100.0, "b": 150.0, "c": 4000.0, "d": 250.0}
    dag = diamond_dag(deadlines={"b": T0 + 8000.0})
    trace = make_trace()
    plan = run_bd01_pipeline(dag, durations, trace, T0)
    b = plan.decision_for("b")
    assert b.action == "defer_until"
    assert b.defer_until_epoch is not None
    earliest = T0 + durations["a"]            # b starts after 'a'
    slack_bound = earliest + 3850.0 + 1e-6    # a->c->d(4350) - a->b->d(500)
    assert earliest < b.defer_until_epoch <= slack_bound
    # deferred into a strictly lower-CI window than running at earliest
    assert trace.ci_at(b.defer_until_epoch) < trace.ci_at(earliest)
    assert b.expected_ci == pytest.approx(
        trace.ci_at(b.defer_until_epoch), abs=1e-9)
    # critical stages still run now
    for sid in ("a", "c", "d"):
        assert plan.decision_for(sid).action == "run_now"


def test_missing_durations_filled_from_profiler_priors():
    """Stages absent from `durations` get StageSpec.est_duration_s prior."""
    dag = diamond_dag()
    full = run_bd01_pipeline(dag, dict(DURATIONS), make_trace(), T0)
    partial = {"a": 100.0, "b": 150.0, "c": 200.0}  # 'd' missing
    plan = run_bd01_pipeline(dag, partial, make_trace(), T0)
    # prior for 'd' is est_duration_s = 250.0 -> identical plan
    assert plan.total_expected_energy_j == pytest.approx(
        full.total_expected_energy_j, abs=1e-9)
    assert [d.action for d in plan.decisions] == \
           [d.action for d in full.decisions]


def test_caller_durations_win_over_priors():
    dag = diamond_dag()
    durations = dict(DURATIONS)
    durations["d"] = 10.0  # much shorter than prior 250.0
    plan = run_bd01_pipeline(dag, durations, make_trace(), T0)
    d = plan.decision_for("d")
    # energy fallback model: duration * 200 W = 2000 J (no energy_j given)
    assert d.expected_energy_j == pytest.approx(2000.0, abs=1e-6)


def test_input_durations_not_mutated():
    dag = diamond_dag()
    partial = {"a": 100.0}
    run_bd01_pipeline(dag, partial, make_trace(), T0)
    assert partial == {"a": 100.0}


def test_determinism_same_inputs_same_plan():
    dag = diamond_dag(deadlines={s: T0 + 20000.0 for s in "abcd"})
    trace = make_trace()
    p1 = run_bd01_pipeline(dag, dict(DURATIONS), trace, T0)
    p2 = run_bd01_pipeline(dag, dict(DURATIONS), trace, T0)
    assert p1.total_expected_gco2 == p2.total_expected_gco2
    assert p1.makespan_s == p2.makespan_s
    assert p1.deadline_misses == p2.deadline_misses
    assert [(d.stage_id, d.action, d.defer_until_epoch, d.reason)
            for d in p1.decisions] == \
           [(d.stage_id, d.action, d.defer_until_epoch, d.reason)
            for d in p2.decisions]


def test_energy_j_prior_used_when_given():
    dag = diamond_dag(energies={"a": 12345.0})
    plan = run_bd01_pipeline(dag, dict(DURATIONS), make_trace(), T0)
    a = plan.decision_for("a")
    assert a.expected_energy_j == pytest.approx(12345.0)


# ---------------------------------------------------------------------------
# deadline misses
# ---------------------------------------------------------------------------

def test_deadline_misses_counted():
    # 'd' must finish after T0+500 but needs >= 550 s of work -> miss.
    deadlines = {"d": T0 + 500.0}
    dag = diamond_dag(deadlines=deadlines)
    plan = run_bd01_pipeline(dag, dict(DURATIONS), make_trace(), T0)
    assert plan.deadline_misses >= 1


def test_no_deadline_misses_when_generous():
    dag = diamond_dag(deadlines={s: T0 + 100000.0 for s in "abcd"})
    plan = run_bd01_pipeline(dag, dict(DURATIONS), make_trace(), T0)
    assert plan.deadline_misses == 0


# ---------------------------------------------------------------------------
# ValueError cases
# ---------------------------------------------------------------------------

def test_cycle_raises_value_error():
    dag = DAGSpec(
        stages=[StageSpec("a"), StageSpec("b")],
        edges=[("a", "b"), ("b", "a")],
    )
    with pytest.raises(ValueError):
        run_bd01_pipeline(dag, {"a": 1.0, "b": 1.0}, make_trace(), T0)


def test_unknown_edge_endpoint_raises_value_error():
    dag = DAGSpec(stages=[StageSpec("a")], edges=[("a", "ghost")])
    with pytest.raises(ValueError):
        run_bd01_pipeline(dag, {"a": 1.0}, make_trace(), T0)


def test_duplicate_stage_ids_raise_value_error():
    dag = DAGSpec(stages=[StageSpec("a"), StageSpec("a")], edges=[])
    with pytest.raises(ValueError):
        run_bd01_pipeline(dag, {"a": 1.0}, make_trace(), T0)


def test_empty_trace_raises_value_error():
    with pytest.raises(ValueError):
        run_bd01_pipeline(diamond_dag(), dict(DURATIONS),
                          CarbonIntensityTrace(points=[]), T0)


def test_unsorted_trace_raises_value_error():
    trace = CarbonIntensityTrace(points=[
        CarbonIntensityPoint(T0 + 100.0, 300.0),
        CarbonIntensityPoint(T0, 400.0),
    ])
    with pytest.raises(ValueError):
        run_bd01_pipeline(diamond_dag(), dict(DURATIONS), trace, T0)


def test_duplicate_epoch_trace_raises_value_error():
    trace = CarbonIntensityTrace(points=[
        CarbonIntensityPoint(T0, 300.0),
        CarbonIntensityPoint(T0, 400.0),
    ])
    with pytest.raises(ValueError):
        run_bd01_pipeline(diamond_dag(), dict(DURATIONS), trace, T0)


def test_non_finite_ci_raises_value_error():
    trace = CarbonIntensityTrace(points=[
        CarbonIntensityPoint(T0, float("nan")),
        CarbonIntensityPoint(T0 + 100.0, 400.0),
    ])
    with pytest.raises(ValueError):
        run_bd01_pipeline(diamond_dag(), dict(DURATIONS), trace, T0)


def test_negative_duration_raises_value_error():
    with pytest.raises(ValueError):
        run_bd01_pipeline(diamond_dag(),
                          {"a": -5.0, "b": 1.0, "c": 1.0, "d": 1.0},
                          make_trace(), T0)


def test_nan_duration_raises_value_error():
    with pytest.raises(ValueError):
        run_bd01_pipeline(diamond_dag(),
                          {"a": float("nan"), "b": 1.0, "c": 1.0, "d": 1.0},
                          make_trace(), T0)


def test_bad_now_epoch_raises_value_error():
    for bad in (float("nan"), float("inf"), "now", None, True):
        with pytest.raises(ValueError):
            run_bd01_pipeline(diamond_dag(), dict(DURATIONS),
                              make_trace(), bad)


def test_non_dag_raises_value_error():
    with pytest.raises(ValueError):
        run_bd01_pipeline({"stages": []}, dict(DURATIONS),
                          make_trace(), T0)


def test_non_trace_raises_value_error():
    with pytest.raises(ValueError):
        run_bd01_pipeline(diamond_dag(), dict(DURATIONS), [], T0)


def test_empty_dag_still_returns_plan():
    """An empty (but valid, acyclic) DAG yields an empty plan, no error."""
    plan = run_bd01_pipeline(DAGSpec(stages=[], edges=[]), {},
                             make_trace(), T0)
    assert plan.decisions == []
    assert plan.total_expected_gco2 == 0.0


# ---------------------------------------------------------------------------
# summarize_results (additive helper; local mirror of experiments semantics)
# ---------------------------------------------------------------------------

def _jr(job_id, scheduler, wall_s, energy_j, gco2_total,
        deadline_met=True, carbon_reduction_pct=None):
    return JobResult(job_id=job_id, scheduler=scheduler, wall_s=wall_s,
                     energy_j=energy_j, gco2_total=gco2_total,
                     deadline_met=deadline_met,
                     carbon_reduction_pct=carbon_reduction_pct)


def test_summarize_empty_returns_empty_dict():
    assert summarize_results([]) == {}


def test_summarize_shape_and_keys():
    out = summarize_results([_jr("j1", "fifo", 100.0, 20000.0, 5.0)])
    assert set(out) == {"fifo"}
    assert set(out["fifo"]) == {
        "mean_wall_s", "mean_energy_j", "mean_gco2_total",
        "deadline_miss_rate", "mean_carbon_reduction_pct", "n"}


def test_summarize_hand_computed_stats():
    results = [
        _jr("j1", "fifo", 100.0, 20000.0, 10.0),
        _jr("j2", "fifo", 200.0, 40000.0, 20.0),
        _jr("j3", "bd01_carbon_deadline", 150.0, 30000.0, 6.0,
            deadline_met=False),
    ]
    out = summarize_results(results)
    assert out["fifo"]["n"] == 2
    assert out["fifo"]["mean_wall_s"] == pytest.approx(150.0)
    assert out["fifo"]["mean_energy_j"] == pytest.approx(30000.0)
    assert out["fifo"]["mean_gco2_total"] == pytest.approx(15.0)
    assert out["fifo"]["deadline_miss_rate"] == pytest.approx(0.0)
    bd = out["bd01_carbon_deadline"]
    assert bd["n"] == 1
    assert bd["mean_wall_s"] == pytest.approx(150.0)
    assert bd["deadline_miss_rate"] == pytest.approx(1.0)
    # reduction vs fifo mean gco2 15.0: (15 - 6) / 15 * 100 = 60.0
    assert bd["mean_carbon_reduction_pct"] == pytest.approx(60.0)
    # fifo vs itself: (15 - 15) / 15 * 100 = 0.0
    assert out["fifo"]["mean_carbon_reduction_pct"] == pytest.approx(0.0)


def test_summarize_per_run_reduction_overrides_baseline_derivation():
    results = [
        _jr("j1", "fifo", 100.0, 20000.0, 10.0),
        _jr("j2", "bd01_carbon_deadline", 100.0, 20000.0, 5.0,
            carbon_reduction_pct=42.0),
        _jr("j3", "bd01_carbon_deadline", 100.0, 20000.0, 5.0,
            carbon_reduction_pct=50.0),
    ]
    out = summarize_results(results)
    # per-run values present -> mean of them, not the fifo-derived 50.0
    assert out["bd01_carbon_deadline"]["mean_carbon_reduction_pct"] == \
        pytest.approx(46.0)


def test_summarize_without_fifo_baseline():
    results = [
        _jr("j1", "naive_carbon", 100.0, 20000.0, 5.0),
        _jr("j2", "naive_carbon", 100.0, 20000.0, 7.0),
    ]
    out = summarize_results(results)
    # no fifo runs -> fifo mean gco2 is 0 -> reduction falls back to 0.0
    assert out["naive_carbon"]["mean_carbon_reduction_pct"] == \
        pytest.approx(0.0)
    assert out["naive_carbon"]["mean_gco2_total"] == pytest.approx(6.0)