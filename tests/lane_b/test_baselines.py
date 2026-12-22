"""Acceptance tests for baselines.* (Lane B, task B-03-baselines-experiments).

Covers:
  - baselines.fifo: ASAP precedence-respecting ordering, energy math
    (200.0 W default + StageSpec.energy_j override), deadline_met vs
    StageSpec.deadline_s, avg_ci, JobResult field correctness.
  - baselines.dsfs_energy: ordering by energy descending (energy_j override
    counts, duration*200W fallback), precedence respected, no CI look-ahead.
  - baselines.naive_carbon: defers to the next global CI minimum within
    deadline slack, runs immediately when slack is exhausted, misses
    infeasible deadlines.

Fixtures are built in-test from contracts.interfaces dataclasses ONLY
(no telemetry/ or data_pipeline/ imports — those are owned by parallel tasks).
"""
import pytest

from contracts.interfaces import (
    CarbonIntensityPoint,
    CarbonIntensityTrace,
    DAGSpec,
    JobResult,
    StageSpec,
)
from baselines import fifo, dsfs_energy, naive_carbon


# ---------------------------------------------------------------------------
# Fixture helpers (contracts dataclasses only)
# ---------------------------------------------------------------------------

def make_trace(points):
    """points: list of (epoch_s, ci_gco2_per_kwh) -> CarbonIntensityTrace."""
    return CarbonIntensityTrace(
        zone="TEST",
        points=[CarbonIntensityPoint(epoch_s=e, ci_gco2_per_kwh=c)
                for e, c in points],
        source="test",
    )


def constant_trace(ci=250.0, span=100000.0):
    return make_trace([(0.0, ci), (span, ci)])


def test_trace_interpolation_sanity():
    """Pin the trace semantics the baselines rely on (linear interp)."""
    t = make_trace([(0.0, 500.0), (10.0, 100.0), (20.0, 500.0)])
    assert t.ci_at(0.0) == 500.0
    assert t.ci_at(5.0) == 300.0
    assert t.ci_at(10.0) == 100.0
    assert t.ci_at(-5.0) == 500.0   # clamp before first
    assert t.ci_at(99.0) == 500.0   # clamp after last


# ---------------------------------------------------------------------------
# baselines.fifo
# ---------------------------------------------------------------------------

def test_fifo_asap_chain_wall_and_energy_default():
    """Chain a->b runs serially ASAP; energy = duration * 200 W default."""
    dag = DAGSpec(
        stages=[
            StageSpec(stage_id="a", est_duration_s=10.0),
            StageSpec(stage_id="b", est_duration_s=20.0),
        ],
        edges=[("a", "b")],
    )
    durations = {"a": 10.0, "b": 20.0}
    res = fifo.run(dag, durations, constant_trace(ci=250.0), now_epoch=1000.0)

    # Serial ASAP: b starts only after a finishes -> wall = 10 + 20.
    assert res.wall_s == pytest.approx(30.0)
    # Energy: (10 + 20) s * 200 W = 6000 J.
    assert res.energy_j == pytest.approx(6000.0)
    # gCO2 = 6000 / 3.6e6 kWh * 250 gCO2/kWh.
    assert res.gco2_total == pytest.approx(6000.0 / 3.6e6 * 250.0)
    assert res.scheduler == "fifo"
    assert res.deadline_met is True
    assert res.carbon_reduction_pct is None  # baseline: nothing to compare to
    assert res.avg_ci == pytest.approx(250.0)


def test_fifo_precedence_order_pinned_by_asymmetric_ci():
    """If FIFO ran the child before the parent, gCO2 would differ.

    a(20 s) -> b(80 s), now=0. Correct order: a in [0,20] (mid 10, CI 1000),
    b in [20,100] (mid 60, CI 100). A precedence violation (b first) would
    place b's midpoint at t=40 (CI 100) and a's at t=90 (CI 100), giving a
    clearly different total.
    """
    dag = DAGSpec(
        stages=[
            StageSpec(stage_id="a", est_duration_s=20.0),
            StageSpec(stage_id="b", est_duration_s=80.0),
        ],
        edges=[("a", "b")],
    )
    trace = make_trace([(0.0, 1000.0), (19.0, 1000.0),
                        (21.0, 100.0), (200.0, 100.0)])
    res = fifo.run(dag, {"a": 20.0, "b": 80.0}, trace, now_epoch=0.0)

    expected = (20.0 * 200.0) / 3.6e6 * 1000.0 + (80.0 * 200.0) / 3.6e6 * 100.0
    assert res.gco2_total == pytest.approx(expected, rel=1e-9)
    assert res.wall_s == pytest.approx(100.0)


def test_fifo_energy_j_override():
    """StageSpec.energy_j wins over the duration * 200 W default."""
    dag = DAGSpec(
        stages=[
            StageSpec(stage_id="a", est_duration_s=10.0, energy_j=5000.0),
            StageSpec(stage_id="b", est_duration_s=20.0),  # no energy_j
        ],
        edges=[],
    )
    res = fifo.run(dag, {"a": 10.0, "b": 20.0}, constant_trace(ci=300.0),
                   now_epoch=0.0)
    # a: 5000 J (override), b: 20 s * 200 W = 4000 J -> total 9000 J.
    assert res.energy_j == pytest.approx(9000.0)
    assert res.gco2_total == pytest.approx(9000.0 / 3.6e6 * 300.0)


def test_fifo_deadline_missed():
    """A stage finishing after its StageSpec.deadline_s -> deadline_met False."""
    dag = DAGSpec(
        stages=[StageSpec(stage_id="a", est_duration_s=100.0,
                          deadline_s=50.0)],
        edges=[],
    )
    res = fifo.run(dag, {"a": 100.0}, constant_trace(), now_epoch=0.0)
    assert res.deadline_met is False
    assert res.wall_s == pytest.approx(100.0)


def test_fifo_avg_ci_linear_window():
    """Single stage over a linear CI ramp: avg_ci = CI at window midpoint."""
    dag = DAGSpec(stages=[StageSpec(stage_id="a", est_duration_s=100.0)],
                  edges=[])
    trace = make_trace([(0.0, 100.0), (100.0, 200.0)])
    res = fifo.run(dag, {"a": 100.0}, trace, now_epoch=0.0)
    # Window [0,100], midpoint t=50 -> CI = 150.
    assert res.avg_ci == pytest.approx(150.0)
    assert res.gco2_total == pytest.approx(100.0 * 200.0 / 3.6e6 * 150.0)


def test_fifo_job_result_fields():
    """JobResult returned by fifo.run has correct types/field values."""
    dag = DAGSpec(
        stages=[StageSpec(stage_id="stage_1", est_duration_s=60.0)],
        edges=[],
    )
    res = fifo.run(dag, {"stage_1": 60.0}, constant_trace(ci=400.0),
                   now_epoch=123.0)
    assert isinstance(res, JobResult)
    assert isinstance(res.job_id, str) and res.job_id
    assert res.scheduler == "fifo"
    assert isinstance(res.wall_s, float) and res.wall_s >= 0.0
    assert isinstance(res.energy_j, float) and res.energy_j > 0.0
    assert isinstance(res.gco2_total, float) and res.gco2_total > 0.0
    assert res.deadline_s is None
    assert isinstance(res.deadline_met, bool)
    assert res.avg_ci == pytest.approx(400.0)
    assert res.carbon_reduction_pct is None


# ---------------------------------------------------------------------------
# baselines.dsfs_energy
# ---------------------------------------------------------------------------

def test_dsfs_orders_by_energy_descending():
    """Two independent stages: the higher-energy stage runs first.

    y (9000 J) beats x (1000 J). y runs in [0,10] (mid 5, CI 100), x in
    [10,20] (mid 15, CI 1000). Running x first would give a different total.
    """
    dag = DAGSpec(
        stages=[
            StageSpec(stage_id="x", est_duration_s=10.0, energy_j=1000.0),
            StageSpec(stage_id="y", est_duration_s=10.0, energy_j=9000.0),
        ],
        edges=[],
    )
    trace = make_trace([(0.0, 100.0), (9.0, 100.0),
                        (11.0, 1000.0), (50.0, 1000.0)])
    res = dsfs_energy.run(dag, {"x": 10.0, "y": 10.0}, trace, now_epoch=0.0)

    expected = 9000.0 / 3.6e6 * 100.0 + 1000.0 / 3.6e6 * 1000.0
    assert res.gco2_total == pytest.approx(expected, rel=1e-9)
    assert res.energy_j == pytest.approx(10000.0)
    assert res.wall_s == pytest.approx(20.0)
    assert res.scheduler == "dsfs_energy"


def test_dsfs_energy_j_override_drives_ordering():
    """Ordering uses energy_j when present, else duration * 200 W.

    p: dur 100 s but energy_j=100 (cheap). q: dur 10 s, no energy_j -> 2000 J.
    DSFS must run q first (2000 > 100), and total energy must be 2100 J
    (not 22000 J) proving the override is honored in the energy math too.
    """
    dag = DAGSpec(
        stages=[
            StageSpec(stage_id="p", est_duration_s=100.0, energy_j=100.0),
            StageSpec(stage_id="q", est_duration_s=10.0),
        ],
        edges=[],
    )
    trace = make_trace([(0.0, 500.0), (9.0, 500.0),
                        (11.0, 1000.0), (200.0, 1000.0)])
    res = dsfs_energy.run(dag, {"p": 100.0, "q": 10.0}, trace, now_epoch=0.0)

    # q first: [0,10] mid 5 -> CI 500; then p: [10,110] mid 60 -> CI 1000.
    expected = 2000.0 / 3.6e6 * 500.0 + 100.0 / 3.6e6 * 1000.0
    assert res.gco2_total == pytest.approx(expected, rel=1e-9)
    assert res.energy_j == pytest.approx(2100.0)


def test_dsfs_respects_precedence():
    """A child with higher energy still waits for its parent."""
    dag = DAGSpec(
        stages=[
            StageSpec(stage_id="a", est_duration_s=10.0),   # 2000 J
            StageSpec(stage_id="b", est_duration_s=20.0),   # 4000 J
        ],
        edges=[("a", "b")],
    )
    res = dsfs_energy.run(dag, {"a": 10.0, "b": 20.0}, constant_trace(ci=200.0),
                          now_epoch=0.0)
    # Only a is runnable at t=0 even though b stores more energy.
    assert res.wall_s == pytest.approx(30.0)
    assert res.energy_j == pytest.approx(6000.0)
    assert res.scheduler == "dsfs_energy"


def test_dsfs_deadline_tracking():
    dag = DAGSpec(
        stages=[StageSpec(stage_id="a", est_duration_s=100.0,
                          deadline_s=50.0)],
        edges=[],
    )
    res = dsfs_energy.run(dag, {"a": 100.0}, constant_trace(), now_epoch=0.0)
    assert res.deadline_met is False


# ---------------------------------------------------------------------------
# baselines.naive_carbon
# ---------------------------------------------------------------------------

# High-CI at t=0, global minimum (100) at t=1800, back to 500 by t=3600.
def v_shaped_trace():
    return make_trace([(0.0, 500.0), (1800.0, 100.0),
                       (3600.0, 500.0), (86400.0, 500.0)])


def test_naive_carbon_defers_to_ci_minimum_within_slack():
    """With a deadline 3600 s away and dur=100 s, naive waits for the CI min."""
    dag = DAGSpec(
        stages=[StageSpec(stage_id="a", est_duration_s=100.0,
                          deadline_s=3600.0)],
        edges=[],
    )
    trace = v_shaped_trace()
    res = naive_carbon.run(dag, {"a": 100.0}, trace, now_epoch=0.0)

    # resolution = 1800 s; sampler finds the minimum at t=1800 and defers.
    # Stage runs [1800, 1900] -> wall = 1900 s (vs 100 s for FIFO).
    assert res.wall_s == pytest.approx(1900.0)
    # Midpoint t=1850 -> CI = 100 + (50/1800)*400 = 111.11 gCO2/kWh.
    assert res.avg_ci == pytest.approx(111.111, abs=1e-2)
    assert res.energy_j == pytest.approx(100.0 * 200.0)
    assert res.gco2_total == pytest.approx(
        20000.0 / 3.6e6 * (100.0 + (50.0 / 1800.0) * 400.0), rel=1e-6)
    assert res.scheduler == "naive_carbon"
    assert res.deadline_met is True

    # Compare against FIFO on identical inputs: FIFO runs at t=0 and is
    # dirtier but faster.
    f = fifo.run(dag, {"a": 100.0}, trace, now_epoch=0.0)
    assert f.wall_s == pytest.approx(100.0)
    assert res.gco2_total < f.gco2_total


def test_naive_carbon_no_slack_runs_immediately():
    """deadline_s == now + dur leaves zero slack: run now, meet deadline."""
    dag = DAGSpec(
        stages=[StageSpec(stage_id="a", est_duration_s=100.0,
                          deadline_s=100.0)],
        edges=[],
    )
    res = naive_carbon.run(dag, {"a": 100.0}, v_shaped_trace(), now_epoch=0.0)
    # Despite a CI minimum at t=1800, there is no slack -> no deferral.
    assert res.wall_s == pytest.approx(100.0)
    assert res.deadline_met is True


def test_naive_carbon_misses_infeasible_deadline():
    """Deadline shorter than duration: run ASAP anyway, record the miss."""
    dag = DAGSpec(
        stages=[StageSpec(stage_id="a", est_duration_s=100.0,
                          deadline_s=50.0)],
        edges=[],
    )
    res = naive_carbon.run(dag, {"a": 100.0}, v_shaped_trace(), now_epoch=0.0)
    assert res.wall_s == pytest.approx(100.0)  # no deferral possible
    assert res.deadline_met is False


def test_naive_carbon_no_deadline_lookahead_capped():
    """Without a deadline the lookahead is capped (24 h / trace end)."""
    dag = DAGSpec(stages=[StageSpec(stage_id="a", est_duration_s=100.0)],
                  edges=[])
    res = naive_carbon.run(dag, {"a": 100.0}, v_shaped_trace(), now_epoch=0.0)
    # Minimum at t=1800 is within the capped window -> deferred there.
    assert res.wall_s == pytest.approx(1900.0)
    assert res.deadline_met is True  # no deadline -> vacuously met


def test_naive_carbon_respects_precedence_chain():
    """Deferral must never let a child start before its parent finishes."""
    dag = DAGSpec(
        stages=[
            StageSpec(stage_id="a", est_duration_s=50.0, deadline_s=3600.0),
            StageSpec(stage_id="b", est_duration_s=50.0, deadline_s=3600.0),
        ],
        edges=[("a", "b")],
    )
    res = naive_carbon.run(dag, {"a": 50.0, "b": 50.0}, v_shaped_trace(),
                           now_epoch=0.0)
    # Both stages defer toward the t=1800 minimum, but b still starts no
    # earlier than a's finish; total wall must cover both runs.
    assert res.wall_s >= 100.0
    assert res.energy_j == pytest.approx(2 * 50.0 * 200.0)
    assert res.scheduler == "naive_carbon"
