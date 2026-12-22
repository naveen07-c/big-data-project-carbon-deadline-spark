"""BD-01 Lane A tests — scheduler.critical_path (compute_slack / classify_critical).

Hand-computed DAGs; fixtures built in-test from contracts.interfaces only.
"""
import pytest

from contracts.interfaces import StageSpec
from scheduler.critical_path import classify_critical, compute_slack


def _dag(stages, edges):
    return __import__("contracts.interfaces", fromlist=["DAGSpec"]).DAGSpec(
        stages=[StageSpec(stage_id=s) for s in stages], edges=edges)


# Hand-computed diamond:
#   a(10) -> b(5)  -> d(3)
#   a(10) -> c(20) -> d(3)
# Forward: ES(a)=0 EF=10; ES(b)=10 EF=15; ES(c)=10 EF=30; ES(d)=30 EF=33. T=33
# Backward: LF(d)=33 LS=30; LF(b)=30 LS=25; LF(c)=30 LS=10; LF(a)=min(25,10)=10 LS=0
# Slack: a=0, b=15, c=0, d=0.  Critical chain a->c->d (10+20+3=33 = makespan).
DIAMOND_EDGES = [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")]
DIAMOND_DUR = {"a": 10.0, "b": 5.0, "c": 20.0, "d": 3.0}


def test_slack_diamond_hand_computed():
    slack = compute_slack(_dag(["a", "b", "c", "d"], DIAMOND_EDGES), DIAMOND_DUR)
    assert slack == pytest.approx({"a": 0.0, "b": 15.0, "c": 0.0, "d": 0.0})


def test_slack_non_negative_and_complete():
    slack = compute_slack(_dag(["a", "b", "c", "d"], DIAMOND_EDGES), DIAMOND_DUR)
    assert set(slack) == {"a", "b", "c", "d"}
    assert all(v >= 0.0 for v in slack.values())


def test_slack_chain_all_critical():
    # a(5) -> b(10) -> c(5): every stage on the only chain has slack 0.
    dag = _dag(["a", "b", "c"], [("a", "b"), ("b", "c")])
    slack = compute_slack(dag, {"a": 5.0, "b": 10.0, "c": 5.0})
    assert slack == pytest.approx({"a": 0.0, "b": 0.0, "c": 0.0})


def test_slack_independent_stages():
    # a(10) and b(3) independent: T=10, slack(a)=0, slack(b)=7.
    dag = _dag(["a", "b"], [])
    slack = compute_slack(dag, {"a": 10.0, "b": 3.0})
    assert slack == pytest.approx({"a": 0.0, "b": 7.0})


def test_slack_zero_duration_stage():
    # a(0) -> b(5): both critical (zero-duration stage has no float window).
    dag = _dag(["a", "b"], [("a", "b")])
    slack = compute_slack(dag, {"a": 0.0, "b": 5.0})
    assert slack == pytest.approx({"a": 0.0, "b": 0.0})


def test_slack_wide_fork():
    # a(1) -> {b(10), c(2)}; d(4) joins after b and c.
    # EF: a=1, b=11, c=3, d=max(11,3)+4=15. T=15.
    # LS: d: LF=15 LS=11 slack 0; b: LF=11 LS=1 slack 0;
    #     c: LF=11 LS=9 slack 8; a: LF=min(1,9)=1 LS=0 slack 0.
    dag = _dag(["a", "b", "c", "d"],
               [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")])
    slack = compute_slack(dag, {"a": 1.0, "b": 10.0, "c": 2.0, "d": 4.0})
    assert slack == pytest.approx({"a": 0.0, "b": 0.0, "c": 8.0, "d": 0.0})


def test_slack_empty_dag():
    assert compute_slack(_dag([], []), {}) == {}


def test_slack_cycle_raises():
    dag = _dag(["a", "b"], [("a", "b"), ("b", "a")])
    with pytest.raises(ValueError, match="cycle"):
        compute_slack(dag, {"a": 1.0, "b": 1.0})


def test_slack_missing_duration_raises():
    dag = _dag(["a", "b"], [("a", "b")])
    with pytest.raises(ValueError):
        compute_slack(dag, {"a": 1.0})


def test_slack_negative_duration_raises():
    dag = _dag(["a"], [])
    with pytest.raises(ValueError):
        compute_slack(dag, {"a": -5.0})


# ---------------------------------------------------------------------------
# classify_critical
# ---------------------------------------------------------------------------

def test_classify_critical_diamond():
    crit = classify_critical(_dag(["a", "b", "c", "d"], DIAMOND_EDGES), DIAMOND_DUR)
    assert crit == {"a": True, "b": False, "c": True, "d": True}


def test_classify_critical_eps_threshold():
    dag = _dag(["a", "b", "c", "d"], DIAMOND_EDGES)
    # b has slack 15: with eps=20 it counts as critical, with eps=1e-6 it does not.
    assert classify_critical(dag, DIAMOND_DUR, eps=20.0)["b"] is True
    assert classify_critical(dag, DIAMOND_DUR)["b"] is False


def test_classify_critical_all_true_on_chain():
    dag = _dag(["a", "b"], [("a", "b")])
    assert classify_critical(dag, {"a": 3.0, "b": 4.0}) == {"a": True, "b": True}


def test_classify_critical_empty():
    assert classify_critical(_dag([], []), {}) == {}


def test_critical_chain_is_max_duration_path():
    # The set of critical stages must form the max-duration chain:
    # a->c->d with total 33s equals the DAG makespan.
    dag = _dag(["a", "b", "c", "d"], DIAMOND_EDGES)
    crit = classify_critical(dag, DIAMOND_DUR)
    chain = [s for s in ["a", "b", "c", "d"] if crit[s]]
    assert chain == ["a", "c", "d"]
    assert sum(DIAMOND_DUR[s] for s in chain) == 33.0


def test_compute_slack_deterministic():
    dag = _dag(["a", "b", "c", "d"], DIAMOND_EDGES)
    first = compute_slack(dag, DIAMOND_DUR)
    for _ in range(5):
        assert compute_slack(dag, DIAMOND_DUR) == first