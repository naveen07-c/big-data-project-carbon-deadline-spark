"""BD-01 Lane A tests — scheduler.dag (parse_dag / topological_sort / detect_cycle).

Fixtures are built in-test from contracts.interfaces dataclasses only.
"""
from typing import cast

import pytest

from contracts.interfaces import DAGSpec, StageSpec
from scheduler.dag import detect_cycle, parse_dag, topological_sort


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _spec(stage_ids, edges=None, **overrides):
    stages = []
    for sid in stage_ids:
        base = {"stage_id": sid}
        base.update(overrides.get(sid, {}))
        stages.append(base)
    return {"stages": stages, "edges": edges or []}


# ---------------------------------------------------------------------------
# parse_dag — valid input
# ---------------------------------------------------------------------------

def test_parse_dag_valid_minimal():
    spec = {"stages": [{"stage_id": "a"}, {"stage_id": "b"}],
            "edges": [["a", "b"]]}
    dag = parse_dag(spec)
    assert isinstance(dag, DAGSpec)
    assert dag.stage_ids() == ["a", "b"]
    assert dag.edges == [("a", "b")]
    # defaults from StageSpec apply
    a = dag.get_stage("a")
    assert a.num_tasks == 1
    assert a.est_duration_s == 60.0
    assert a.deadline_s is None
    assert a.deferrable is True
    assert a.energy_j is None


def test_parse_dag_full_fields():
    spec = {
        "stages": [
            {"stage_id": "s1", "num_tasks": 8, "est_duration_s": 120.5,
             "deadline_s": 1_700_000_000.0, "deferrable": False,
             "energy_j": 24000.0},
            {"stage_id": "s2"},
        ],
        "edges": [["s1", "s2"]],
    }
    dag = parse_dag(spec)
    s1 = dag.get_stage("s1")
    assert s1.num_tasks == 8
    assert s1.est_duration_s == 120.5
    assert s1.deadline_s == 1_700_000_000.0
    assert s1.deferrable is False
    assert s1.energy_j == 24000.0


def test_parse_dag_empty():
    dag = parse_dag({"stages": [], "edges": []})
    assert dag.stages == []
    assert dag.edges == []
    assert topological_sort(dag) == []
    assert detect_cycle(dag) is False


def test_parse_dag_edges_optional_and_none():
    dag = parse_dag({"stages": [{"stage_id": "x"}]})
    assert dag.edges == []
    dag2 = parse_dag({"stages": [{"stage_id": "x"}], "edges": None})
    assert dag2.edges == []


# ---------------------------------------------------------------------------
# parse_dag — error cases (ValueError)
# ---------------------------------------------------------------------------

def test_parse_dag_duplicate_stage_id():
    spec = _spec(["a", "a", "b"], [["a", "b"]])
    with pytest.raises(ValueError, match="duplicate"):
        parse_dag(spec)


def test_parse_dag_unknown_edge_parent():
    spec = _spec(["a", "b"], [["a", "c"]])
    with pytest.raises(ValueError, match="unknown"):
        parse_dag(spec)


def test_parse_dag_unknown_edge_child():
    spec = _spec(["a", "b"], [["z", "a"]])
    with pytest.raises(ValueError, match="unknown"):
        parse_dag(spec)


def test_parse_dag_cycle_two_node():
    spec = _spec(["a", "b"], [["a", "b"], ["b", "a"]])
    with pytest.raises(ValueError, match="cycle"):
        parse_dag(spec)


def test_parse_dag_cycle_self_loop():
    spec = _spec(["a", "b"], [["a", "a"], ["b", "a"]])
    with pytest.raises(ValueError, match="cycle"):
        parse_dag(spec)


def test_parse_dag_cycle_longer():
    spec = _spec(["a", "b", "c", "d"],
                 [["a", "b"], ["b", "c"], ["c", "d"], ["d", "b"]])
    with pytest.raises(ValueError, match="cycle"):
        parse_dag(spec)


def test_parse_dag_missing_stage_id_key():
    with pytest.raises(ValueError):
        parse_dag({"stages": [{"num_tasks": 2}], "edges": []})


def test_parse_dag_non_dict_spec():
    bad = ["not", "a", "dict"]
    with pytest.raises(ValueError):
        parse_dag(cast(dict, bad))


def test_parse_dag_missing_stages_key():
    with pytest.raises(ValueError):
        parse_dag({"edges": []})


def test_parse_dag_malformed_edge():
    with pytest.raises(ValueError):
        parse_dag({"stages": [{"stage_id": "a"}], "edges": [["a"]]})
    with pytest.raises(ValueError):
        parse_dag({"stages": [{"stage_id": "a"}], "edges": ["a", "b"]})


# ---------------------------------------------------------------------------
# topological_sort — determinism + correctness
# ---------------------------------------------------------------------------

def test_topo_sort_deterministic_ties_by_stage_id():
    # Three independent stages: output must be sorted ascending by stage_id
    # regardless of the order they appear in the spec.
    spec = _spec(["zeta", "alpha", "mid"])
    dag = parse_dag(spec)
    assert topological_sort(dag) == ["alpha", "mid", "zeta"]

    spec2 = {"stages": list(reversed(spec["stages"])), "edges": []}
    dag2 = parse_dag(spec2)
    assert topological_sort(dag2) == ["alpha", "mid", "zeta"]


def test_topo_sort_respects_precedence_diamond():
    #   a -> b, a -> c, b -> d, c -> d
    spec = _spec(["a", "b", "c", "d"],
                 [["a", "b"], ["a", "c"], ["b", "d"], ["c", "d"]])
    dag = parse_dag(spec)
    order = topological_sort(dag)
    assert order == ["a", "b", "c", "d"]
    pos = {sid: i for i, sid in enumerate(order)}
    for p, c in dag.edges:
        assert pos[p] < pos[c]


def test_topo_sort_tie_break_after_freeing():
    # a -> {b, c}; d independent. After a, both b and c are free: pick 'b'.
    spec = _spec(["a", "b", "c", "d"], [["a", "b"], ["a", "c"]])
    dag = parse_dag(spec)
    assert topological_sort(dag) == ["a", "b", "c", "d"]


def test_topo_sort_repeated_calls_stable():
    spec = _spec(["s3", "s1", "s2", "s5", "s4"],
                 [["s1", "s3"], ["s2", "s3"], ["s3", "s5"]])
    dag = parse_dag(spec)
    first = topological_sort(dag)
    for _ in range(5):
        assert topological_sort(dag) == first
    assert first == ["s1", "s2", "s3", "s4", "s5"]


def test_topo_sort_raises_on_cycle_built_manually():
    # Bypass parse_dag validation to test topological_sort's own guard.
    dag = DAGSpec(stages=[StageSpec("a"), StageSpec("b")],
                  edges=[("a", "b"), ("b", "a")])
    with pytest.raises(ValueError, match="cycle"):
        topological_sort(dag)


def test_topo_sort_unknown_edge_raises():
    dag = DAGSpec(stages=[StageSpec("a")], edges=[("a", "ghost")])
    with pytest.raises(ValueError):
        topological_sort(dag)


# ---------------------------------------------------------------------------
# detect_cycle
# ---------------------------------------------------------------------------

def test_detect_cycle_false_on_dag():
    spec = _spec(["a", "b", "c"], [["a", "b"], ["b", "c"], ["a", "c"]])
    assert detect_cycle(parse_dag(spec)) is False


def test_detect_cycle_true_on_cycle():
    dag = DAGSpec(stages=[StageSpec("a"), StageSpec("b"), StageSpec("c")],
                  edges=[("a", "b"), ("b", "c"), ("c", "a")])
    assert detect_cycle(dag) is True


def test_detect_cycle_self_loop():
    dag = DAGSpec(stages=[StageSpec("a")], edges=[("a", "a")])
    assert detect_cycle(dag) is True


def test_detect_cycle_empty():
    assert detect_cycle(DAGSpec()) is False


def test_detect_cycle_disconnected_with_cycle():
    dag = DAGSpec(
        stages=[StageSpec("x"), StageSpec("y"), StageSpec("p"), StageSpec("q")],
        edges=[("x", "y"), ("p", "q"), ("q", "p")])
    assert detect_cycle(dag) is True