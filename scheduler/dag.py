"""BD-01 Lane A — DAG parsing and topological ordering.

Implements the frozen ``scheduler.dag`` contract from
``contracts/interfaces.py`` section 3:

  * ``parse_dag(spec: dict) -> DAGSpec``
  * ``topological_sort(dag: DAGSpec) -> List[str]``
  * ``detect_cycle(dag: DAGSpec) -> bool``

Determinism guarantees:
  * ``topological_sort`` breaks ties by ``stage_id`` ascending (min-heap
    Kahn algorithm), so the same DAG always yields the same order.
  * ``detect_cycle`` uses iterative DFS in ascending stage-id order, so it
    never depends on dict/list iteration order beyond what the caller gave.

Units: seconds (SI). No network, no third-party imports.
"""
from __future__ import annotations

import heapq
from typing import Any, Dict, List

from contracts.interfaces import DAGSpec, StageSpec

__all__ = ["parse_dag", "topological_sort", "detect_cycle"]

# Optional StageSpec fields accepted by parse_dag, mapped to their default
# values when absent from the stage dict.
_STAGE_DEFAULTS: Dict[str, Any] = {
    "num_tasks": 1,
    "est_duration_s": 60.0,
    "deadline_s": None,
    "deferrable": True,
    "energy_j": None,
}


def _iter_stage_dicts(spec: Any) -> List[Any]:
    """Validate the top-level shape of a parse_dag spec and return stages."""
    if not isinstance(spec, dict):
        raise ValueError("spec must be a dict with 'stages' and 'edges' keys")
    if "stages" not in spec:
        raise ValueError("spec missing required key 'stages'")
    stages = spec["stages"]
    if not isinstance(stages, list):
        raise ValueError("spec['stages'] must be a list")
    return stages


def parse_dag(spec: dict) -> DAGSpec:
    """Build a :class:`DAGSpec` from the dict form defined in the contract.

    Accepted shape::

        {"stages": [{"stage_id": ..., "num_tasks": ...,
                     "est_duration_s": ..., "deadline_s": ...,
                     "deferrable": ..., "energy_j": ...}, ...],
         "edges": [[parent, child], ...]}

    Raises ``ValueError`` on:
      * malformed spec / stage entry (missing ``stage_id``, non-str id),
      * duplicate ``stage_id``,
      * an edge referencing an unknown stage,
      * a cycle (detected via :func:`detect_cycle`).
    """
    stage_dicts = _iter_stage_dicts(spec)

    stages: List[StageSpec] = []
    seen_ids = set()
    for entry in stage_dicts:
        if not isinstance(entry, dict):
            raise ValueError("each stage must be a dict")
        if "stage_id" not in entry:
            raise ValueError("stage dict missing required key 'stage_id'")
        stage_id = entry["stage_id"]
        if not isinstance(stage_id, str) or not stage_id:
            raise ValueError(f"invalid stage_id: {stage_id!r}")
        if stage_id in seen_ids:
            raise ValueError(f"duplicate stage_id: {stage_id!r}")
        seen_ids.add(stage_id)
        kwargs = {k: entry.get(k, default) for k, default in _STAGE_DEFAULTS.items()}
        stages.append(StageSpec(stage_id=stage_id, **kwargs))

    raw_edges = spec.get("edges", [])
    if raw_edges is None:
        raw_edges = []
    if not isinstance(raw_edges, list):
        raise ValueError("spec['edges'] must be a list")

    edges: List[tuple] = []
    for edge in raw_edges:
        if (not isinstance(edge, (list, tuple)) or len(edge) != 2
                or not isinstance(edge[0], str) or not isinstance(edge[1], str)):
            raise ValueError(f"edge must be a [parent, child] pair of strings, got: {edge!r}")
        parent, child = edge
        if parent not in seen_ids:
            raise ValueError(f"edge references unknown stage: {parent!r}")
        if child not in seen_ids:
            raise ValueError(f"edge references unknown stage: {child!r}")
        edges.append((parent, child))

    dag = DAGSpec(stages=stages, edges=edges)
    if detect_cycle(dag):
        raise ValueError("spec contains a cycle")
    return dag


def detect_cycle(dag: DAGSpec) -> bool:
    """Return True if the DAG contains at least one directed cycle.

    Iterative three-colour DFS; stages are visited in ascending ``stage_id``
    order so the result is deterministic and independent of edge order.
    """
    children: Dict[str, List[str]] = {s.stage_id: [] for s in dag.stages}
    for parent, child in dag.edges:
        if parent in children:  # defensive: ignore edges to unknown stages
            children[parent].append(child)

    WHITE, GRAY, BLACK = 0, 1, 2
    color: Dict[str, int] = {sid: WHITE for sid in children}

    for start in sorted(children):
        if color[start] != WHITE:
            continue
        # Stack entries: (node, child_index)
        stack: List[List[Any]] = [[start, 0]]
        color[start] = GRAY
        while stack:
            node, idx = stack[-1]
            kids = children[node]
            if idx < len(kids):
                stack[-1][1] = idx + 1
                nxt = kids[idx]
                if nxt not in color:
                    continue  # edge to unknown stage: not a cycle
                if color[nxt] == GRAY:
                    return True
                if color[nxt] == WHITE:
                    color[nxt] = GRAY
                    stack.append([nxt, 0])
            else:
                color[node] = BLACK
                stack.pop()
    return False


def topological_sort(dag: DAGSpec) -> List[str]:
    """Deterministic topological order of the DAG's stage ids.

    Kahn's algorithm with a min-heap: among all stages whose parents are
    already emitted, the one with the smallest ``stage_id`` (lexicographic)
    is emitted next. Raises ``ValueError`` if the DAG contains a cycle.
    """
    indegree: Dict[str, int] = {s.stage_id: 0 for s in dag.stages}
    children: Dict[str, List[str]] = {s.stage_id: [] for s in dag.stages}
    for parent, child in dag.edges:
        if parent not in children or child not in indegree:
            raise ValueError(
                f"edge references unknown stage: ({parent!r} -> {child!r})")
        children[parent].append(child)
        indegree[child] += 1

    heap = [sid for sid, deg in indegree.items() if deg == 0]
    heapq.heapify(heap)

    order: List[str] = []
    while heap:
        node = heapq.heappop(heap)
        order.append(node)
        for child in sorted(children[node]):
            indegree[child] -= 1
            if indegree[child] == 0:
                heapq.heappush(heap, child)

    if len(order) != len(indegree):
        raise ValueError("DAG contains a cycle; topological sort impossible")
    return order