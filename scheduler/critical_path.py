"""BD-01 Lane A — critical path / slack computation.

Implements the frozen ``scheduler.critical_path`` contract from
``contracts/interfaces.py`` section 3:

  * ``compute_slack(dag, durations) -> Dict[str, float]``
      Classic forward-backward (CPM) pass over the stage DAG:
        - forward:  ES(s) = max over parents p of (ES(p) + duration[p]);
                    EF(s) = ES(s) + duration[s]
        - project end T = max EF over all stages
        - backward: LF(s) = min over children c of LS(c); LF(sink) = T
                    LS(s) = LF(s) - duration[s]
        - slack(s)  = LS(s) - ES(s)   (>= 0 for valid DAGs)
      The critical path is the max-duration chain; every stage on it has
      slack == 0 (up to float noise).

  * ``classify_critical(dag, durations, eps=1e-6) -> Dict[str, bool]``
      True where ``slack <= eps``.

``durations`` maps stage_id -> estimated/actual runtime seconds and must
cover every stage; missing or negative entries raise ``ValueError``.
"""
from __future__ import annotations

from typing import Dict

from contracts.interfaces import DAGSpec
from scheduler.dag import topological_sort

__all__ = ["compute_slack", "classify_critical"]


def _validated_durations(dag: DAGSpec, durations: Dict[str, float]) -> Dict[str, float]:
    missing = [s.stage_id for s in dag.stages if s.stage_id not in durations]
    if missing:
        raise ValueError(f"durations missing for stages: {sorted(missing)}")
    out: Dict[str, float] = {}
    for s in dag.stages:
        d = durations[s.stage_id]
        if not isinstance(d, (int, float)) or d != d:  # NaN check
            raise ValueError(f"non-numeric duration for stage {s.stage_id!r}: {d!r}")
        if d < 0:
            raise ValueError(f"negative duration for stage {s.stage_id!r}: {d}")
        out[s.stage_id] = float(d)
    return out


def compute_slack(dag: DAGSpec, durations: Dict[str, float]) -> Dict[str, float]:
    """Return per-stage slack (latest-start minus earliest-start, seconds).

    Forward-backward pass over the DAG. Slack is guaranteed non-negative for
    valid (acyclic) DAGs. Raises ``ValueError`` on a cycle or on invalid
    duration input.
    """
    dur = _validated_durations(dag, durations)
    order = topological_sort(dag)  # raises ValueError on cycle

    children: Dict[str, list] = {s.stage_id: [] for s in dag.stages}
    for parent, child in dag.edges:
        children[parent].append(child)

    # Forward pass: earliest start / earliest finish.
    es: Dict[str, float] = {}
    ef: Dict[str, float] = {}
    for sid in order:
        start = 0.0
        for p in dag.parents(sid):
            if p in es:
                start = max(start, ef[p])
        es[sid] = start
        ef[sid] = start + dur[sid]

    project_end = max(ef.values()) if ef else 0.0

    # Backward pass: latest finish / latest start (reverse topological order).
    lf: Dict[str, float] = {}
    ls: Dict[str, float] = {}
    for sid in reversed(order):
        kids = children[sid]
        lf[sid] = min((ls[c] for c in kids if c in ls), default=project_end)
        ls[sid] = lf[sid] - dur[sid]

    return {sid: max(0.0, ls[sid] - es[sid]) for sid in order}


def classify_critical(dag: DAGSpec,
                      durations: Dict[str, float],
                      eps: float = 1e-6) -> Dict[str, bool]:
    """Return per-stage ``critical`` flag: True where ``slack <= eps``.

    Stages on the maximum-duration (critical) chain have slack 0 and are
    therefore classified critical; any stage whose latest start is within
    ``eps`` seconds of its earliest start is critical too.
    """
    slack = compute_slack(dag, durations)
    return {sid: (sl <= eps) for sid, sl in slack.items()}