"""BD-01 Lane A — duck-typed Spark 3.5 stage listener hook.

Implements ``scheduler.listener_hook.SparkStageListenerHook`` exactly per the
frozen contract in ``contracts/interfaces.py`` section 3::

    class SparkStageListenerHook:
        onStageSubmitted(event), onStageCompleted(event), onTaskEnd(event)

Events are plain dicts mirroring Spark 3.5 event-log JSON keys:

* stage submitted: ``{"Stage Info": {"Stage ID": int, "Stage Name": str,
  "Num Tasks": int, "Submission Time": float(ms)}}``
* stage completed: ``{"Stage Info": {..., "Completion Time": float(ms)},
  "Task Metrics": {...}}``
* task end:        ``{"Task ID": int, "Stage ID": int, "Launch Time": float,
  "Finish Time": float, "Result Tasks": ...}``

Behaviour (frozen surface + documented extensions):

* ``onStageSubmitted`` only does bookkeeping (submission epoch seconds, num
  tasks, attempt, job id) keyed by ``str(stage_id)``; it never emits.
* ``onStageCompleted`` feeds the observed ``(duration_s, energy_j)`` into a
  :class:`~scheduler.profiler.StageProfiler` and emits one row whose keys are
  exactly ``contracts.interfaces.STAGE_ENERGY_COLUMNS`` via the injected
  ``logger(row)`` callback.  Every emitted row is additionally accumulated in
  ``self.rows`` (additive, deterministic in-memory history).
* ``onTaskEnd`` accumulates per-stage task CPU time (Spark event-log
  ``Task Metrics`` times are nanoseconds) for use by a later completion; it
  never emits a row and never feeds the profiler (stage-level observation
  happens only at stage completion).
* Event-log times are ms epochs; emitted ``timestamp_epoch``/durations are
  converted to seconds.  ``Task Metrics`` CPU times are ns and converted to
  seconds.
* Energy is modelled (no RAPL in this hook): ``energy_j = duration_s *
  power_w`` with injectable constant ``power_w`` (default 200.0 W, matching
  the StageProfiler default prior).  A real deployment injects RAPL-derived
  energy instead.
* Missing/no-matching-submission handling: events whose required fields are
  missing or unparseable (non-dict events, non-int ``Stage ID``, non-finite
  or negative timestamps) are ignored — counted in ``self.dropped_events`` —
  and never raise.  A stage completion with a valid ``Completion Time`` but
  no matching submission still emits: the duration is derived from the
  completed event's own ``Submission Time`` when present, else from the
  bookkept submission, else ``0.0`` (nothing derivable); negative durations
  are clamped to ``0.0``.  Because the row key set is frozen by the CSV
  contract, this derivation is documented here rather than as an extra row
  field.
* Errors raised by an injected ``logger`` propagate to the caller (parse
  errors are ignored; logger failures are the caller's responsibility).

This module does NOT import ``pyspark`` and is unit-testable with plain
dicts.
"""
from __future__ import annotations

import math
from typing import Callable, Dict, Optional

from contracts.interfaces import STAGE_ENERGY_COLUMNS  # noqa: F401 (re-exported for tests)
from scheduler.profiler import StageProfiler

MS_PER_S = 1000.0
NS_PER_S = 1.0e9

__all__ = ["SparkStageListenerHook", "STAGE_ENERGY_COLUMNS"]


def _stage_info(event) -> Optional[dict]:
    """Return the ``"Stage Info"`` dict of an event, or None if malformed."""
    if not isinstance(event, dict):
        return None
    info = event.get("Stage Info")
    return info if isinstance(info, dict) else None


def _as_int(value) -> Optional[int]:
    """Parse an int from int/float/numeric-str; None for anything else.

    Booleans and non-finite floats are rejected; integral floats and
    numeric strings (``"3"``) are accepted (floats truncate toward zero).
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) else None
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def _as_float(value) -> Optional[float]:
    """Parse a finite float from int/float/numeric-str; None otherwise."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        result = float(value)
        return result if math.isfinite(result) else None
    if isinstance(value, str):
        try:
            result = float(value.strip())
        except ValueError:
            return None
        return result if math.isfinite(result) else None
    return None


class SparkStageListenerHook:
    """Duck-typed Spark 3.5 ``SparkListener`` over plain event-log dicts.

    Parameters
    ----------
    profiler:
        Optional :class:`~scheduler.profiler.StageProfiler` to feed with
        observed stage ``(duration_s, energy_j)``.  Constructed internally
        when ``None``.  Exposed as ``self.profiler``.
    logger:
        Optional callback ``logger(row: dict) -> None`` invoked once per
        emitted row.  When ``None``, rows are only accumulated in
        ``self.rows``.
    source:
        Value for the row's ``source`` column (default ``"simulated"``).
    job_id:
        Default job id string used when neither the completed event nor the
        bookkept submission carries a ``"Job ID"``; final fallback is
        ``"unknown"``.
    power_w:
        Constant-power model for simulated stage energy:
        ``energy_j = duration_s * power_w`` (default 200.0 W).
    """

    def __init__(
        self,
        profiler: Optional[StageProfiler] = None,
        logger: Optional[Callable[[dict], None]] = None,
        source: str = "simulated",
        job_id: Optional[str] = None,
        power_w: float = 200.0,
    ) -> None:
        self.profiler = profiler if profiler is not None else StageProfiler()
        self._logger = logger
        self.source = str(source)
        self._job_id = str(job_id) if job_id is not None else None
        self._power_w = float(power_w)
        # Additive introspection surfaces (deterministic internal state).
        self.rows: list = []           # every emitted row, in emission order
        self.dropped_events: int = 0   # malformed events ignored so far
        self._pending: Dict[str, dict] = {}   # stage_id -> submission info
        self._task_cpu: Dict[str, float] = {}  # stage_id -> cpu seconds

    # -- SparkListener duck-typed surface -----------------------------------

    def onStageSubmitted(self, event: dict) -> None:
        """Bookkeep a stage submission.  Never emits, never feeds profiler.

        Required fields: ``Stage Info`` dict with int-coercible ``Stage ID``
        and finite non-negative ``Submission Time`` (ms epoch).  Everything
        else (``Num Tasks``, ``Attempt Number``, ``Job ID``, ``Stage Name``)
        is optional and defaults sensibly.  Malformed events are ignored.
        """
        info = _stage_info(event)
        if info is None:
            self.dropped_events += 1
            return
        stage_id = _as_int(info.get("Stage ID"))
        submission_ms = _as_float(info.get("Submission Time"))
        if stage_id is None or submission_ms is None or submission_ms < 0.0:
            self.dropped_events += 1
            return
        num_tasks = _as_int(info.get("Num Tasks"))
        attempt = _as_int(info.get("Attempt Number"))
        job_id = info.get("Job ID")
        self._pending[str(stage_id)] = {
            "submission_s": submission_ms / MS_PER_S,
            "num_tasks": 0 if num_tasks is None else num_tasks,
            "attempt": 0 if attempt is None else attempt,
            "job_id": None if job_id is None else str(job_id),
        }

    def onStageCompleted(self, event: dict) -> None:
        """Feed the profiler and emit one STAGE_ENERGY_COLUMNS-shaped row.

        Required fields: ``Stage Info`` dict with int-coercible ``Stage ID``
        and finite non-negative ``Completion Time`` (ms epoch).  Malformed
        events are ignored (counted in ``dropped_events``).

        Duration derivation (documented because the row key set is frozen):
        the completed event's own ``Submission Time`` wins, then the
        bookkept submission from :meth:`onStageSubmitted`, else ``0.0``;
        negative values are clamped to ``0.0``.  ``cpu_time_s`` prefers the
        event's own ``Task Metrics````Executor Cpu Time`` (ns -> s), else the
        accumulation from :meth:`onTaskEnd`, else ``0.0``.  ``energy_j`` is
        ``duration_s * power_w``.  After emitting, the stage's bookkeeping
        (pending submission and task-CPU accumulator) is cleaned up.
        """
        info = _stage_info(event)
        if info is None:
            self.dropped_events += 1
            return
        stage_id = _as_int(info.get("Stage ID"))
        completion_ms = _as_float(info.get("Completion Time"))
        if stage_id is None or completion_ms is None or completion_ms < 0.0:
            self.dropped_events += 1
            return

        key = str(stage_id)
        completion_s = completion_ms / MS_PER_S
        pending = self._pending.pop(key, None)

        # --- duration (s), ms-epoch aware, clamped at 0 --------------------
        submission_ms = _as_float(info.get("Submission Time"))
        if submission_ms is not None and submission_ms >= 0.0:
            duration_s = max(0.0, completion_s - submission_ms / MS_PER_S)
        elif pending is not None:
            duration_s = max(0.0, completion_s - pending["submission_s"])
        else:
            duration_s = 0.0

        # --- num_tasks / attempt / job_id resolution -----------------------
        num_tasks = _as_int(info.get("Num Tasks"))
        if num_tasks is None and pending is not None:
            num_tasks = pending["num_tasks"]
        attempt = _as_int(info.get("Attempt Number"))
        if attempt is None and pending is not None:
            attempt = pending["attempt"]
        job_id = info.get("Job ID")
        if job_id is None and pending is not None:
            job_id = pending["job_id"]
        if job_id is None:
            job_id = self._job_id
        job_id = "unknown" if job_id is None else str(job_id)

        # --- aggregated task CPU time (s) ----------------------------------
        task_cpu = self._task_cpu.pop(key, 0.0)
        metrics = event.get("Task Metrics")
        if isinstance(metrics, dict):
            cpu_ns = _as_float(metrics.get("Executor Cpu Time"))
            if cpu_ns is not None and cpu_ns >= 0.0:
                task_cpu = cpu_ns / NS_PER_S

        # --- energy model, profiler feed, row emission ---------------------
        energy_j = duration_s * self._power_w
        self.profiler.record(key, duration_s, energy_j)

        row = {
            "timestamp_epoch": completion_s,
            "job_id": job_id,
            "stage_id": key,
            "attempt": int(attempt) if attempt is not None else 0,
            "duration_s": float(duration_s),
            "energy_j": float(energy_j),
            "cpu_time_s": float(task_cpu),
            "num_tasks": int(num_tasks) if num_tasks is not None else 0,
            "source": self.source,
        }
        self.rows.append(row)
        if self._logger is not None:
            self._logger(row)

    def onTaskEnd(self, event: dict) -> None:
        """Accumulate per-stage task CPU time.  Never emits, never raises.

        Required field: int-coercible ``Stage ID`` (top level per the
        contract; a nested ``"Task Info"`` dict is also tolerated for real
        Spark event logs).  Optional ``Task Metrics````Executor Cpu Time``
        (ns) is accumulated per stage for a later completion.  ``Task ID``,
        ``Launch Time``, ``Finish Time`` and ``Result Tasks`` are tolerated
        but unused.  Malformed events are ignored.
        """
        if not isinstance(event, dict):
            self.dropped_events += 1
            return
        stage_id = _as_int(event.get("Stage ID"))
        if stage_id is None:
            task_info = event.get("Task Info")
            if isinstance(task_info, dict):
                stage_id = _as_int(task_info.get("Stage ID"))
        if stage_id is None:
            self.dropped_events += 1
            return
        metrics = event.get("Task Metrics")
        if isinstance(metrics, dict):
            cpu_ns = _as_float(metrics.get("Executor Cpu Time"))
            if cpu_ns is not None and cpu_ns >= 0.0:
                key = str(stage_id)
                self._task_cpu[key] = self._task_cpu.get(key, 0.0) + cpu_ns / NS_PER_S