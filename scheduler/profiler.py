"""BD-01 Lane A — per-stage runtime/energy profiler.

Implements ``scheduler.profiler.StageProfiler`` exactly per the frozen
contract in ``contracts/interfaces.py`` section 3::

    class StageProfiler:
        record(stage_id: str, duration_s: float, energy_j: float) -> None
        estimate(stage_id: str) -> Tuple[float, float]  # (duration_s, energy_j)
        reset() -> None

Semantics (frozen):

* ``record`` stores the observation as the new *last observed* value for the
  stage (last-value-wins; no averaging).
* ``estimate`` returns the last observed ``(duration_s, energy_j)`` for the
  stage.  If the stage was never observed, it falls back to the ``StageSpec``
  prior supplied at construction time (``est_duration_s`` and, when set,
  ``energy_j``; a prior without ``energy_j`` derives energy from the default
  200 W power model).  With no prior at all the default
  ``(60.0, 12000.0)`` = 60 s * 200 W is returned.
* ``reset`` clears the observation history only; priors are kept.

The class is deterministic and side-effect free apart from its internal
state; it never touches the filesystem, network, or Spark.  ``pyspark`` is
NOT imported.
"""
from __future__ import annotations

from typing import Dict, Mapping, Optional, Tuple

from contracts.interfaces import StageSpec

# Default power model used for the no-prior fallback and for priors that
# carry no measured energy: 60 s * 200 W = 12 000 J.
DEFAULT_POWER_W = 200.0
DEFAULT_DURATION_S = 60.0
DEFAULT_ENERGY_J = DEFAULT_DURATION_S * DEFAULT_POWER_W  # 12000.0


class StageProfiler:
    """Records observed per-stage ``(duration_s, energy_j)`` and estimates.

    Parameters
    ----------
    priors:
        Optional mapping ``stage_id -> StageSpec`` of prior expectations
        (e.g. parsed from a job DAG).  The mapping is copied at construction;
        later mutations of the caller's mapping do not affect the profiler.
    """

    def __init__(self, priors: Optional[Mapping[str, StageSpec]] = None) -> None:
        self._priors: Dict[str, StageSpec] = dict(priors) if priors else {}
        self._last: Dict[str, Tuple[float, float]] = {}

    # -- contract API -------------------------------------------------------

    def record(self, stage_id: str, duration_s: float, energy_j: float) -> None:
        """Store ``(duration_s, energy_j)`` as the last observed value.

        The stage id is coerced with ``str()`` so int Spark stage ids and
        string stage ids address the same slot.  Values are coerced to
        ``float``; no range validation is performed (the listener hook is
        responsible for sanitising event data before calling ``record``).
        """
        self._last[str(stage_id)] = (float(duration_s), float(energy_j))

    def estimate(self, stage_id: str) -> Tuple[float, float]:
        """Return ``(duration_s, energy_j)`` for *stage_id*.

        Last observed value wins; otherwise the ``StageSpec`` prior;
        otherwise the default ``(60.0, 12000.0)``.  Pure read: calling
        ``estimate`` never mutates profiler state.
        """
        key = str(stage_id)
        observed = self._last.get(key)
        if observed is not None:
            return observed
        prior = self._priors.get(key)
        if prior is not None:
            duration_s = float(prior.est_duration_s)
            if prior.energy_j is not None:
                return (duration_s, float(prior.energy_j))
            # Prior exists but carries no measured energy: derive it from the
            # default power model so the estimate stays deterministic.
            return (duration_s, duration_s * DEFAULT_POWER_W)
        return (DEFAULT_DURATION_S, DEFAULT_ENERGY_J)

    def reset(self) -> None:
        """Clear all observations.  Priors supplied at construction remain."""
        self._last.clear()

    # -- read-only introspection (additive, not part of the frozen surface) -

    def is_observed(self, stage_id: str) -> bool:
        """True iff ``record`` has been called for *stage_id* since reset."""
        return str(stage_id) in self._last

    def observed_stages(self) -> list:
        """Sorted list of stage ids observed since the last ``reset``."""
        return sorted(self._last)