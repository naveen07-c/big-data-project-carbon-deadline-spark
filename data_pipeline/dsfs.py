"""DSFS-style energy segregation (Lane B, BD-01).

Implements ``data_pipeline.dsfs.segregate`` per contracts/interfaces.py
section 3: a DSFS-style split (Ishak et al. 2024) of rows into "hot"
(energy_j >= threshold) and "cold" (below threshold) lists, preserving
stable order. Rows missing ``energy_j`` are treated as 0.0 J (cold).
"""
from __future__ import annotations

import math
from typing import List, Tuple

ENERGY_KEY = "energy_j"


def _energy_j(row: dict) -> float:
    """Extract a row's energy in joules.

    Missing keys, None, blank, unparseable and non-finite values are all
    treated as 0.0 J. Numeric strings (e.g. CSV-derived "250.0") are
    coerced to float.
    """
    raw = row.get(ENERGY_KEY)
    if raw is None:
        return 0.0
    if isinstance(raw, bool):  # bool is an int subclass; not a meaningful energy
        return 0.0
    if isinstance(raw, (int, float)):
        val = float(raw)
    else:
        try:
            val = float(str(raw).strip())
        except ValueError:
            return 0.0
    if not math.isfinite(val):
        return 0.0
    return val


def segregate(
    rows: List[dict], energy_threshold_j: float
) -> Tuple[List[dict], List[dict]]:
    """Split ``rows`` into (hot, cold) by an energy threshold.

    ``energy_j >= energy_threshold_j`` -> hot; otherwise cold. Original
    relative order is preserved within both output lists. Rows missing
    ``energy_j`` are treated as 0.0 J (cold). Input rows are not mutated;
    the output lists reference the same dict objects.
    """
    hot: List[dict] = []
    cold: List[dict] = []
    for row in rows:
        if _energy_j(row) >= energy_threshold_j:
            hot.append(row)
        else:
            cold.append(row)
    return hot, cold
