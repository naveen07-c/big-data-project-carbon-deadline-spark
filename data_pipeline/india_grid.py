"""Grid carbon-intensity trace loading + synthetic generation (Lane B, BD-01).

Implements ``data_pipeline.india_grid`` per contracts/interfaces.py section 3:

* ``load_clean_trace(path)`` — reads a CSV with ``CARBON_TRACE_COLUMNS``
  (mapped by header name; extra columns ignored, order may differ), cleans it
  and returns a ``CarbonIntensityTrace`` satisfying the trace invariants
  (sorted ascending epochs, no duplicate epochs, ``ci_at`` interpolation /
  clamping, ``resolution_s`` median gap).
* ``make_synthetic_trace(...)`` — deterministic daily sinusoid pattern for
  tests/demos, also satisfying the trace invariants.

Units: epoch UTC seconds; carbon intensity in gCO2/kWh.
"""
from __future__ import annotations

import csv
import math
from typing import Dict, List, Optional

from contracts.interfaces import (
    CARBON_TRACE_COLUMNS,
    CarbonIntensityPoint,
    CarbonIntensityTrace,
)

# Canonical column names (contracts section 2). Matched case-insensitively
# after stripping surrounding whitespace.
_TS_COL = "timestamp_epoch"
_ZONE_COL = "zone"
_CI_COL = "carbon_intensity_gco2_per_kwh"
_SOURCE_COL = "source"

DEFAULT_ZONE = "IN"
DEFAULT_SOURCE = "csv"

_SECONDS_PER_DAY = 86400.0


def _to_finite_float(raw: Optional[str]) -> Optional[float]:
    """Parse a CSV cell into a finite float.

    Returns None for None/blank/unparseable/non-finite values.
    """
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        val = float(text)
    except ValueError:
        return None
    if not math.isfinite(val):
        return None
    return val


def _first_nonempty(row: Dict[str, str], col: Optional[str]) -> Optional[str]:
    """Return the stripped, non-empty value of ``col`` in ``row`` or None."""
    if col is None:
        return None
    val = row.get(col)
    if val is None:
        return None
    text = str(val).strip()
    return text or None


def load_clean_trace(path: str) -> CarbonIntensityTrace:
    """Load and clean a carbon-intensity trace CSV.

    Column mapping is by header name (``CARBON_TRACE_COLUMNS``); extra columns
    are ignored and column order may differ. Rows are dropped when:

    * the timestamp is missing/unparseable/non-finite;
    * the carbon intensity is missing, non-finite or negative;
    * the epoch duplicates an earlier (kept) row's epoch.

    Remaining rows are sorted by epoch ascending. ``source`` comes from the
    file's ``source`` column (first non-empty value) or ``"csv"``; ``zone``
    comes from the file's ``zone`` column (first non-empty value) or
    ``"IN"``.

    Raises:
        ValueError: if the file has no header, lacks the required
            timestamp/CI columns, or yields zero valid rows after cleaning.
    """
    with open(path, newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames is None:
            raise ValueError(f"carbon trace CSV has no header row: {path}")
        # Map canonical column name -> actual header (case-insensitive, stripped).
        header_map: Dict[str, str] = {}
        for name in reader.fieldnames:
            if name is None:
                continue
            key = name.strip().lower()
            if key in CARBON_TRACE_COLUMNS:
                header_map[key] = name
        rows = list(reader)

    ts_col = header_map.get(_TS_COL)
    ci_col = header_map.get(_CI_COL)
    zone_col = header_map.get(_ZONE_COL)
    source_col = header_map.get(_SOURCE_COL)
    if ts_col is None or ci_col is None:
        raise ValueError(
            f"carbon trace CSV {path} is missing required column(s): "
            f"{_TS_COL!r} and/or {_CI_COL!r} "
            f"(expected one of {CARBON_TRACE_COLUMNS})"
        )

    points: List[CarbonIntensityPoint] = []
    seen_epochs = set()
    zone: Optional[str] = None
    source: Optional[str] = None

    for row in rows:
        epoch_s = _to_finite_float(row.get(ts_col))
        ci = _to_finite_float(row.get(ci_col))
        if epoch_s is None or ci is None or ci < 0.0:
            continue  # unparseable/non-finite timestamp or bad CI
        if epoch_s in seen_epochs:
            continue  # duplicate epoch: keep the first occurrence
        seen_epochs.add(epoch_s)
        points.append(CarbonIntensityPoint(epoch_s=epoch_s, ci_gco2_per_kwh=ci))
        if zone is None:
            zone = _first_nonempty(row, zone_col)
        if source is None:
            source = _first_nonempty(row, source_col)

    if not points:
        raise ValueError(f"no valid carbon-intensity rows in {path}")

    points.sort(key=lambda p: p.epoch_s)
    return CarbonIntensityTrace(
        zone=zone or DEFAULT_ZONE,
        points=points,
        source=source or DEFAULT_SOURCE,
    )


def make_synthetic_trace(
    start_epoch: float,
    hours: float,
    resolution_s: float = 900.0,
    base_ci: float = 400.0,
    amplitude: float = 150.0,
    zone: str = "IN",
) -> CarbonIntensityTrace:
    """Deterministic synthetic daily carbon-intensity trace.

    Pattern: ``ci(t) = base_ci + amplitude * sin(2*pi*(t/86400) - pi/2)``
    (minimum at local-agnostic t=0 mod 24h, maximum 12h later). Samples every
    ``resolution_s`` over ``[start_epoch, start_epoch + hours*3600]``.

    Raises:
        ValueError: if ``hours`` or ``resolution_s`` is not positive.
    """
    if hours <= 0:
        raise ValueError("hours must be positive")
    if resolution_s <= 0:
        raise ValueError("resolution_s must be positive")

    span_s = hours * 3600.0
    n_steps = int(span_s // resolution_s)
    points: List[CarbonIntensityPoint] = []
    for i in range(n_steps + 1):
        t = start_epoch + i * resolution_s
        ci = base_ci + amplitude * math.sin(
            2.0 * math.pi * (t / _SECONDS_PER_DAY) - math.pi / 2.0
        )
        points.append(CarbonIntensityPoint(epoch_s=t, ci_gco2_per_kwh=ci))
    return CarbonIntensityTrace(zone=zone, points=points, source="synthetic")
