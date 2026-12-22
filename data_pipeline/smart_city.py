"""Smart-city CSV preprocessing (Lane B, BD-01).

Implements ``data_pipeline.smart_city.preprocess_smart_city_csv`` per
contracts/interfaces.py section 3: accepts CSVs with columns
``{timestamp_epoch|timestamp, zone?, traffic_flow?, air_quality?, ...}``,
normalizes timestamps to epoch-seconds floats, drops malformed rows,
lowercases/strips keys, and returns row dicts sorted by epoch. Unknown
columns pass through unchanged (values are not rewritten).
"""
from __future__ import annotations

import csv
import math
from datetime import datetime, timezone
from typing import Dict, List, Optional

# Canonical output key holding the normalized epoch-seconds float.
EPOCH_KEY = "timestamp_epoch"

# Accepted timestamp column names (checked in this order; first parseable
# value wins). Matched case-insensitively after stripping.
_TS_KEYS = ("timestamp_epoch", "timestamp")


def _to_finite_float(raw: Optional[object]) -> Optional[float]:
    """Parse a cell into a finite float; None for blank/unparseable/non-finite."""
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


def _parse_epoch(raw: Optional[object]) -> Optional[float]:
    """Parse a timestamp cell to epoch seconds (float).

    Accepts epoch seconds (int/float/numeric string) or ISO-8601 strings
    (naive timestamps are interpreted as UTC; offsets and a trailing "Z"
    are honored). Returns None when unparseable.
    """
    val = _to_finite_float(raw)
    if val is not None:
        return val
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def preprocess_smart_city_csv(path: str) -> List[dict]:
    """Preprocess a smart-city CSV into normalized row dicts.

    * Header keys are lowercased/stripped; values pass through unchanged.
    * Timestamps are normalized to epoch-seconds floats under the key
      ``"timestamp_epoch"`` (source column may be ``timestamp_epoch`` or
      ``timestamp``; the former is preferred when both parse).
    * Rows whose timestamp cannot be parsed are dropped.
    * Result is sorted by ``timestamp_epoch`` ascending (stable for ties).

    Returns an empty list when the file is empty or has no valid rows.
    """
    with open(path, newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames is None:
            return []
        raw_rows = list(reader)

    out: List[dict] = []
    for raw in raw_rows:
        # Normalize keys (lowercase + strip); unknown columns pass through.
        row: Dict[str, object] = {}
        for key, value in raw.items():
            if key is None:
                continue
            row[key.strip().lower()] = value

        epoch: Optional[float] = None
        for key in _TS_KEYS:
            if key in row:
                parsed = _parse_epoch(row.pop(key))
                if epoch is None and parsed is not None:
                    epoch = parsed
        if epoch is None:
            continue  # malformed row: no parseable timestamp
        row[EPOCH_KEY] = epoch
        out.append(row)

    out.sort(key=lambda r: r[EPOCH_KEY])
    return out
