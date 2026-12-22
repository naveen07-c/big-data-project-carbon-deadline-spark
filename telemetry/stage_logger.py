"""BD-01 telemetry: atomic CSV logger for per-stage energy rows.

Writes rows in the contract ``STAGE_ENERGY_COLUMNS`` order (see
contracts/interfaces.py sections 2 and 3). Callers supply a row dict keyed by
STAGE_ENERGY_COLUMNS minus ``"source"``; this logger injects its own
``source`` column internally.

The CSV file (and its header) is created on the first write and appended to
thereafter. Each write rewrites the full contents into a temp file in the
same directory and atomically ``os.replace``s it over the target, so a single
writer never exposes a partially written CSV to readers.
"""
from __future__ import annotations

import csv
import os
import tempfile
from typing import List

from contracts.interfaces import STAGE_ENERGY_COLUMNS

# Keys the caller must supply (contract: STAGE_ENERGY_COLUMNS minus "source").
_ROW_KEYS: List[str] = [c for c in STAGE_ENERGY_COLUMNS if c != "source"]


class StageCsvLogger:
    """Append-only, atomic-enough CSV logger for STAGE_ENERGY_COLUMNS rows.

    Args:
        path:   CSV file to write (parent directories are created if needed).
        source: value for the internally injected ``source`` column
                (e.g. "rapl", "kepler", "simulated").
    """

    def __init__(self, path: str, source: str = "rapl"):
        self.path = os.fspath(path)
        self.source = str(source)

    def log_stage(self, row: dict) -> None:
        """Append one stage row to the CSV (creating file + header if needed).

        ``row`` keys must equal STAGE_ENERGY_COLUMNS minus "source" exactly;
        anything else raises ValueError. The caller's dict is never mutated
        and the ``source`` column is added internally.
        """
        if not isinstance(row, dict):
            raise ValueError(f"row must be a dict, got {type(row).__name__}")
        given = set(row)
        expected = set(_ROW_KEYS)
        missing = sorted(expected - given)
        extra = sorted(given - expected)
        if missing or extra:
            problems = []
            if missing:
                problems.append(f"missing key(s) {missing}")
            if extra:
                problems.append(f"unexpected key(s) {extra}")
            raise ValueError(
                "row keys must equal STAGE_ENERGY_COLUMNS minus 'source' "
                f"({'; '.join(problems)}); got {sorted(given)!r}"
            )

        # Contract column order, with the logger-owned "source" appended.
        full_row = [row[k] for k in _ROW_KEYS] + [self.source]

        parent = os.path.dirname(os.path.abspath(self.path)) or "."
        os.makedirs(parent, exist_ok=True)

        existing: List[list] = []
        if os.path.isfile(self.path):
            with open(self.path, "r", newline="", encoding="utf-8") as fh:
                existing = list(csv.reader(fh))
        prior_rows = existing[1:] if existing else []  # drop any prior header

        tmp_fd, tmp_path = tempfile.mkstemp(
            prefix=os.path.basename(self.path) + ".tmp-",
            suffix=".csv",
            dir=parent,
        )
        replaced = False
        try:
            with os.fdopen(tmp_fd, "w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(STAGE_ENERGY_COLUMNS)
                for prev in prior_rows:
                    writer.writerow(prev)
                writer.writerow(full_row)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, self.path)
            replaced = True
        finally:
            if not replaced:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
