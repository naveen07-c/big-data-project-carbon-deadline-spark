"""BD-01 telemetry: RAPL (Running Average Power Limit) energy counter reader.

Reads Intel RAPL energy counters from the Linux sysfs powercap interface
(``<base_dir>/intel-rapl:*/energy_uj``). All sysfs access goes through an
injectable ``base_dir`` path resolver, so unit tests can point the reader at
a mock tree (e.g. pytest's ``tmp_path``). Nothing is read from the real
``/sys`` at import time or at construction time.

Units: sysfs energy counters are microjoules (``energy_uj``); :meth:`power_w`
converts to watts (J/s). RAPL counters are cumulative and may wrap at
``max_energy_range_uj``; :meth:`energy_uj_since` handles the wraparound.

Contract: contracts/interfaces.py section 3 (telemetry.rapl_reader) —
signatures are FROZEN.
"""
from __future__ import annotations

import os
import re
from typing import Dict, List, Optional

# RAPL domain directory names look like "intel-rapl:0", "intel-rapl:0:0"
# (subdomains such as core/dram/uncore), etc. Sibling entries like
# "intel-rapl-mmio:0" or "acpi_thermal" are not RAPL energy domains.
_DOMAIN_RE = re.compile(r"^intel-rapl:\d+(?::\d+)*$")

_UJ_PER_J = 1_000_000.0  # microjoules per joule

DEFAULT_BASE_DIR = "/sys/class/powercap"


def _wrap_delta_uj(start_uj: int, current_uj: int, max_range_uj: int) -> int:
    """Wraparound-aware counter delta.

    If the counter reset (``current_uj < start_uj``), assume it wrapped at
    ``max_range_uj`` and add the range back: ``current + max_range - start``.
    """
    if current_uj >= start_uj:
        return current_uj - start_uj
    return current_uj + max_range_uj - start_uj


class RaplReader:
    """Wraparound-aware reader for Intel RAPL sysfs energy counters.

    Args:
        base_dir: powercap root to resolve domains against. Injectable so
            tests can use a mock tree under ``tmp_path``; defaults to the
            real ``/sys/class/powercap``. No filesystem access happens in
            ``__init__``.
    """

    def __init__(self, base_dir: str = DEFAULT_BASE_DIR):
        self.base_dir = os.fspath(base_dir)
        # Baseline energy_uj samples per domain, established lazily by the
        # first power_w() call for that domain.
        self._last_energy_uj: Dict[str, int] = {}

    # ------------------------------------------------------------------
    # Path resolution / counter-file helpers (the injectable resolver)
    # ------------------------------------------------------------------

    def _domain_dir(self, domain: str) -> str:
        if not isinstance(domain, str) or not domain:
            raise ValueError(f"domain must be a non-empty string, got {domain!r}")
        return os.path.join(self.base_dir, domain)

    def _require_domain_dir(self, domain: str) -> str:
        path = self._domain_dir(domain)
        if not os.path.isdir(path):
            raise FileNotFoundError(
                f"RAPL domain {domain!r} not found under {self.base_dir!r} "
                f"(expected directory {path})"
            )
        return path

    def _read_counter_file(self, domain: str, filename: str) -> int:
        """Read one integer counter file inside a domain directory."""
        path = os.path.join(self._require_domain_dir(domain), filename)
        if not os.path.isfile(path):
            raise FileNotFoundError(
                f"RAPL counter file missing for domain {domain!r}: {path}"
            )
        with open(path, "r", encoding="ascii", errors="replace") as fh:
            raw = fh.read().strip()
        try:
            return int(raw)
        except ValueError:
            raise ValueError(
                f"RAPL counter {filename!r} in domain {domain!r} is not an "
                f"integer: {raw!r}"
            ) from None

    @staticmethod
    def _validate_max_range(max_range_uj: int) -> int:
        if not isinstance(max_range_uj, int) or max_range_uj <= 0:
            raise ValueError(
                f"max_range_uj must be a positive integer, got {max_range_uj!r}"
            )
        return max_range_uj

    # ------------------------------------------------------------------
    # Public API (signatures frozen per contracts/interfaces.py section 3)
    # ------------------------------------------------------------------

    def domains(self) -> List[str]:
        """List RAPL domain names under ``base_dir``, sorted ascending.

        Includes subdomains (e.g. ``["intel-rapl:0", "intel-rapl:0:0",
        "intel-rapl:0:1"]``); non-RAPL entries are ignored. Raises
        FileNotFoundError when ``base_dir`` itself does not exist.
        """
        if not os.path.isdir(self.base_dir):
            raise FileNotFoundError(f"RAPL base_dir not found: {self.base_dir!r}")
        found = [
            entry
            for entry in os.listdir(self.base_dir)
            if _DOMAIN_RE.match(entry)
            and os.path.isdir(os.path.join(self.base_dir, entry))
        ]
        return sorted(found)

    def read_energy_uj(self, domain: str) -> int:
        """Raw cumulative ``energy_uj`` counter for ``domain`` (may have wrapped).

        Raises FileNotFoundError for a missing domain directory or counter
        file; ValueError when the counter file does not hold an integer.
        """
        return self._read_counter_file(domain, "energy_uj")

    def energy_uj_since(self, start_uj: int, domain: str,
                        max_range_uj: Optional[int] = None) -> int:
        """Wraparound-aware delta since ``start_uj`` microjoules.

        Reads the current counter via :meth:`read_energy_uj`. When
        ``max_range_uj`` is None it is read from
        ``<base_dir>/<domain>/max_energy_range_uj``; an explicitly passed
        value overrides the file. If the current value is below ``start_uj``
        (counter reset/wrap), ``max_range_uj`` is added back.
        """
        current_uj = self.read_energy_uj(domain)
        if max_range_uj is None:
            max_range_uj = self._read_counter_file(domain, "max_energy_range_uj")
        max_range_uj = self._validate_max_range(max_range_uj)
        return _wrap_delta_uj(start_uj, current_uj, max_range_uj)

    def power_w(self, domain: str, elapsed_s: float) -> float:
        """Average power in watts over ``elapsed_s`` since the previous call.

        Uses the wraparound-aware delta helpers (uJ -> J via 1e6, then /s).
        The first call for a domain only records the baseline and returns
        0.0; each subsequent call returns ``deltaE / elapsed_s`` and refreshes
        the per-domain baseline. Raises ValueError for non-positive or
        non-numeric ``elapsed_s``; FileNotFoundError for missing domain or
        counter files (including ``max_energy_range_uj`` on delta calls).
        """
        try:
            elapsed = float(elapsed_s)
        except (TypeError, ValueError):
            raise ValueError(
                f"elapsed_s must be a positive number, got {elapsed_s!r}"
            ) from None
        if not elapsed > 0:  # also rejects NaN
            raise ValueError(f"elapsed_s must be > 0, got {elapsed_s!r}")

        current_uj = self.read_energy_uj(domain)
        start_uj = self._last_energy_uj.get(domain)
        self._last_energy_uj[domain] = current_uj
        if start_uj is None:
            return 0.0  # baseline-only call

        max_range_uj = self._read_counter_file(domain, "max_energy_range_uj")
        max_range_uj = self._validate_max_range(max_range_uj)
        delta_uj = _wrap_delta_uj(start_uj, current_uj, max_range_uj)
        return delta_uj / _UJ_PER_J / elapsed
