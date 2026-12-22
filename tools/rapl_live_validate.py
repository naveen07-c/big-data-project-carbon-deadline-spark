#!/usr/bin/env python3
"""BD-01 RAPL live validation — exercise telemetry.rapl_reader against real sysfs.

The unit tests (tests/lane_b/test_rapl_reader.py, 20 tests) cover the reader
logic on a mock sysfs tree. This tool validates the same code path on REAL
hardware counters: domain discovery, raw reads, wraparound-aware deltas via
max_energy_range_uj, and power_w math over a measured interval with built-in
CPU load so the counter delta is guaranteed non-zero.

energy_uj is mode 0400 root:root on most Linux hosts, so live reads need
root. Run manually (the agent cannot and must not sudo with a piped
password):

    sudo -E /usr/bin/python3 tools/rapl_live_validate.py [--seconds 5]

Exit codes:
  0  live validation PASSED
  2  permission denied on energy_uj (run the sudo one-liner above)
  3  no RAPL domains found under base_dir
  4  counters stuck or implausible power (hardware/driver issue)
"""
from __future__ import annotations

import argparse
import os
import sys
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from telemetry.rapl_reader import RaplReader  # noqa: E402

# Plausibility bounds for a server-class machine (watts, averaged).
POWER_MIN_W = 0.2
POWER_MAX_W = 400.0


def _spin_load(seconds: float) -> None:
    """Pure-Python busy loop to guarantee measurable energy delta."""
    end = time.time() + seconds
    x = 1
    while time.time() < end:
        for _ in range(10000):
            x = (x * 1103515245 + 12345) & 0x7FFFFFFF


def _domain_label(base_dir: str, domain: str) -> str:
    """Best-effort human label from the sysfs 'name' file (world-readable)."""
    try:
        with open(os.path.join(base_dir, domain, "name"), encoding="ascii",
                  errors="replace") as fh:
            return fh.read().strip() or domain
    except OSError:
        return domain


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--seconds", type=float, default=5.0,
                    help="measurement interval with CPU load (default 5)")
    ap.add_argument("--base-dir", default="/sys/class/powercap")
    ap.add_argument("--domain", default=None,
                    help="restrict to one domain (default: all discovered)")
    args = ap.parse_args()

    reader = RaplReader(base_dir=args.base_dir)

    # Step 1: domain discovery (works unprivileged).
    try:
        domains = reader.domains()
    except FileNotFoundError as exc:
        print(f"FAIL: {exc}")
        return 3
    if args.domain:
        domains = [d for d in domains if d == args.domain]
    if not domains:
        print(f"FAIL: no RAPL domains under {args.base_dir!r}")
        return 3
    print(f"discovered {len(domains)} domain(s): {', '.join(domains)}")
    for d in domains:
        print(f"  {d}  [{_domain_label(args.base_dir, d)}]")

    # Step 2: permission probe on the raw counter (0400 root:root typically).
    try:
        reader.read_energy_uj(domains[0])
    except PermissionError as exc:
        print(f"\nPERMISSION DENIED reading energy_uj: {exc}")
        print("energy_uj is root-only (0400) on this host. Run live validation with:")
        print(f"\n    sudo -E {sys.executable} {os.path.abspath(__file__)} "
              f"--seconds {args.seconds:g}\n")
        return 2

    # Step 3: baseline snapshot, loaded interval, delta + power via the module.
    print(f"\nmeasuring over {args.seconds:g}s (CPU load active) ...")
    start = {d: reader.read_energy_uj(d) for d in domains}
    t0 = time.time()
    _spin_load(args.seconds)
    elapsed = time.time() - t0

    rc = 0
    print(f"\n{'domain':<18} {'delta_uj':>14} {'power_w':>9}  verdict")
    for d in domains:
        current = reader.read_energy_uj(d)
        max_range = reader._read_counter_file(d, "max_energy_range_uj")  # noqa: SLF001
        delta_uj = reader.energy_uj_since(start[d], d)
        wrapped = current < start[d]
        power_w = delta_uj / 1e6 / elapsed
        label = _domain_label(args.base_dir, d)
        if delta_uj == 0:
            verdict = "STUCK counter (delta 0 under load)"
            rc = 4
        elif power_w > POWER_MAX_W:
            verdict = f"implausible power (>{POWER_MAX_W:g} W)"
            rc = 4
        elif label == "uncore":
            # Uncore (rings/LLC/IO) legitimately goes near-idle under
            # compute-only load — it activates on memory/IO-heavy stages.
            # A low floor would mislabel normal physics as a hardware fault.
            verdict = (f"idle (OK — uncore near-idle under compute-only load, "
                       f"{power_w:.2f} W)" if power_w < POWER_MIN_W else "OK")
        elif power_w < POWER_MIN_W:
            verdict = f"implausible power (<{POWER_MIN_W:g} W)"
            rc = 4
        else:
            verdict = "OK"
        wrap_note = f" [wrapped at max_energy_range_uj={max_range}]" if wrapped else ""
        print(f"{d:<18} {delta_uj:>14} {power_w:>9.2f}  {verdict}{wrap_note}")

    # Step 4: cross-check the module's own power_w() helper on one domain
    # (second call returns delta/elapsed since the baseline call above).
    probe = domains[0]
    reader.power_w(probe, 0.001)          # baseline-only call -> 0.0
    time.sleep(0.5)
    p2 = reader.power_w(probe, 0.5)
    print(f"\npower_w() cross-check on {probe}: {p2:.2f} W over 0.5 s "
          f"({'consistent' if 0 < p2 < POWER_MAX_W else 'SUSPECT'})")
    if not (0 < p2 < POWER_MAX_W):
        rc = 4

    if rc == 0:
        print("\nPASS: live RAPL validation succeeded — reader logic verified "
              "against real hardware counters.")
    else:
        print("\nFAIL: see verdicts above (exit 4 = hardware/driver issue).")
    return rc


if __name__ == "__main__":
    sys.exit(main())
