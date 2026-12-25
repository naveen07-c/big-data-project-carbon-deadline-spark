#!/usr/bin/env python3
"""Privileged RAPL sampler (run via pkexec/sudo; the Spark experiment stays unprivileged).

energy_uj sysfs counters are root-only (0400), and Spark-as-root fails on this
Java/Hadoop combination, so privilege is split: this logger appends
``epoch_ns package_uj core_uj`` every 0.25 s to an output file until a stop file
appears; scripts/live_experiment.py (BD01_RAPL_LOG=<path>) integrates the counter
over job windows. Usage:
  pkexec /usr/bin/python3 scripts/rapl_logger.py /tmp/rapl_samples.log /tmp/rapl_stop 900
"""
import os
import sys
import time

PKG = "/sys/class/powercap/intel-rapl:0/energy_uj"
CORE = "/sys/class/powercap/intel-rapl:0:0/energy_uj"


def main():
    out_path, stop_path = sys.argv[1], sys.argv[2]
    max_s = float(sys.argv[3]) if len(sys.argv) > 3 else 900.0
    deadline = time.time() + max_s
    with open(out_path, "w") as fh:
        while time.time() < deadline and not os.path.exists(stop_path):
            try:
                with open(PKG) as f:
                    pkg = f.read().strip()
                with open(CORE) as f:
                    core = f.read().strip()
                fh.write(f"{time.time_ns()} {pkg} {core}\n")
                fh.flush()
            except OSError:
                pass
            time.sleep(0.25)


if __name__ == "__main__":
    main()
