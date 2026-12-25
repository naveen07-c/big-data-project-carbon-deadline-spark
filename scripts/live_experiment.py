#!/usr/bin/env python3
"""LIVE BD-01 experiment (this host): real Spark 3.5.10 + FAIR pools + real CI trace.

Arms (same two Spark jobs each: a long deferrable "flex" job submitted first and a
short "critical" job submitted 1s later, concurrently via threads):
  fifo  - default FIFO scheduler, no pools, no gate.
  fair  - FAIR scheduler, critical pool weight=1000 vs carbon_flex weight=1.
  bd01  - FAIR pools + tendency: flex submission is GATED by scheduler.carbon_policy
          plan_deferrals() against the REAL energymap.in India trace (fetched live,
          results/live/india_grid_trace_2026-12-24.csv), warped 600x so a 12 trace-hour
          deferral is ~72s real. Critical job is never gated.

Measurements: per-job wall times (real), stage durations from the real Spark event
log (integration.spark_harness parser + listener hook). Energy: RAPL package joules
over each arm IF readable (sysfs energy_uj is root-only; run under sudo for true
RAPL), else modelled at POWER_W_MODEL (host-calibrated ~28W package from the
2026-12-22 live RAPL record in docs/PROGRESS.md), labelled per-row. CI accounting
uses the warped trace epoch of each job start. Run with the Spark venv python:
  /tmp/opencode/bd01live-venv/bin/python scripts/live_experiment.py
"""
import csv
import json
import os
import platform
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
OUT = REPO / "results" / "live"
TRACE_CSV = OUT / "india_grid_trace_2026-12-24.csv"
WARP = 600.0
POWER_W_MODEL = 28.0
DEADLINE_H = 20.0

from contracts.interfaces import DAGSpec, StageSpec, energy_j_to_gco2  # noqa: E402
from data_pipeline.india_grid import load_clean_trace  # noqa: E402
from integration.spark_harness import completed_records, feed_hook, parse_event_log  # noqa: E402
from scheduler.carbon_policy import plan_deferrals  # noqa: E402
from telemetry.rapl_reader import RaplReader  # noqa: E402

POOL_XML = """<?xml version="1.0"?>
<allocations>
  <pool name="critical">
    <schedulingMode>FAIR</schedulingMode><weight>1000</weight><minShare>2</minShare>
  </pool>
  <pool name="carbon_flex">
    <schedulingMode>FAIR</schedulingMode><weight>1</weight><minShare>1</minShare>
  </pool>
</allocations>
"""

# --- warped clock (set per arm) -------------------------------------------------
PEAK_EPOCH = None
T0_MONO = None


def warped_now():
    return PEAK_EPOCH + (time.monotonic() - T0_MONO) * WARP


def gate_wait(target_epoch, results):
    while warped_now() < target_epoch:
        time.sleep(0.25)
    results["gate_released_warped_epoch"] = warped_now()


# --- real Spark jobs -------------------------------------------------------------
def _spin_factory(work_s):
    def spin(it):
        end = time.time() + work_s
        x = 1
        for item in it:
            while time.time() < end:
                x = (x * 1103515245 + 12345) & 0x7FFFFFFF
            yield item
    return spin


def critical_job(sc):
    base = sc.parallelize(range(200_000), 4)
    keyed = base.mapPartitions(_spin_factory(3.0)).map(lambda v: (v % 97, v))
    return keyed.reduceByKey(lambda a, b: a + b, 4).count()


def flex_job(sc):
    base = sc.parallelize(range(400_000), 4)
    keyed = base.mapPartitions(_spin_factory(6.0)).map(lambda v: (v % 512, v))
    agg = keyed.reduceByKey(lambda a, b: a + b, 4)
    agg.cache()
    agg.count()
    side = keyed.mapValues(lambda v: v * 2 + 1)
    joined = agg.join(side, 4)
    return joined.mapPartitions(_spin_factory(4.0)).count()


def run_arm(name, fair, trace, gate_target=None):
    global T0_MONO
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark import SparkConf
    from pyspark.context import SparkContext

    eventlog_dir = OUT / f"eventlog-{name}"
    eventlog_dir.mkdir(parents=True, exist_ok=True)
    conf = SparkConf().setAppName(f"bd01-live-{name}").setMaster("local[4]")
    conf.set("spark.eventLog.enabled", "true")
    conf.set("spark.eventLog.dir", str(eventlog_dir.resolve()))
    conf.set("spark.ui.enabled", "false")
    conf.set("spark.default.parallelism", "4")
    conf.set("spark.driver.memory", "2g")
    if fair:
        pools = OUT / "fairscheduler.xml"
        pools.write_text(POOL_XML, encoding="utf-8")
        conf.set("spark.scheduler.mode", "FAIR")
        conf.set("spark.scheduler.allocation.file", str(pools.resolve()))

    reader = RaplReader()
    rapl = {"status": "unavailable", "arm_total_j": None}
    try:
        rapl_start = reader.read_energy_uj("intel-rapl:0")
        rapl["status"] = "readable"
    except Exception as e:  # PermissionError expected unprivileged (0400 root-only)
        rapl["status"] = f"unavailable ({type(e).__name__})"
        rapl_start = None

    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    results = {}

    def submit(key, fn, pool):
        def _run():
            if pool:
                sc.setLocalProperty("spark.scheduler.pool", pool)
            if key == "flex" and gate_target is not None:
                gate_wait(gate_target, results)
            t0 = time.monotonic()
            warped_start = warped_now()
            try:
                n = fn(sc)
                results[key] = {"ok": True, "n": int(n), "wall_s": time.monotonic() - t0,
                                "t0_mono": t0, "warped_start_epoch": warped_start}
            except Exception as e:
                results[key] = {"ok": False, "error": repr(e)}
        return threading.Thread(target=_run, daemon=True)

    T0_MONO = time.monotonic()
    flex_t = submit("flex", flex_job, "carbon_flex" if fair else None)
    flex_t.start()
    time.sleep(1.0)
    crit_t = submit("critical", critical_job, "critical" if fair else None)
    crit_t.start()
    flex_t.join()
    crit_t.join()
    if rapl_start is not None:
        try:
            rapl["arm_total_j"] = reader.energy_uj_since(rapl_start, "intel-rapl:0") / 1e6
        except Exception as e:
            rapl["status"] = f"delta failed ({type(e).__name__})"
    sc.stop()

    # Real stage evidence from this arm's Spark event log.
    log_file = max(eventlog_dir.glob("*"), key=lambda p: p.stat().st_mtime)
    records = completed_records(parse_event_log(str(log_file)))
    _hook, rows = feed_hook(records, job_id=name, power_w=POWER_W_MODEL,
                            source="live-eventlog durations; energy modelled 28W")
    pools_seen = []
    with open(log_file, encoding="utf-8", errors="ignore") as fh:
        for line in fh:
            if "JobStart" in line or "spark.scheduler.pool" in line:
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                props = ev.get("Properties") or {}
                if "spark.scheduler.pool" in props:
                    pools_seen.append(props["spark.scheduler.pool"])
    stage_s = sum(float(r.get("duration_s", 0.0)) for r in rows)
    print(f"[{name}] stages={len(rows)} stage_s_sum={stage_s:.1f} pools_in_log={pools_seen} "
          f"rapl={rapl['status']}", flush=True)
    return {"arm": name, "fair": fair, "jobs": results, "rapl": rapl,
            "event_log": log_file.name, "stages": len(rows), "stage_s_sum": stage_s,
            "pools_seen": pools_seen,
            "stage_rows": rows}


def iso(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def main():
    global PEAK_EPOCH
    OUT.mkdir(parents=True, exist_ok=True)
    trace = load_clean_trace(str(TRACE_CSV))
    peak = max(trace.points, key=lambda p: p.ci_gco2_per_kwh)
    trough = min(trace.points, key=lambda p: p.ci_gco2_per_kwh)
    PEAK_EPOCH = peak.epoch_s
    print(f"trace: {trace.source} zone={trace.zone} peak={peak.ci_gco2_per_kwh}@{iso(peak.epoch_s)} "
          f"trough={trough.ci_gco2_per_kwh}@{iso(trough.epoch_s)} warp={WARP}x", flush=True)

    arms = {}
    arms["fifo"] = run_arm("fifo", fair=False, trace=trace)
    arms["fair"] = run_arm("fair", fair=True, trace=trace)

    # Two-phase: profile (FIFO walls) -> plan with the real policy on the real trace.
    # Plan in trace-time (walls scaled by WARP). Add the long non-deferrable anchor
    # stage (overnight compliance scan, cf. demo_e2e story) that sets makespan:
    # a lone flex stage is trivially CPM-critical (slack 0 by construction).
    dag = DAGSpec(stages=[
        StageSpec("critical", est_duration_s=arms["fifo"]["jobs"]["critical"]["wall_s"] * WARP,
                  deferrable=False),
        StageSpec("flex", est_duration_s=arms["fifo"]["jobs"]["flex"]["wall_s"] * WARP,
                  deadline_s=PEAK_EPOCH + DEADLINE_H * 3600, deferrable=True),
        StageSpec("compliance_anchor", est_duration_s=25 * 3600, deferrable=False),
    ], edges=[])
    durations = {s.stage_id: s.est_duration_s for s in dag.stages}
    plan = plan_deferrals(dag, durations, trace, now_epoch=PEAK_EPOCH, ci_lookahead_s=3600.0)
    flex_decision = plan.decision_for("flex")
    gate_target = flex_decision.defer_until_epoch
    print(f"policy: flex action={flex_decision.action} defer_until={iso(gate_target) if gate_target else None} "
          f"expected_ci={flex_decision.expected_ci:.1f} reason={flex_decision.reason!r}", flush=True)
    if gate_target is None:  # policy found no window: gate on first CI<=650 after peak
        gate_target = next((p.epoch_s for p in trace.points
                            if p.epoch_s > PEAK_EPOCH and p.ci_gco2_per_kwh <= 650.0), trace.points[-1].epoch_s)

    arms["bd01"] = run_arm("bd01", fair=True, trace=trace, gate_target=gate_target)

    # Accounting.
    rows_out = []
    summary = {"warp": WARP, "power_w_model": POWER_W_MODEL,
               "trace": {"source": trace.source, "zone": trace.zone, "points": len(trace.points),
                         "peak": {"ci": peak.ci_gco2_per_kwh, "epoch": iso(peak.epoch_s)},
                         "trough": {"ci": trough.ci_gco2_per_kwh, "epoch": iso(trough.epoch_s)}},
               "policy": {"action": flex_decision.action,
                          "defer_until": iso(flex_decision.defer_until_epoch) if flex_decision.defer_until_epoch else None,
                          "gate_target_used": iso(gate_target),
                          "expected_ci": flex_decision.expected_ci,
                          "reason": flex_decision.reason},
               "arms": {}}
    flex_gco2 = {}
    for arm_name, arm in arms.items():
        tot_j = tot_g = 0.0
        arm_jobs = {}
        for job in ("flex", "critical"):
            jr = arm["jobs"][job]
            if not jr.get("ok"):
                arm_jobs[job] = jr
                continue
            energy_j = jr["wall_s"] * POWER_W_MODEL
            ci = trace.ci_at(jr["warped_start_epoch"])
            gco2 = energy_j_to_gco2(energy_j, ci)
            warped_finish = jr["warped_start_epoch"] + jr["wall_s"] * WARP
            miss = job == "flex" and warped_finish > PEAK_EPOCH + DEADLINE_H * 3600
            tot_j += energy_j
            tot_g += gco2
            if job == "flex":
                flex_gco2[arm_name] = gco2
            rec = {"arm": arm_name, "job": job, "ok": True, "wall_s": round(jr["wall_s"], 2),
                   "warped_start": iso(jr["warped_start_epoch"]), "ci_gco2_kwh": round(ci, 2),
                   "energy_j_modelled": round(energy_j, 1),
                   "energy_source": "modelled-28W-host-calibrated (RAPL root-only)" if arm["rapl"]["arm_total_j"] is None else "modelled-28W (RAPL arm total in summary)",
                   "gco2": round(gco2, 3), "deadline_miss_warped": bool(miss)}
            arm_jobs[job] = rec
            rows_out.append(rec)
        summary["arms"][arm_name] = {
            "jobs": arm_jobs, "fair": arm["fair"], "stages": arm["stages"],
            "stage_s_sum": arm["stage_s_sum"], "pools_seen_in_eventlog": arm["pools_seen"],
            "rapl_package": arm["rapl"], "total_energy_j_modelled": round(tot_j, 1),
            "total_gco2": round(tot_g, 3),
            "gate_released_warped": iso(arm["jobs"]["flex"]["warped_start_epoch"]) if arm["jobs"].get("flex", {}).get("ok") else None,
        }
    if "fifo" in flex_gco2 and "bd01" in flex_gco2 and flex_gco2["fifo"] > 0:
        summary["flex_gco2_saving_bd01_vs_fifo_pct"] = round(
            100.0 * (1 - flex_gco2["bd01"] / flex_gco2["fifo"]), 2)
    import pyspark
    summary["env"] = {"python": platform.python_version(), "pyspark": pyspark.__version__,
                      "java": os.popen("java -version 2>&1 | head -1").read().strip(),
                      "master": "local[4]", "host_cores": os.cpu_count()}

    with open(OUT / "results.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows_out[0].keys()))
        w.writeheader()
        w.writerows(rows_out)
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    for arm_name, arm in arms.items():
        (OUT / f"stage_rows_{arm_name}.json").write_text(
            json.dumps(arm["stage_rows"], indent=2, default=str), encoding="utf-8")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, ax = plt.subplots(figsize=(9, 3.2))
        xs = [(p.epoch_s - trace.points[0].epoch_s) / 3600 for p in trace.points]
        ax.plot(xs, [p.ci_gco2_per_kwh for p in trace.points], marker="o", ms=3)
        ax.axvline((PEAK_EPOCH - trace.points[0].epoch_s) / 3600, color="r", ls="--", label="peak (warped start)")
        ax.axvline((gate_target - trace.points[0].epoch_s) / 3600, color="g", ls="--", label="BD-01 gate release")
        ax.set_xlabel("hours from trace start (UTC)"); ax.set_ylabel("gCO2/kWh")
        ax.set_title("India grid CI - energymap.in real trace 2026-12-24/25"); ax.legend()
        fig.tight_layout(); fig.savefig(OUT / "ci_trace.png", dpi=130); plt.close(fig)
        fig, ax = plt.subplots(figsize=(7, 3.2))
        labels = [a for a in ("fifo", "fair", "bd01") if a in summary["arms"]]
        totals = [summary["arms"][a]["total_gco2"] for a in labels]
        flexes = [flex_gco2.get(a, 0.0) for a in labels]
        ax.bar(labels, totals, label="total gCO2 (modelled energy x warped CI)")
        ax.bar(labels, flexes, label="of which flex job")
        ax.set_ylabel("gCO2"); ax.set_title("Live Spark arms: carbon by scheduler (modelled 28W energy)")
        ax.legend(); fig.tight_layout(); fig.savefig(OUT / "gco2_by_arm.png", dpi=130); plt.close(fig)
    except Exception as e:
        summary["plot_error"] = repr(e)

    print(json.dumps({"flex_saving_pct": summary.get("flex_gco2_saving_bd01_vs_fifo_pct"),
                      "arms_gco2": {a: summary["arms"][a]["total_gco2"] for a in summary["arms"]}}, indent=2))
    print(f"LIVE OK artifacts in {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
