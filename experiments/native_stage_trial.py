"""Run a native-stage probe and sustained TPC-DS workload on Spark standalone."""
import argparse
import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from experiments.live_sweep import Job, release_epoch, trace_with_coverage
from experiments.sweep_metrics import mean_ci, rapl_samples
from experiments.tpcds_workload import query, register
from contracts.interfaces import energy_j_to_gco2


def execute(spark, name, group, release_ms=None):
    sc = spark.sparkContext
    sc.setJobGroup(group, name)
    sc.setLocalProperty("bd01.stage.releaseEpochMs", str(release_ms) if release_ms else None)
    start = time.time_ns()
    try:
        rows = query(spark, name)
        return {
            "group": group, "query": name, "start_ns": start, "finish_ns": time.time_ns(),
            "rows": len(rows), "sha256": hashlib.sha256(repr(rows).encode()).hexdigest(),
        }
    finally:
        for name in ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel",
                     "bd01.stage.releaseEpochMs"):
            sc.setLocalProperty(name, None)


def package_energy(log, span, begin, end, trace, trace_start, warp):
    samples = rapl_samples(log, span, begin, end)
    joules = carbon = 0.0
    for (first, a), (last, b) in zip(samples, samples[1:]):
        left, right = max(first, begin), min(last, end)
        delta = (b - a) * (right - left) / (last - first) / 1e6
        start_ci = trace_start + (left - begin) / 1e9 * warp
        finish_ci = trace_start + (right - begin) / 1e9 * warp
        carbon += energy_j_to_gco2(delta, mean_ci(trace, start_ci, finish_ci))
        joules += delta
    return {"counter": "intel-rapl:0/package-0", "energy_j": joules, "estimated_gco2": carbon}


def run(args, spark, trace, trace_start):
    register(spark, args.data)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    probe_result = execute(spark, "q3", "warmup")
    assert probe_result["rows"] > 0
    start = time.time_ns()
    target = release_epoch("bd01", Job("probe", "q3", 0, True, 4), trace_start,
                           trace, args.slack_hours * 3600, set(), args.warp)
    release_ms = start // 10**6 + round((target - trace_start) / args.warp * 1000)
    if args.arm == "control":
        release_ms = None
    with ThreadPoolExecutor(max_workers=2) as pool:
        flexible = pool.submit(execute, spark, "q3", "flex-probe", release_ms)
        time.sleep(args.urgent_after)
        urgent = pool.submit(execute, spark, "q42", "urgent-probe")
        probe = [flexible.result(), urgent.result()]
    assert probe[0]["sha256"] == probe_result["sha256"]

    completed = []
    workload_start = time.time_ns()
    for index in range(0, 10**6, 2):
        completed.extend(execute(spark, name, f"workload-{index + i:04}")
                         for i, name in enumerate(("q3", "q42")))
        if time.time_ns() - workload_start >= args.seconds * 1e9:
            break
    finish = time.time_ns()
    probe_finish = max(job["finish_ns"] for job in probe)
    result = {
        "arm": args.arm, "master": sc.master, "spark": spark.version,
        "trace_start": trace_start, "trace_release": target if release_ms else trace_start,
        "warp": args.warp, "release_ms": release_ms, "stage_probe": probe,
        "probe_window_ns": [start, probe_finish], "workload_window_ns": [workload_start, finish],
        "probe_energy": (package_energy(args.rapl_log, args.rapl_max_uj, start,
                         probe_finish, trace, trace_start, args.warp)
                         if args.rapl_log else None),
        "workload_seconds": (finish - workload_start) / 1e9, "queries": completed,
        "sustained_energy": (package_energy(args.rapl_log, args.rapl_max_uj, workload_start,
                             finish, trace, trace_start + (workload_start - start) / 1e9 * args.warp,
                             args.warp) if args.rapl_log else None),
    }
    (args.out / "trial.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"BD01_TRIAL_COMPLETE arm={args.arm} queries={len(completed)} "
          f"workload_s={result['workload_seconds']:.2f}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--arm", choices=("control", "native"), required=True)
    parser.add_argument("--seconds", type=float, default=120)
    parser.add_argument("--trace-hour", type=int, default=22)
    parser.add_argument("--warp", type=float, default=600)
    parser.add_argument("--slack-hours", type=float, default=3)
    parser.add_argument("--urgent-after", type=float, default=2)
    parser.add_argument("--rapl-log", type=Path)
    parser.add_argument("--rapl-max-uj", type=int)
    args = parser.parse_args()
    if args.seconds <= 0 or args.warp <= 0 or args.slack_hours < 0 or args.urgent_after < 0:
        parser.error("Require positive duration and warp, and nonnegative slack and urgent delay")
    if args.rapl_log and not args.rapl_max_uj:
        parser.error("--rapl-log requires --rapl-max-uj")
    args.out = args.out.resolve()
    event_dir = args.out / "events"
    event_dir.mkdir(parents=True, exist_ok=False)
    required = args.seconds * args.warp + (args.slack_hours + 2) * 3600
    trace, start = trace_with_coverage(args.trace, False, args.trace_hour, required)

    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName(f"BD01-native-{args.arm}")
             .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", event_dir.as_uri())
             .config("spark.eventLog.compress", "false").config("spark.ui.enabled", "false")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.autoBroadcastJoinThreshold", -1)
             .config("spark.sql.shuffle.partitions", 9)
             .getOrCreate())
    try:
        run(args, spark, trace, start)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
