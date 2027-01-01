"""Paired, randomized Spark SQL trials against a pinned carbon trace."""
import argparse
import hashlib
import json
import os
import random
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass
from pathlib import Path

from contracts.interfaces import CarbonIntensityPoint, CarbonIntensityTrace
from data_pipeline.india_grid import load_clean_trace
from experiments.sweep_metrics import account, first_tasks, mean_ci, write_summary
from experiments.tpcds_workload import query, register
from scheduler.carbon_policy import _candidate_starts
from scripts.live_experiment import POOL_XML

ARMS = ("fifo", "fair", "bd01", "dsfs_energy", "carbon_only", "lwa")
REPO = Path(__file__).resolve().parents[1]
DEFAULT_TRACE = REPO / "results/review/traces/india-live.csv"


@dataclass(frozen=True)
class Job:
    key: str
    query: str
    arrival_s: float
    flexible: bool
    estimate_s: float


def scenario(count, flexible_share, span_s, estimates):
    flex_count = round(count * flexible_share)
    return [
        Job(f"job-{i:03}", ("q3", "q42")[(i + i // 2) % 2], i * span_s / (count - 1),
            (i + 1) * flex_count // count > i * flex_count // count,
            estimates[("q3", "q42")[(i + i // 2) % 2]])
        for i in range(count)
    ]


def trace_with_coverage(path, periodic, start_hour, needed_s):
    trace = load_clean_trace(str(path))
    origin = trace.points[0].epoch_s
    start = origin + start_hour * 3600
    finish = start + needed_s
    if periodic:
        if [p.epoch_s - origin for p in trace.points] != [i * 3600 for i in range(24)]:
            raise ValueError("--repeat-day requires exactly 24 consecutive hourly points")
        points = [
            CarbonIntensityPoint(origin + day * 86400 + i * 3600, p.ci_gco2_per_kwh)
            for day in range(int((finish - origin) // 86400) + 2)
            for i, p in enumerate(trace.points)
        ]
        trace = CarbonIntensityTrace(trace.zone, points, f"{trace.source}; repeated day")
    if start < origin or finish > trace.points[-1].epoch_s:
        raise ValueError("Trace must cover the latest deadline and measurement margin")
    if max(b.epoch_s - a.epoch_s for a, b in zip(trace.points, trace.points[1:])) > 3600:
        raise ValueError("Trace contains a gap over one hour")
    return trace, start


def release_epoch(arm, job, start, forecast, slack_s, slots, warp=1):
    arrival = start + job.arrival_s
    if arm not in ("bd01", "carbon_only", "lwa") or not job.flexible:
        return arrival
    # Job-level deadline headroom replaces the historical demo's dummy DAG anchor.
    candidates = _candidate_starts(arrival, slack_s, forecast, 3600)
    if arm == "bd01":
        # An occupied future slot may prevent shifting. Immediate execution
        # always remains eligible, even if another job reserved this hour.
        candidates = [arrival, *(epoch for epoch in candidates
                                 if epoch > arrival and int(epoch // 3600) not in slots)]
    if arm == "lwa":
        duration = job.estimate_s * warp
        return min(candidates, key=lambda epoch: (mean_ci(forecast, epoch, epoch + duration), epoch))
    target = min(candidates, key=lambda epoch: (forecast.ci_at(epoch), epoch))
    if arm == "bd01" and target > arrival:
        slots.add(int(target // 3600))
    return target


def run_trial(args, directory, arm, start, trace, jobs, pools):
    from pyspark.sql import SparkSession

    directory.mkdir()
    event_dir = directory / "events"
    event_dir.mkdir()
    fair = arm in ("fair", "bd01")
    spark = (
        SparkSession.builder.master(args.master).appName(f"bd01-{directory.name}")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.rolling.enabled", "false")
        .config("spark.eventLog.dir", event_dir.as_uri())
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", args.partitions)
        .config("spark.scheduler.mode", "FAIR" if fair else "FIFO")
        .config("spark.scheduler.allocation.file", str(pools))
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    def execute(job, target):
        sc.setJobGroup(job.key, job.query)
        if fair:
            sc.setLocalProperty("spark.scheduler.pool", "carbon_flex" if job.flexible else "critical")
        try:
            submitted = time.monotonic_ns()
            result = query(spark, job.query)
            return {
                **asdict(job), "release_epoch": target, "submit_ns": submitted,
                "end_ns": time.monotonic_ns(), "rows": len(result),
                "result_sha256": hashlib.sha256(repr(result).encode()).hexdigest(),
            }
        finally:
            for property_name in ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel"):
                sc.setLocalProperty(property_name, None)
            sc.setLocalProperty("spark.scheduler.pool", None)

    try:
        register(spark, args.data)
        spark.range(100_000).groupBy().sum().collect()
        slots = set()
        pending = [(release_epoch(arm, job, start, trace, args.slack_hours * 3600,
                                 slots, args.warp), job) for job in jobs]
        rows = []
        wall_start = time.time_ns()
        mono_start = time.monotonic_ns()
        with ThreadPoolExecutor(max_workers=args.in_flight) as executor:
            running = set()
            while pending or running:
                now = start + (time.monotonic_ns() - mono_start) / 1e9 * args.warp
                eligible = [(epoch, job) for epoch, job in pending if epoch <= now]
                if arm == "dsfs_energy":
                    eligible.sort(key=lambda pair: (-pair[1].estimate_s, pair[0], pair[1].key))
                else:
                    eligible.sort(key=lambda pair: (pair[0], pair[1].key))
                for entry in eligible[:args.in_flight - len(running)]:
                    pending.remove(entry)
                    running.add(executor.submit(execute, entry[1], entry[0]))
                timeout = None
                if pending and len(running) < args.in_flight:
                    epoch = min(entry[0] for entry in pending)
                    timeout = max(0, mono_start / 1e9 + (epoch - start) / args.warp - time.monotonic())
                if running:
                    done, running = wait(running, timeout=timeout, return_when=FIRST_COMPLETED)
                    rows.extend(future.result() for future in done)
                elif timeout is not None:
                    time.sleep(timeout)
    finally:
        spark.stop()

    logs = sorted(p for p in event_dir.iterdir() if not p.name.startswith("."))
    launches = first_tasks(logs)
    rows.sort(key=lambda row: row["key"])
    for row in rows:
        # Spark event timestamps are wall-clock milliseconds. Convert to the
        # same epoch as the monotonic job intervals before comparing them.
        row["first_task_ns"] = max(row["submit_ns"],
                                   mono_start + launches[row["key"]] - wall_start)
    trial = account(rows, wall_start, mono_start, start, trace, args)
    trial.update(arm=arm, event_logs=[str(p.relative_to(args.out)) for p in logs])
    return trial


def write_json(path, value):
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def rapl_node(value):
    try:
        name, logfile, max_uj = value.split(",", 2)
        limit = int(max_uj)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use NAME,LOG,MAX_UJ for each package") from exc
    if not name or not logfile or limit <= 0:
        raise argparse.ArgumentTypeError("Package names and paths are required with a positive MAX_UJ")
    return name, Path(logfile).resolve(), limit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--trace", type=Path, default=DEFAULT_TRACE)
    parser.add_argument("--repeat-day", action="store_true")
    parser.add_argument("--hours", type=int, nargs="+", default=list(range(24)))
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--arms", choices=ARMS, nargs="+", default=list(ARMS))
    parser.add_argument("--seed", type=int, default=431)
    parser.add_argument("--jobs", type=int, default=12)
    parser.add_argument("--span-hours", type=float, default=23)
    parser.add_argument("--slack-hours", type=float, default=4)
    parser.add_argument("--flexible-share", type=float, default=0.5)
    parser.add_argument("--warp", type=float, default=600)
    parser.add_argument("--estimate-s", type=float, nargs=2, metavar=("Q3", "Q42"), required=True)
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--in-flight", type=int, default=2)
    parser.add_argument("--rapl-log", type=Path)
    parser.add_argument("--rapl-max-uj", type=int)
    parser.add_argument("--rapl-node", type=rapl_node, action="append",
                        help="Repeated NAME,LOG,MAX_UJ package counters on synchronized hosts")
    args = parser.parse_args()
    if (args.jobs < 2 or min(args.repeats, args.warp, args.partitions, args.in_flight,
                             *args.estimate_s) <= 0
            or min(args.span_hours, args.slack_hours, *args.hours) < 0
            or not 0 <= args.flexible_share <= 1
            or len(set(args.hours)) != len(args.hours) or len(set(args.arms)) != len(args.arms)):
        parser.error("Invalid trial dimensions; hours and arms must be unique")
    node_names = [name for name, _, _ in args.rapl_node or []]
    if len(set(node_names)) != len(node_names) or (args.rapl_log and "local-package" in node_names):
        parser.error("Each RAPL package name must be unique")
    if args.rapl_log and (not args.rapl_max_uj or args.rapl_max_uj < 0):
        parser.error("--rapl-log requires --rapl-max-uj")
    args.out = args.out.resolve()
    args.data = args.data.resolve()
    margin = (args.span_hours + args.slack_hours + 1) * 3600
    margin += max(args.estimate_s) * args.warp
    trace, _ = trace_with_coverage(args.trace, args.repeat_day, max(args.hours), margin)
    origin = trace.points[0].epoch_s
    jobs = scenario(args.jobs, args.flexible_share, args.span_hours * 3600,
                    dict(zip(("q3", "q42"), args.estimate_s)))
    rng = random.Random(args.seed)
    blocks = [(hour, repeat) for hour in args.hours for repeat in range(1, args.repeats + 1)]
    rng.shuffle(blocks)
    args.out.mkdir(parents=True, exist_ok=args.resume)
    pools = args.out / "fairscheduler.xml"
    import pyspark
    metadata = {**vars(args), "trace_sha256": hashlib.sha256(args.trace.read_bytes()).hexdigest(),
                "trace_source": trace.source, "trace_start_epoch": origin,
                "spark": pyspark.__version__, "host_load_initial": os.getloadavg(),
                "jobs_manifest": [asdict(job) for job in jobs]}
    manifest = args.out / "manifest.json"
    metadata = json.loads(json.dumps(metadata, default=str))
    if args.resume:
        previous = json.loads(manifest.read_text())
        volatile = {"resume", "host_load_initial"}
        if any(value != previous.get(key) for key, value in metadata.items() if key not in volatile):
            parser.error("Resume options differ from the saved manifest")
    else:
        write_json(manifest, metadata)
    pools.write_text(POOL_XML)
    for hour, repeat in blocks:
        arms = list(args.arms)
        rng.shuffle(arms)
        for arm in arms:
            name = f"hour-{hour:02}-rep-{repeat:02}-{arm}"
            directory = args.out / name
            result_file = directory / "trial.json"
            if args.resume and result_file.exists() and "hour" in json.loads(result_file.read_text()):
                continue
            if args.resume and directory.exists():
                directory.rename(args.out / f"interrupted-{time.time_ns()}-{name}")
            trial = run_trial(args, directory, arm, origin + hour * 3600, trace, jobs, pools)
            trial.update(hour=hour, repeat=repeat, load_after=os.getloadavg())
            write_json(result_file, trial)
            print(f"{name}: {trial['runtime_s']:.2f}s, {trial['energy_j']} J", flush=True)
        write_summary(args.out)


if __name__ == "__main__":
    main()
