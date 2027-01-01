"""Summarize measured Spark trial intervals and package-level RAPL samples."""
import argparse
import bisect
import csv
import json
import statistics
import time
from collections import defaultdict
from pathlib import Path

from contracts.interfaces import energy_j_to_gco2
from telemetry.rapl_reader import _wrap_delta_uj


def mean_ci(trace, begin, end):
    points = [begin, *(p.epoch_s for p in trace.points if begin < p.epoch_s < end), end]
    values = [trace.ci_at(epoch) for epoch in points]
    integral = sum((b - a) * (x + y) / 2
                   for a, b, x, y in zip(points, points[1:], values, values[1:]))
    return integral / (end - begin)


def first_tasks(logs):
    """Map submission job groups to their earliest task launch in event logs."""
    stage_groups = {}
    first = {}
    for path in logs:
        with path.open() as source:
            for line in source:
                event = json.loads(line)
                if event["Event"] == "SparkListenerJobStart":
                    group = (event.get("Properties") or {}).get("spark.jobGroup.id")
                    if group:
                        for stage in event["Stage IDs"]:
                            stage_groups.setdefault(stage, group)
                if event["Event"] == "SparkListenerTaskStart":
                    group = stage_groups.get(event["Stage ID"])
                    if group and group not in first:
                        first[group] = event["Task Info"]["Launch Time"] * 1_000_000
    return first


def rapl_samples(path, max_uj, begin, end):
    """Load bracketing samples with monotonic timestamps and bounded gaps."""
    deadline = time.monotonic() + 3
    while True:
        samples = []
        with path.open() as source:
            for line in source:
                if not line.endswith("\n"):
                    break
                ns, raw, *_ = map(int, line.split())
                if ns <= begin:
                    samples = [(ns, raw)]
                elif not samples or ns > samples[-1][0]:
                    samples.append((ns, raw))
                else:
                    raise ValueError("RAPL sample timestamps went backwards")
                if ns >= end:
                    break
        if samples and samples[-1][0] >= end:
            break
        if time.monotonic() >= deadline:
            raise ValueError("RAPL sampler never reached trial end")
        time.sleep(0.1)
    if samples[0][0] > begin or any(b[0] - a[0] > 2e9 for a, b in zip(samples, samples[1:])):
        raise ValueError("RAPL sampler has incomplete trial coverage")
    points = [(samples[0][0], 0)]
    for a, b in zip(samples, samples[1:]):
        points.append((b[0], points[-1][1] + _wrap_delta_uj(a[1], b[1], max_uj)))
    return points


def counter_at(ns, times, readings):
    i = bisect.bisect_left(times, ns)
    if times[i] == ns:
        return readings[i]
    fraction = (ns - times[i - 1]) / (times[i] - times[i - 1])
    return readings[i - 1] + fraction * (readings[i] - readings[i - 1])


def account(jobs, wall_start, mono_start, start, trace, args):
    end = max(job["end_ns"] for job in jobs)
    boundaries = {mono_start, end}
    nodes = getattr(args, "rapl_node", None) or []
    if args.rapl_log:
        nodes = [("local-package", args.rapl_log, args.rapl_max_uj), *nodes]
    counters = {}
    for node, logfile, max_uj in nodes:
        samples = rapl_samples(logfile, max_uj, wall_start, wall_start + end - mono_start)
        times = [ns - wall_start + mono_start for ns, _ in samples]
        boundaries.update(ns for ns in times if mono_start < ns < end)
        counters[node] = times, [uj / 1e6 for _, uj in samples]
    by_node = {node: {"energy_j": 0.0, "gco2": 0.0, "idle_j": 0.0} for node in counters}

    def ci_epoch(ns):
        return start + (ns - mono_start) / 1e9 * args.warp

    for point in trace.points:
        if start < point.epoch_s < ci_epoch(end):
            boundaries.add(mono_start + round((point.epoch_s - start) / args.warp * 1e9))
    for job in jobs:
        boundaries.update((job["first_task_ns"], job["end_ns"]))
        release_s = (job["release_epoch"] - start) / args.warp
        arrival_s = job["arrival_s"] / args.warp
        first_s = (job["first_task_ns"] - mono_start) / 1e9
        submit_s = (job["submit_ns"] - mono_start) / 1e9
        finish_s = (job["end_ns"] - mono_start) / 1e9
        deadline_s = arrival_s + job["estimate_s"]
        if job["flexible"]:
            deadline_s += args.slack_hours * 3600 / args.warp
        job.update(gate_s=release_s - arrival_s, queue_s=first_s - release_s,
                   dispatch_queue_s=submit_s - release_s, task_startup_s=first_s - submit_s,
                   arrival_to_task_s=first_s - arrival_s, runtime_s=finish_s - submit_s,
                   turnaround_s=finish_s - arrival_s, deadline_s=deadline_s,
                   deadline_miss=finish_s > deadline_s,
                   attributed_energy_j=0.0 if counters else None,
                   attributed_gco2=0.0 if counters else None)
    if ci_epoch(end) > trace.points[-1].epoch_s:
        raise ValueError("Trial exceeded supplied carbon trace coverage")
    idle_j = idle_g = active_j = active_g = idle_s = 0.0
    times_sorted = sorted(boundaries)
    for left, right in zip(times_sorted, times_sorted[1:]):
        active = [job for job in jobs if job["first_task_ns"] <= left < job["end_ns"]]
        ci = (trace.ci_at(ci_epoch(left)) + trace.ci_at(ci_epoch(right))) / 2
        joules = 0.0
        for node, (times, readings) in counters.items():
            delta = counter_at(right, times, readings) - counter_at(left, times, readings)
            joules += delta
            by_node[node]["energy_j"] += delta
            by_node[node]["gco2"] += energy_j_to_gco2(delta, ci)
            if not active:
                by_node[node]["idle_j"] += delta
        gco2 = energy_j_to_gco2(joules, ci)
        if active:
            active_j += joules
            active_g += gco2
            if counters:
                for job in active:
                    job["attributed_energy_j"] += joules / len(active)
                    job["attributed_gco2"] += gco2 / len(active)
        else:
            idle_j += joules
            idle_g += gco2
            idle_s += (right - left) / 1e9
    return dict(jobs=jobs, start_epoch=start, wall_start_ns=wall_start,
                wall_end_ns=wall_start + end - mono_start,
                energy_source="rapl_package" if counters else "unavailable",
                runtime_s=(end - mono_start) / 1e9, idle_s=idle_s,
                energy_j=active_j + idle_j if counters else None,
                gco2=active_g + idle_g if counters else None,
                idle_j=idle_j if counters else None, idle_gco2=idle_g if counters else None,
                active_j=active_j if counters else None,
                active_gco2=active_g if counters else None,
                packages=by_node,
                deadline_misses=sum(job["deadline_miss"] for job in jobs),
                flexible_misses=sum(job["deadline_miss"] for job in jobs if job["flexible"]),
                queue_s=statistics.mean(job["queue_s"] for job in jobs),
                gate_s=statistics.mean(job["gate_s"] for job in jobs),
                job_runtime_s=statistics.mean(job["runtime_s"] for job in jobs),
                turnaround_s=statistics.mean(job["turnaround_s"] for job in jobs))


def write_csv(path, rows):
    if rows:
        with path.open("w", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


def write_summary(directory):
    raw = [json.loads(path.read_text()) for path in sorted(directory.glob("*/trial.json"))]
    manifest = json.loads((directory / "manifest.json").read_text())
    arms = set(manifest["arms"])
    matched = defaultdict(dict)
    for row in raw:
        if "hour" in row:
            matched[row["hour"], row["repeat"]][row["arm"]] = row
    complete = [block for block in matched.values() if set(block) == arms]
    trials, jobs, groups, paired, packages = [], [], defaultdict(list), [], []
    for block in complete:
        baseline = block.get("fifo")
        digests = {tuple((job["key"], job["result_sha256"]) for job in trial["jobs"])
                   for trial in block.values()}
        if len(digests) != 1:
            raise ValueError("The arms returned different query results")
        for arm, trial in block.items():
            info = {k: trial[k] for k in ("hour", "repeat", "arm")}
            jobs.extend({**info, **job} for job in trial["jobs"])
            packages.extend({**info, "package": name, **metrics}
                            for name, metrics in trial.get("packages", {}).items())
            trials.append({k: v for k, v in trial.items() if k not in ("jobs", "event_logs", "packages")})
            groups[str(trial["hour"]), arm].append(trial)
            groups["all", arm].append(trial)
            if baseline and baseline["gco2"] and trial["gco2"] is not None:
                paired.append({**info, "fifo_gco2": baseline["gco2"], "arm_gco2": trial["gco2"],
                               "saving_pct": 100 * (1 - trial["gco2"] / baseline["gco2"])})
    summary = []
    for (hour, arm), rows in sorted(groups.items()):
        record = dict(hour=hour, arm=arm, n=len(rows), energy_source=rows[0]["energy_source"])
        fields = ("energy_j", "idle_j", "active_j", "gco2", "idle_gco2", "active_gco2",
                  "runtime_s", "job_runtime_s", "turnaround_s", "idle_s", "queue_s", "gate_s",
                  "deadline_misses", "flexible_misses")
        savings = [r["saving_pct"] for r in paired
                   if r["arm"] == arm and (hour == "all" or str(r["hour"]) == hour)]
        for field, values in [(field, [r[field] for r in rows if r[field] is not None])
                              for field in fields] + [("saving_pct", savings)]:
            record[f"{field}_mean"] = statistics.mean(values) if values else None
            record[f"{field}_sd"] = statistics.stdev(values) if len(values) >= 2 else None
        if savings:
            record.update(saving_pct_min=min(savings), saving_pct_median=statistics.median(savings),
                          saving_pct_max=max(savings))
        else:
            record.update(saving_pct_min=None, saving_pct_median=None, saving_pct_max=None)
        summary.append(record)

    write_csv(directory / "trials.csv", trials)
    write_csv(directory / "jobs.csv", jobs)
    write_csv(directory / "packages.csv", packages)
    write_csv(directory / "summary.csv", summary)
    write_csv(directory / "paired.csv", paired)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    write_summary(parser.parse_args().directory)
