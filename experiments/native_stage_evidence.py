"""Validate and archive three-worker native-stage and workload evidence."""
import argparse
import gzip
import hashlib
import json
import re
import shutil
from collections import Counter
from pathlib import Path

MARKER = re.compile(r"BD01_STAGE_(HOLD|RELEASE) stage=(\d+) time_ms=(\d+) planned_ms=(\d+)")
WORKER = re.compile(r"Registering worker (\S+) with")


def read_events(path):
    owners, executors, stages, first_task = {}, {}, {}, {}
    tasks, launches = Counter(), Counter()
    probe_events = []
    ended = False
    with path.open() as stream:
        for line in stream:
            e = json.loads(line)
            kind = e["Event"]
            if kind == "SparkListenerApplicationEnd":
                ended = True
            elif kind == "SparkListenerExecutorAdded":
                executors[e["Executor ID"]] = e["Executor Info"]["Host"]
            elif kind == "SparkListenerJobStart":
                group = (e.get("Properties") or {}).get("spark.jobGroup.id", "")
                for stage in e["Stage IDs"]:
                    owners.setdefault(stage, group)
                if group in ("flex-probe", "urgent-probe"):
                    probe_events.append({
                        "event": kind, "group": group, "job_id": e["Job ID"],
                        "stage_ids": e["Stage IDs"], "timestamp_ms": e["Submission Time"],
                    })
                    launches[group] = e["Submission Time"]
            elif kind in ("SparkListenerStageSubmitted", "SparkListenerStageCompleted"):
                info = e["Stage Info"]
                key = info["Stage ID"]
                stages[key] = info
                if owners.get(key) in ("flex-probe", "urgent-probe"):
                    probe_events.append({
                        "event": kind, "stage": key, "parent_ids": info["Parent IDs"],
                        "submission_ms": info.get("Submission Time"),
                        "completion_ms": info.get("Completion Time"),
                    })
            elif kind == "SparkListenerTaskStart":
                stage = e["Stage ID"]
                info = e["Task Info"]
                group = owners.get(stage, "")
                if group.startswith("workload-"):
                    tasks[info["Executor ID"]] += 1
                elif group in ("flex-probe", "urgent-probe"):
                    timestamp = info["Launch Time"]
                    first_task[stage] = min(first_task.get(stage, timestamp), timestamp)
    if not ended:
        raise ValueError(f"Missing application end event: {path}")
    return owners, executors, stages, first_task, tasks, launches, probe_events


def audit(root, arm):
    report = json.loads((root / arm / "trial.json").read_text())
    log = (root / f"{arm}.log").read_text()
    files = [p for p in (root / arm / "events").iterdir() if not p.name.startswith(".")]
    event_log, = files
    if event_log.name.endswith(".inprogress"):
        raise ValueError("Spark event log is still open")
    owners, executors, stages, first, tasks, launches, probe_events = read_events(event_log)
    markers = MARKER.findall(log)
    workers = sorted(set(WORKER.findall(log)))
    if len(workers) != 3 or len(tasks) != 3 or set(tasks) != set(executors):
        raise ValueError("Expected three registered workers and task execution on all three executors")
    query_results = {}
    for row in (*report["stage_probe"], *report["queries"]):
        value = (row["rows"], row["sha256"])
        prior = query_results.setdefault(row["query"], value)
        if prior != value:
            raise ValueError(f"Query output changed for {row['query']}")
    if report["workload_seconds"] < 120:
        raise ValueError("Sustained workload did not reach two minutes")
    timing = None
    if arm == "native":
        (hold_kind, stage, hold, planned), (release_kind, second_id, release, second_planned) = markers
        if (hold_kind, release_kind, stage, planned) != ("HOLD", "RELEASE", second_id, second_planned):
            raise ValueError("Mismatched hold and release markers")
        stage, hold, release, planned = map(int, (stage, hold, release, planned))
        info = stages[stage]
        parents = info["Parent IDs"]
        urgent_finish = report["stage_probe"][1]["finish_ns"] // 10**6
        if not (owners[stage] == "flex-probe" and parents
                and max(stages[parent]["Completion Time"] for parent in parents) <= hold
                and hold <= launches["urgent-probe"] < urgent_finish < release
                and planned <= release <= info["Submission Time"] <= first[stage]):
            raise ValueError("Events did not establish a dependency-safe hold with urgent progress")
        timing = {
            "stage_id": stage, "parents": parents, "hold_ms": hold, "release_ms": release,
            "planned_ms": planned, "stage_submitted_ms": info["Submission Time"],
            "stage_first_task_ms": first[stage], "urgent_finished_ms": urgent_finish,
            "hold_s": (release - hold) / 1000,
        }
    elif markers:
        raise ValueError("Control arm unexpectedly held a native stage")
    summarized = {
        "arm": arm, "master": report["master"], "spark": report["spark"],
        "workers": workers, "executor_hosts": executors, "sustained_tasks": dict(tasks),
        "workload_seconds": report["workload_seconds"], "queries": len(report["queries"]),
        "max_query_seconds": max((r["finish_ns"] - r["start_ns"]) / 1e9 for r in report["queries"]),
        "package_workload_energy": report["sustained_energy"],
        "package_probe_energy": report["probe_energy"], "trace_start": report["trace_start"],
        "trace_release": report["trace_release"], "result_digests": query_results,
        "native_stage": timing,
    }
    return summarized, probe_events


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--sampler", type=Path, required=True)
    parser.add_argument("--patch", type=Path, required=True)
    args = parser.parse_args()
    arms = [audit(args.run, arm) for arm in ("control", "native")]
    if arms[0][0]["result_digests"] != arms[1][0]["result_digests"]:
        raise ValueError("Control and native arms returned different query outputs")
    args.out.mkdir(parents=True, exist_ok=False)
    begin = end = None
    for result, events in arms:
        arm = result["arm"]
        trial = args.run / arm / "trial.json"
        shutil.copyfile(trial, args.out / f"{arm}-trial.json")
        workload = json.loads(trial.read_text())
        probe_window = workload.get("probe_window_ns")
        workload_window = workload.get("workload_window_ns")
        first = (probe_window[0] if probe_window else min(q["start_ns"] for q in workload["stage_probe"])) - 10**9
        last = (workload_window[1] if workload_window else max(q["finish_ns"] for q in workload["queries"])) + 10**9
        begin = first if begin is None else min(begin, first)
        end = last if end is None else max(end, last)
        with gzip.open(args.out / f"{arm}-probe-events.jsonl.gz", "wt") as output:
            for event in events:
                output.write(json.dumps(event, separators=(",", ":")) + "\n")
    with args.sampler.open() as samples, gzip.open(args.out / "package-samples.txt.gz", "wt") as output:
        for line in samples:
            if line.endswith("\n") and begin <= int(line.split()[0]) <= end:
                output.write(line)
    summary = {
        "physical_hosts": 1, "package_counters": 1,
        "patch_sha256": hashlib.sha256(args.patch.read_bytes()).hexdigest(),
        "arms": [result for result, _ in arms],
    }
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
