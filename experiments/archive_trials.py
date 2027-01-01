"""Archive trial results, RAPL samples, and a minimal Spark event extract."""
import argparse
import gzip
import json
import shutil
from pathlib import Path

from experiments.sweep_metrics import write_summary


def events_from(path):
    with path.open() as source:
        for line in source:
            event = json.loads(line)
            kind = event["Event"]
            if kind == "SparkListenerJobStart":
                properties = event.get("Properties") or {}
                yield {
                    "event": kind, "job_id": event["Job ID"], "submitted_ms": event["Submission Time"],
                    "stage_ids": event["Stage IDs"], "group": properties.get("spark.jobGroup.id"),
                    "pool": properties.get("spark.scheduler.pool"),
                }
            if kind == "SparkListenerTaskStart":
                yield {
                    "event": kind, "stage_id": event["Stage ID"],
                    "launch_ms": event["Task Info"]["Launch Time"],
                    "executor": event["Task Info"]["Executor ID"],
                }
            if kind == "SparkListenerStageCompleted":
                info = event["Stage Info"]
                yield {
                    "event": kind, "stage_id": info["Stage ID"], "attempt": info["Stage Attempt ID"],
                    "tasks": info["Number of Tasks"], "submitted_ms": info.get("Submission Time"),
                    "completed_ms": info.get("Completion Time"),
                }


def archive(source, out):
    write_summary(source)
    manifest = json.loads((source / "manifest.json").read_text())
    expected = len(manifest["hours"]) * len(manifest["arms"]) * manifest["repeats"]
    trials = [
        (path, json.loads(path.read_text())) for path in sorted(source.glob("hour-*/trial.json"))
    ]
    if len(trials) != expected:
        raise ValueError(f"Expected {expected} trials, found {len(trials)}")
    out.mkdir(parents=True, exist_ok=False)
    for name in ("manifest.json", "trials.csv", "jobs.csv", "summary.csv", "paired.csv",
                 "fairscheduler.xml"):
        shutil.copyfile(source / name, out / name)
    if (source / "packages.csv").is_file():
        shutil.copyfile(source / "packages.csv", out / "packages.csv")
    with gzip.open(out / "trial-records.jsonl.gz", "wt") as output:
        for _, trial in trials:
            output.write(json.dumps(trial, separators=(",", ":")) + "\n")
    with gzip.open(out / "spark-events.jsonl.gz", "wt") as output:
        for path, trial in trials:
            for log in trial["event_logs"]:
                for event in events_from(source / log):
                    row = {"trial": path.parent.name, **event}
                    output.write(json.dumps(row, separators=(",", ":")) + "\n")
    logs = [(f"rapl-node-{i}-samples.txt.gz", path)
            for i, (_, path, _) in enumerate(manifest.get("rapl_node") or [], 1)]
    if manifest["rapl_log"]:
        logs.append(("rapl-samples.txt.gz", manifest["rapl_log"]))
    for name, path in logs:
        start = min(trial["wall_start_ns"] for _, trial in trials) - 10**9
        finish = max(trial["wall_end_ns"] for _, trial in trials) + 10**9
        with Path(path).open() as sampler, gzip.open(out / name, "wt") as output:
            for line in sampler:
                if not line.endswith("\n"):
                    break
                epoch_ns = int(line.split()[0])
                if start <= epoch_ns <= finish:
                    output.write(line)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    archive(args.source, args.out)
