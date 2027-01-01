"""Generate the review results tables and a figure from completed archives."""
import argparse
import csv
import json
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path

LABELS = {
    "fifo": "FIFO", "fair": "FAIR", "dsfs_energy": "DSFS-style",
    "carbon_only": "Carbon-only", "lwa": "Let's Wait Awhile", "bd01": "BD-01",
}


def read_csv(path):
    with path.open() as source:
        return list(csv.DictReader(source))


def table(heading, rows):
    def line(cells):
        return "| " + " | ".join(cells) + " |"

    return "\n".join([line(heading), line(["---"] * len(heading)), *(line(row) for row in rows)])


def mean_sd(row, name, digits=2):
    mean = float(row[f"{name}_mean"])
    sd = row[f"{name}_sd"]
    return f"{mean:.{digits}f} ± {float(sd):.{digits}f}" if sd else f"{mean:.{digits}f}"


def live_tables(sweep):
    rows = read_csv(sweep / "summary.csv")
    pooled = {r["arm"]: r for r in rows if r["hour"] == "all"}
    heading = ["Arm", "n", "Package J", "Idle J", "g CO₂", "Query time s", "Queue s",
               "Misses / trial", "Paired saving %"]
    primary = [
        [LABELS[arm], row["n"], mean_sd(row, "energy_j"), mean_sd(row, "idle_j"),
         mean_sd(row, "gco2", 5), mean_sd(row, "job_runtime_s"), mean_sd(row, "queue_s"),
         mean_sd(row, "deadline_misses"), mean_sd(row, "saving_pct", 1)]
        for arm in LABELS if (row := pooled.get(arm))
    ]
    hourly = []
    origin = datetime.fromtimestamp(json.loads((sweep / "manifest.json").read_text())["trace_start_epoch"],
                                    tz=timezone(timedelta(hours=5, minutes=30)))
    for row in sorted((r for r in rows if r["arm"] == "bd01" and r["hour"] != "all"),
                      key=lambda row: int(row["hour"])):
        day = origin + timedelta(hours=int(row["hour"]))
        hourly.append([day.strftime("%d %b %H:%M"), row["n"], mean_sd(row, "gco2", 5),
                       mean_sd(row, "saving_pct", 1), f"{float(row['saving_pct_min']):.1f}",
                       f"{float(row['saving_pct_max']):.1f}"])
    return heading, primary, hourly, pooled


def plot(results, target):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    pairs = [row for row in read_csv(results / "live_repeats/paired.csv") if row["arm"] == "bd01"]
    replay = [row for row in read_csv(results / "hourly_replay.csv") if row["arm"] == "bd01"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.1), layout="constrained")
    ax = axes[0]
    hours = sorted({int(p["hour"]) for p in pairs})
    for i, hour in enumerate(hours):
        values = sorted(float(p["saving_pct"]) for p in pairs if int(p["hour"]) == hour)
        offsets = [(j - (len(values) - 1) / 2) * .075 for j in range(len(values))]
        ax.scatter([i + offset for offset in offsets], values, color="#166f78", s=21, alpha=.8)
        ax.hlines(statistics.mean(values), i - .25, i + .25, color="#142c40", lw=2.5)
    ax.set_xticks(range(len(hours)), [f"{(10 + h) % 24:02}:30" for h in hours])
    ax.set(xlabel="Trace start time (IST)", ylabel="Paired CO₂ savings vs FIFO (%)",
           title="Live Spark · five trials per start")
    ax.axhline(0, color="#929aa6", lw=.9)
    ax.grid(axis="y", alpha=.2)
    ax = axes[1]
    for mode, label, color in [("perfect", "Perfect foresight", "#166f78"),
                               ("day_lag", "Previous-day forecast", "#c46435")]:
        rows = [r for r in replay if r["forecast"] == mode]
        ax.plot(range(len(rows)), [float(r["saving_pct"]) for r in rows], color=color, label=label)
    ax.axhline(0, color="#929aa6", lw=.9)
    ax.set_xticks([0, 6, 12, 18, 23], ["10:30", "16:30", "22:30", "04:30", "09:30"])
    ax.set(xlabel="Trace start time (IST)", ylabel="Modelled CO₂ savings vs FIFO (%)",
           title="India replay · 24 hourly starts")
    ax.grid(axis="y", alpha=.2)
    ax.legend(frameon=False, fontsize=8)
    fig.savefig(target, dpi=165)


def generate(results, markdown):
    heading, primary, hourly, pooled = live_tables(results / "live_repeats")
    bd = pooled["bd01"]
    live = results / "live_repeats"
    manifest = json.loads((live / "manifest.json").read_text())
    expected = len(manifest["hours"]) * manifest["repeats"]
    if int(bd["n"]) != expected:
        raise ValueError("Live archive does not contain the complete paired experiment")
    plot(results, results / "start_time_savings.png")
    day = read_csv(results / "live_day/summary.csv")
    day_rows = [
        [LABELS[row["arm"]], mean_sd(row, "energy_j"), mean_sd(row, "idle_j"),
         mean_sd(row, "gco2", 5), mean_sd(row, "turnaround_s"), mean_sd(row, "deadline_misses", 0)]
        for row in day if row["hour"] == "all"
    ]
    replay = read_csv(results / "replay_summary.csv")
    zero = read_csv(results / "zero_idle/replay_summary.csv")
    replay_rows = []
    for row in replay:
        if row["arm"] != "bd01" or row["slack_h"] != "4" or row["flexible_share"] != "0.5":
            continue
        key = tuple(row[k] for k in ("zone", "forecast", "slack_h", "flexible_share"))
        zero_row = next(r for r in zero if r["arm"] == "bd01"
                        and tuple(r[k] for k in ("zone", "forecast", "slack_h", "flexible_share")) == key)
        idle_aware = next(r for r in replay if r["arm"] == "bd01_idle_aware"
                          and tuple(r[k] for k in ("zone", "forecast", "slack_h", "flexible_share")) == key)
        replay_rows.append([
            row["zone"], row["forecast"], row["n"], f"{float(row['saving_mean']):.2f}",
            f"{float(row['active_saving_mean']):.2f}", f"{float(zero_row['saving_mean']):.2f}",
            f"{float(idle_aware['saving_mean']):.2f}",
        ])
    gate = json.loads((results / "workflow.json").read_text())
    source = f"""# BD-01 review results

## Repeated Spark trials

Six sampled launch times across the 24-hour trace window beginning at 10:30 IST on 24 December × five repeats × six arms produced **{expected * len(pooled)} live trials** on TPC-DS SF1 (q3 and q42). Within a trial, the package measurement includes energy from first arrival through final completion. Values are mean ± sample SD, and positive paired savings favor the arm over FIFO. Query runtime is measured from submission to result return. Queue time is measured from eligibility to first Spark task.

{table(heading, primary)}

BD-01's mean paired savings were **{float(bd['saving_pct_mean']):.1f}%** against FIFO, with a median of {float(bd['saving_pct_median']):.1f}% and observed values from {float(bd['saving_pct_min']):.1f}% to {float(bd['saving_pct_max']):.1f}%. Mean no-query energy, which includes waiting, was {float(bd['idle_j_mean']):.2f} J per trial. It missed {round(float(bd['deadline_misses_mean']) * expected)} of {expected * manifest['jobs']} query deadlines, including {round(float(bd['flexible_misses_mean']) * expected)} flexible-query deadlines.

{table(['BD-01 start (IST)', 'n', 'g CO₂', 'Mean ± SD saving %', 'Min %', 'Max %'], hourly)}

![Start-time savings in the live experiment and replay](../results/review/start_time_savings.png)

## Mixed arrivals over a full trace day

A second live run placed twelve q3 and q42 arrivals over 23 trace hours from the 13-hour offset, with one run per arm. At 3,600× this is a compressed pilot. The Spark queries are SF1 and complete in seconds.

{table(['Arm', 'Package J', 'Idle J', 'g CO₂', 'Turnaround s', 'Misses / 12'], day_rows)}

The separate TPC-DS q3 workflow returned the same {gate['rows']} rows after a {gate['gate_s']:.2f} s gate at a persisted Parquet boundary. Forecast intensity at the boundary and planned release was {gate['ci_after_filter']:.2f} and {gate['ci_at_target']:.2f} g CO₂/kWh. Deadline miss was {str(gate['deadline_miss']).lower()}. It uses two Spark actions on one host.

## Multi-trace replay

Replay spans 8–31 December 2026 and includes all 24 start hours on the India review day. The previous-day India signal had a mean absolute error of 13.66 g CO₂/kWh across 552 matching hourly inputs. The archived NESO forecasts had a mean absolute error of 14.58 g CO₂/kWh over 943 paired half-hour observations. The table shows mean paired savings versus FIFO for 4 hours of slack and 50% flexible work. Column headings identify different energy accounting assumptions. The idle-aware policy estimates the carbon cost of the entire extra wait before deferring and was evaluated only in replay.

{table(['Grid', 'Forecast', 'Start windows', 'BD-01 at 8 W idle %', 'BD-01 active only %', 'BD-01 at 0 W idle %', 'Idle-aware at 8 W idle %'], replay_rows)}

In the original peak-start test, active-window CO₂ was 0.117 g for BD-01 and 0.147 g for FIFO. The flexible job's apportioned energy increased from 438.1 J to 504.1 J. The 20.4% reduction is specific to one controlled comparison at the archived trace peak and omits idle periods. The recorded legacy simulation gave 353.53 g for BD-01 and 353.71 g for the energy-only baseline.

## Evidence and scope

- [Live trial, per-query, and paired CSVs](../results/review/live_repeats/)
- [Full-day arrival run](../results/review/live_day/)
- [Hourly review-day replay](../results/review/hourly_replay.csv)
- [Multi-trace slack and flexible-share sweep](../results/review/replay_summary.csv)
- [Zero idle-power sensitivity](../results/review/zero_idle/replay_summary.csv)
- [Experiment protocol, provenance, and reproduction](REVIEW_PROTOCOL.md)

The live study used a shared single host and short SF1 queries. Package readings include other processes, and individual query emissions are attributed from package readings. RAPL captures CPU packages rather than total system electricity. The [native-stage follow-up](NATIVE_SPARK.md) separately verifies a Spark result-stage hold and sustained TPC-DS workloads on three co-located workers. Multi-minute individual queries and physical per-node measurements remain open.
"""
    markdown.write_text(source)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("markdown", type=Path)
    args = parser.parse_args()
    generate(args.results, args.markdown)
