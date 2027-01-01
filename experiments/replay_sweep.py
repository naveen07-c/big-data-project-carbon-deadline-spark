"""Counterfactual replay on historical actuals and out-of-sample forecasts."""
import argparse
import bisect
import heapq
import statistics
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from contracts.interfaces import CarbonIntensityPoint, CarbonIntensityTrace, energy_j_to_gco2
from data_pipeline.india_grid import load_clean_trace
from experiments.live_sweep import ARMS, release_epoch, scenario
from experiments.sweep_metrics import mean_ci, write_csv
from scheduler.carbon_policy import _candidate_starts

HOUR = 3600
REPLAY_ARMS = (*ARMS, "bd01_idle_aware")
REVIEW_ORIGIN = datetime(2026, 12, 24, 5, tzinfo=timezone.utc).timestamp()


def window(trace, epochs, start, finish, max_gap):
    left = bisect.bisect_right(epochs, start) - 1
    right = bisect.bisect_left(epochs, finish)
    if left < 0 or right == len(epochs):
        return None
    points = trace.points[left:right + 1]
    if any(b.epoch_s - a.epoch_s > max_gap for a, b in zip(points, points[1:])):
        return None
    return CarbonIntensityTrace(trace.zone, points, trace.source)


def idle_aware_release(job, start, forecast, slack_s, slots, busy_w, idle_w):
    arrival = start + job.arrival_s
    if not job.flexible or slack_s == 0:
        return arrival
    duration = job.estimate_s
    candidates = _candidate_starts(arrival, slack_s, forecast, HOUR)

    def predicted_cost(epoch):
        active = busy_w * duration * mean_ci(forecast, epoch, epoch + duration)
        wait = epoch - arrival
        idle = idle_w * wait * mean_ci(forecast, arrival, epoch) if wait else 0
        return active + idle, epoch

    allowed = [epoch for epoch in candidates if epoch == arrival or int(epoch // HOUR) not in slots]
    target = min(allowed, key=predicted_cost)
    if target > arrival:
        slots.add(int(target // HOUR))
    return target


def replay(arm, start, actual, forecast, jobs, slack_s, busy_w, idle_w, concurrency=2):
    slots = set()
    if arm == "bd01_idle_aware":
        pending = [(idle_aware_release(job, start, forecast, slack_s, slots, busy_w, idle_w), job)
                   for job in jobs]
    else:
        pending = [(release_epoch(arm, job, start, forecast, slack_s, slots), job) for job in jobs]
    active = []
    finished = []
    now = start
    while pending or active:
        while active and active[0][0] <= now:
            _, _, record = heapq.heappop(active)
            finished.append(record)
        eligible = [entry for entry in pending if entry[0] <= now]
        if arm == "dsfs_energy":
            eligible.sort(key=lambda entry: (-entry[1].estimate_s, entry[0], entry[1].key))
        else:
            eligible.sort(key=lambda entry: (entry[0], entry[1].key))
        for release, job in eligible[:concurrency - len(active)]:
            pending.remove((release, job))
            end = now + job.estimate_s
            deadline = start + job.arrival_s + job.estimate_s + (slack_s if job.flexible else 0)
            record = (now, end, now - release, release - start - job.arrival_s, end > deadline)
            heapq.heappush(active, (end, job.key, record))
        next_times = [epoch for epoch, _ in pending if epoch > now] if len(active) < concurrency else []
        if active:
            next_times.append(active[0][0])
        if next_times:
            now = min(next_times)
    union = []
    for begin, end, *_ in sorted(finished):
        if union and begin <= union[-1][1]:
            union[-1][1] = max(end, union[-1][1])
        else:
            union.append([begin, end])
    active_g = sum(energy_j_to_gco2((end - begin) * busy_w, mean_ci(actual, begin, end))
                   for begin, end in union)
    idle = [(start, union[0][0]), *((a[1], b[0]) for a, b in zip(union, union[1:]))]
    idle_g = sum(energy_j_to_gco2((end - begin) * idle_w, mean_ci(actual, begin, end))
                 for begin, end in idle if end > begin)
    return dict(gco2=active_g + idle_g, active_gco2=active_g, idle_gco2=idle_g,
                queue_s=statistics.mean(row[2] for row in finished),
                gate_s=statistics.mean(row[3] for row in finished),
                misses=sum(row[4] for row in finished))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--india", type=Path, required=True)
    parser.add_argument("--gb-actual", type=Path, required=True)
    parser.add_argument("--gb-forecast", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--busy-w", type=float, default=28)
    parser.add_argument("--idle-w", type=float, default=8)
    args = parser.parse_args()
    if not 0 <= args.idle_w <= args.busy_w or args.busy_w <= 0:
        parser.error("Power must be positive when active and no greater at idle")
    args.out.mkdir(parents=True, exist_ok=True)
    gb_forecast = load_clean_trace(str(args.gb_forecast))
    gb_forecast_epochs = [point.epoch_s for point in gb_forecast.points]
    grouped = defaultdict(list)
    hourly = []
    for path in (args.india, args.gb_actual):
        trace = load_clean_trace(str(path))
        epochs = [point.epoch_s for point in trace.points]
        step = HOUR if trace.zone == "IN" else HOUR // 2
        first_hour = int(epochs[0] // HOUR + 1) * HOUR
        for start in range(first_hour, int(epochs[-1]), HOUR):
            # A full arrival day, up to 8 h slack, plus a 1 h measurement margin.
            finish = start + 32 * HOUR
            actual = window(trace, epochs, start, finish, step)
            if not actual:
                continue
            if trace.zone == "IN":
                previous = window(trace, epochs, start - 24 * HOUR, finish - 24 * HOUR, step)
                forecast = (CarbonIntensityTrace(trace.zone, [
                    CarbonIntensityPoint(p.epoch_s + 24 * HOUR, p.ci_gco2_per_kwh)
                    for p in previous.points], "same hour on previous day") if previous else None)
                mode = "day_lag"
            else:
                forecast = window(gb_forecast, gb_forecast_epochs, start, finish, step)
                mode = "neso_archive"
            if not forecast:
                continue
            stamp = datetime.fromtimestamp(start, tz=timezone.utc)
            for slack_h in (0, 2, 4, 8):
                for share in (0.25, 0.50, 0.75):
                    jobs = scenario(12, share, 23 * HOUR, {"q3": 180, "q42": 120})
                    envelope = [
                        ("perfect", actual), (mode, forecast),
                    ]
                    fifo = replay("fifo", start, actual, actual, jobs, slack_h * HOUR,
                                  args.busy_w, args.idle_w)
                    for forecast_name, decisions in envelope:
                        for arm in REPLAY_ARMS:
                            outcome = fifo if arm == "fifo" else replay(
                                arm, start, actual, decisions, jobs, slack_h * HOUR,
                                args.busy_w, args.idle_w)
                            saving = 100 * (1 - outcome["gco2"] / fifo["gco2"])
                            active_saving = 100 * (1 - outcome["active_gco2"] / fifo["active_gco2"])
                            grouped[trace.zone, forecast_name, slack_h, share, arm].append(
                                (saving, active_saving, outcome["gate_s"], outcome["queue_s"], outcome["misses"]))
                            if (trace.zone == "IN" and REVIEW_ORIGIN <= start < REVIEW_ORIGIN + 24 * HOUR
                                    and slack_h == 4 and share == 0.5):
                                hourly.append(dict(start_utc=stamp.isoformat(), forecast=forecast_name,
                                                   arm=arm, saving_pct=saving,
                                                   active_saving_pct=active_saving, **outcome))
    summary = []
    for key, rows in sorted(grouped.items()):
        zone, forecast, slack_h, share, arm = key
        savings, active, gate, queue, misses = zip(*rows)
        summary.append(dict(zone=zone, forecast=forecast, slack_h=slack_h, flexible_share=share,
                            arm=arm, n=len(rows), saving_mean=statistics.mean(savings),
                            saving_sd=statistics.stdev(savings) if len(savings) > 1 else None,
                            saving_min=min(savings), saving_median=statistics.median(savings),
                            saving_max=max(savings), active_saving_mean=statistics.mean(active),
                            gate_s_mean=statistics.mean(gate), queue_s_mean=statistics.mean(queue),
                            misses_mean=statistics.mean(misses),
                            busy_w=args.busy_w, idle_w=args.idle_w))
    write_csv(args.out / "replay_summary.csv", summary)
    write_csv(args.out / "hourly_replay.csv", hourly)


if __name__ == "__main__":
    main()
