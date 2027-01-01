from types import SimpleNamespace

import pytest

from contracts.interfaces import CarbonIntensityPoint, CarbonIntensityTrace
from experiments.live_sweep import Job, release_epoch, trace_with_coverage
from experiments.replay_sweep import replay
from experiments.sweep_metrics import account, mean_ci, rapl_samples


def trace(values):
    return CarbonIntensityTrace(points=[
        CarbonIntensityPoint(3600 * i, ci) for i, ci in enumerate(values)
    ])


def test_occupied_slot_keeps_immediate_execution_eligible():
    job = Job("flex", "q3", 0, True, 10)
    assert release_epoch("bd01", job, 0, trace([600, 700, 800]), 3600, {0}) == 0
    slots = set()
    cleaner = trace([800, 500, 700])
    assert release_epoch("bd01", job, 0, cleaner, 3600, slots) == 3600
    assert release_epoch("bd01", job, 0, cleaner, 3600, slots) == 0
    assert release_epoch("carbon_only", job, 0, cleaner, 3600, slots) == 3600


def test_contiguous_average_differs_from_start_intensity():
    job = Job("flex", "q3", 0, True, 3600)
    forecast = trace([700, 500, 1100, 1000])
    assert mean_ci(forecast, 0, 3600) == 600
    assert release_epoch("carbon_only", job, 0, forecast, 3600, set()) == 3600
    assert release_epoch("lwa", job, 0, forecast, 3600, set()) == 0


def test_trace_requires_real_horizon_or_explicit_repetition(tmp_path):
    path = tmp_path / "trace.csv"
    path.write_text("timestamp_epoch,carbon_intensity_gco2_per_kwh,zone,source\n" + "".join(
        f"{3600 * i},{500 + i},IN,test\n" for i in range(24)
    ))
    with pytest.raises(ValueError, match="cover"):
        trace_with_coverage(path, False, 23, 3600)
    wrapped, start = trace_with_coverage(path, True, 23, 3600)
    assert wrapped.ci_at(start + 3600) == 500


def test_package_accounting_charges_wait_and_conserves_job_allocation(tmp_path):
    path = tmp_path / "rapl.log"
    start = 50_000_000_000
    path.write_text("".join(f"{start + i * 10**9} {(900 + i * 600) % 1000}\n" for i in range(6)))
    samples = rapl_samples(path, 1000, start, start + 4 * 10**9)
    assert samples[-1][1] == 2400
    jobs = [
        dict(key="a", arrival_s=0, release_epoch=0, flexible=True, estimate_s=4,
             submit_ns=10**9, first_task_ns=10**9, end_ns=3 * 10**9),
        dict(key="b", arrival_s=0, release_epoch=0, flexible=False, estimate_s=4,
             submit_ns=2 * 10**9, first_task_ns=2 * 10**9, end_ns=4 * 10**9),
    ]
    args = SimpleNamespace(rapl_log=path, rapl_max_uj=1000, warp=1, slack_hours=0)
    result = account(jobs, start, 0, 0, trace([600, 600]), args)
    assert result["idle_j"] == pytest.approx(0.0006)
    assert result["energy_j"] == pytest.approx(0.0024)
    assert sum(job["attributed_energy_j"] for job in result["jobs"]) == pytest.approx(result["active_j"])


def test_replay_charges_idle_energy_before_last_job():
    actual = trace([900, 500, 500])
    jobs = [Job("job", "q3", 0, True, 180)]
    fifo = replay("fifo", 0, actual, actual, jobs, 3600, 28, 8)
    bd01 = replay("bd01", 0, actual, actual, jobs, 3600, 28, 8)
    assert bd01["active_gco2"] < fifo["active_gco2"]
    assert bd01["gco2"] > fifo["gco2"]
    assert bd01["misses"] == 0


def test_idle_aware_gate_uses_predicted_carbon_cost_of_waiting():
    actual = trace([900, 500, 500])
    jobs = [Job("job", "q3", 0, True, 180)]
    charged = replay("bd01_idle_aware", 0, actual, actual, jobs, 3600, 28, 8)
    free = replay("bd01_idle_aware", 0, actual, actual, jobs, 3600, 28, 0)
    assert charged["gate_s"] == 0
    assert free["gate_s"] == 3600


def test_package_accounting_sums_distinct_package_streams(tmp_path):
    start = 50 * 10**9
    logs = []
    for name, power_uj in [("one", 600), ("two", 900)]:
        path = tmp_path / name
        path.write_text(f"{start} 0\n{start + 10**9} {power_uj}\n")
        logs.append((name, path, 10000))
    jobs = [dict(key="a", arrival_s=0, release_epoch=0, flexible=False, estimate_s=1,
                 submit_ns=0, first_task_ns=0, end_ns=10**9)]
    args = SimpleNamespace(rapl_log=None, rapl_node=logs, warp=1, slack_hours=0)
    result = account(jobs, start, 0, 0, trace([600, 600]), args)
    assert result["packages"]["one"]["energy_j"] == pytest.approx(0.0006)
    assert result["packages"]["two"]["energy_j"] == pytest.approx(0.0009)
    assert result["energy_j"] == pytest.approx(0.0015)
