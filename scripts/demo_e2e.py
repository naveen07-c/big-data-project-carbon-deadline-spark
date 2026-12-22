#!/usr/bin/env python3
"""BD-01 cross-lane end-to-end demo (orchestrator, Phase 4 integration gate).

Wires the full stack: synthetic India-grid trace (Lane B data_pipeline) ->
8-stage Spark-ETL-style DAG -> BD-01 carbon+deadline policy (Lane A
scheduler/integration) -> execution simulation -> three baselines (Lane B)
-> aggregation + plots (Lane B experiments). Asserts contract invariants.

Demo story: the job starts at the UTC-noon CI peak. Critical stages (including
an overnight compliance scan that forms the long pole) must run ASAP; the
big deferrable shuffle stage (s4, 900 W, the largest energy consumer) has
~12.8 h of slack and a 14 h deadline, so the policy shifts it into the
nightly CI trough -> double-digit % carbon reduction vs FIFO with zero
deadline misses. naive_carbon deliberately breaks deadlines (it is the
foil); dsfs_energy orders by energy only (no CI lookahead).

Deterministic: fixed epoch (2026-12-22 12:00 UTC = CI peak of the synthetic
daily cycle), no randomness, no network.
"""
import os
import sys

REPO = "/home/naveen/big-data-project-carbon-deadline-spark"
sys.path.insert(0, REPO)
os.chdir(REPO)

from contracts.interfaces import (  # noqa: E402
    RESULTS_COLUMNS, CarbonIntensityTrace, DAGSpec,
    JobResult, StageSpec, energy_j_to_gco2,
)
from data_pipeline.india_grid import make_synthetic_trace  # noqa: E402
from scheduler.dag import parse_dag, topological_sort, detect_cycle  # noqa: E402
from scheduler.critical_path import compute_slack, classify_critical  # noqa: E402
from scheduler.carbon_policy import plan_deferrals  # noqa: E402
from integration.pipeline import run_bd01_pipeline  # noqa: E402
from baselines import fifo, dsfs_energy, naive_carbon  # noqa: E402
from experiments.aggregate import summarize, results_to_csv  # noqa: E402
from experiments.plots import make_plots  # noqa: E402

OUT_DIR = os.path.join(REPO, ".agent-ops", "reports", "e2e_demo")
os.makedirs(OUT_DIR, exist_ok=True)

# T0 = 2026-12-22 12:00:00 UTC -> fractional day 0.5 -> sin(pi - pi/2) = +1
# -> CI at its daily peak (base+amplitude = 550). Trough (250) at UTC
# midnight = T0 + 12 h.
T0 = 1797940800.0
H = 3600.0

# stage_id: (duration_s, power_w, deferrable, deadline_offset_s_or_None)
STAGES = [
    ("s0_ingest",    120.0, 400.0, False, None),       # critical: chain head
    ("s1_parse",     300.0, 500.0, True,  2 * H),      # critical (long pole via s7)
    ("s2_clean",     180.0, 450.0, True,  3 * H),      # slack ~120 s
    ("s3_join",      240.0, 700.0, False, 5 * H),      # critical
    ("s4_aggregate", 600.0, 900.0, True, 14 * H),      # BIG shuffle: deferrable, big slack
    ("s5_report",    120.0, 300.0, True, 16 * H),      # deferrable
    ("s7_deep_scan", 46800.0, 50.0, False, None),      # overnight compliance scan: long pole
    ("s6_archive",   90.0, 400.0, False, None),        # critical: chain tail
]
EDGES = [
    ("s0_ingest", "s1_parse"), ("s0_ingest", "s2_clean"),
    ("s1_parse", "s3_join"), ("s2_clean", "s3_join"),
    ("s3_join", "s4_aggregate"), ("s3_join", "s5_report"),
    ("s3_join", "s7_deep_scan"),
    ("s4_aggregate", "s6_archive"), ("s5_report", "s6_archive"),
    ("s7_deep_scan", "s6_archive"),
]


def build_demo_dag() -> DAGSpec:
    stages = [
        StageSpec(sid, num_tasks=4, est_duration_s=dur, deferrable=defer,
                  deadline_s=(None if dl is None else T0 + dl),
                  energy_j=dur * pw)
        for sid, dur, pw, defer, dl in STAGES
    ]
    spec = {"stages": [
        {"stage_id": s.stage_id, "num_tasks": s.num_tasks,
         "est_duration_s": s.est_duration_s, "deadline_s": s.deadline_s,
         "deferrable": s.deferrable, "energy_j": s.energy_j} for s in stages
    ], "edges": EDGES}
    return parse_dag(spec)


def simulate_bd01(plan, dag: DAGSpec, durations, trace, now: float) -> JobResult:
    """Execute the plan on the simulated cluster; return a JobResult.

    CI accounting MIRRORS baselines/fifo.py exactly (CI at each stage's
    execution-window midpoint; avg_ci = duration-weighted midpoint CIs over
    the wall span) so the only difference vs the baselines is the schedule
    itself. Capacity model: stages start as soon as predecessors finish
    (Spark-like stage parallelism, matching the plan's makespan semantics);
    FIFO serializes in topo order by its own design.
    """
    end = {}
    start = {}
    total_e = total_g = 0.0
    ci_weighted = 0.0
    deadline_met = True
    for sid in topological_sort(dag):
        stage = dag.get_stage(sid)
        decision = plan.decision_for(sid)
        earliest = now
        if decision is not None:
            if decision.action == "defer_until" and decision.defer_until_epoch:
                earliest = max(earliest, decision.defer_until_epoch)
            if not stage.deferrable and decision.action != "run_now":
                raise AssertionError(f"non-deferrable {sid} was deferred!")
        for p in dag.parents(sid):
            earliest = max(earliest, end[p])
        start[sid] = earliest
        end[sid] = earliest + durations[sid]
        e_j = stage.energy_j if stage.energy_j is not None else durations[sid] * 500.0
        mid = earliest + durations[sid] / 2.0  # midpoint CI, same as baselines
        ci = trace.ci_at(mid)
        total_e += e_j
        total_g += energy_j_to_gco2(e_j, ci)
        ci_weighted += ci * durations[sid]
        if stage.deadline_s is not None and end[sid] > stage.deadline_s:
            deadline_met = False
    makespan = max(end.values()) - now
    run_span = max(end.values()) - min(start.values())
    avg_ci = ci_weighted / run_span if run_span > 0 else trace.ci_at(now)
    return JobResult(job_id="bd01-demo", scheduler="bd01_carbon_deadline",
                     wall_s=makespan, energy_j=total_e, gco2_total=total_g,
                     deadline_s=None, deadline_met=deadline_met, avg_ci=avg_ci)


def main() -> int:
    print(f"=== BD-01 e2e demo | T0={T0} (2026-12-22 12:00 UTC, CI peak) ===")
    trace = make_synthetic_trace(T0, hours=48.0, resolution_s=900.0)
    assert isinstance(trace, CarbonIntensityTrace) and len(trace.points) > 0
    ci_now = trace.ci_at(T0)
    ci_trough = trace.ci_at(T0 + 12 * H)
    print(f"trace: {len(trace.points)} points, res={trace.resolution_s():.0f}s, "
          f"CI(now)={ci_now:.1f}, CI(T0+12h)={ci_trough:.1f} gCO2/kWh")
    assert ci_now > ci_trough, "demo premise: start near peak"

    dag = build_demo_dag()
    assert not detect_cycle(dag)
    durations = {s.stage_id: s.est_duration_s for s in dag.stages}
    order = topological_sort(dag)
    slack = compute_slack(dag, durations)
    critical = classify_critical(dag, durations)
    print("topo order:", order)
    print("slack (h):", {k: round(v / 3600, 2) for k, v in slack.items()})
    print("critical:", sorted(k for k, v in critical.items() if v))
    assert slack["s4_aggregate"] > 12 * H, "demo premise: s4 needs trough-reachable slack"

    # --- BD-01 via the frozen pipeline entrypoint ---
    plan = run_bd01_pipeline(dag, durations, trace, T0)
    print(f"\nBD-01 plan: {len(plan.decisions)} decisions, "
          f"expected {plan.total_expected_gco2:.2f} gCO2 / "
          f"{plan.total_expected_energy_j/1e6:.3f} MJ, "
          f"makespan {plan.makespan_s/3600:.2f}h, misses={plan.deadline_misses}")
    assert plan.deadline_misses == 0, "BD-01 must not miss deadlines in this demo"
    assert abs(plan.total_expected_gco2
               - sum(d.expected_gco2 for d in plan.decisions)) < 1e-6
    for d in plan.decisions:
        st = dag.get_stage(d.stage_id)
        print(f"  {d.stage_id:14s} {d.action:12s} slack={d.slack_s/3600:6.2f}h "
              f"critical={str(d.critical):5s} ci={d.expected_ci:6.1f} "
              f"start=+{(d.defer_until_epoch - T0) if d.defer_until_epoch else 0:>7.0f}s "
              f"dl={'-' if st.deadline_s is None else f'{(st.deadline_s - T0)/3600:.0f}h'}")
    s4 = plan.decision_for("s4_aggregate")
    assert s4 is not None and s4.action == "defer_until", \
        "demo premise: the big deferrable shuffle stage must shift off-peak"

    # sanity: policy called directly must agree with the pipeline
    plan2 = plan_deferrals(dag, durations, trace, T0)
    assert plan2.total_expected_gco2 <= plan.total_expected_gco2 + 1e-6

    # --- Baselines (Lane B) ---
    results = [fifo.run(dag, durations, trace, T0),
               dsfs_energy.run(dag, durations, trace, T0),
               naive_carbon.run(dag, durations, trace, T0)]
    bd01 = simulate_bd01(plan, dag, durations, trace, T0)
    fifo_g = next(r for r in results if r.scheduler == "fifo").gco2_total
    bd01.carbon_reduction_pct = 100.0 * (fifo_g - bd01.gco2_total) / fifo_g
    results.append(bd01)

    for r in results:
        print(f"  {r.scheduler:24s} wall={r.wall_s/3600:6.2f}h E={r.energy_j/1e6:7.3f}MJ "
              f"CO2={r.gco2_total:8.2f}g miss={not r.deadline_met} "
              f"red={('%.1f%%' % r.carbon_reduction_pct) if r.carbon_reduction_pct is not None else '-'}")
    assert bd01.deadline_met, "simulated BD-01 run must meet all deadlines"
    assert bd01.gco2_total < fifo_g, "BD-01 must beat FIFO on carbon"

    # --- Aggregation + plots (Lane B experiments) ---
    summaries = summarize(results)
    assert set(summaries) >= {r.scheduler for r in results}
    csv_path = os.path.join(OUT_DIR, "results.csv")
    results_to_csv(results, csv_path)
    with open(csv_path) as f:
        header = f.readline().strip().split(",")
    assert header == RESULTS_COLUMNS, f"CSV header mismatch: {header}"
    pngs = make_plots(summaries, results, OUT_DIR)
    for p in pngs:
        assert os.path.exists(p) and os.path.getsize(p) > 0, f"plot missing: {p}"

    print(f"\n=== SUMMARY ===")
    for sched, s in sorted(summaries.items()):
        print(f"  {sched}: {s}")
    print(f"\nBD-01 carbon reduction vs FIFO: {bd01.carbon_reduction_pct:.1f}%")
    print(f"deadline-miss rates: " + ", ".join(
        f"{k}={s.get('deadline_miss_rate')}" for k, s in sorted(summaries.items())))
    print(f"artifacts: {csv_path}")
    for p in sorted(pngs):
        print(f"  {p}")
    print("\nDEMO OK: all contract invariants + demo premises held.")
    return 0


if __name__ == "__main__":
    sys.exit(main())