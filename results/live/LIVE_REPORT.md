# BD-01 Live Experiment — Real Spark + FAIR Pools + Real India CI Trace (2026-12-25)

This is the archived peak-start demonstration. Its energy and CO₂ estimates
cover active job windows from one run per arm. The follow-up evaluates
[repeated TPC-DS trials and waiting energy](../../docs/REVIEW_RESULTS.md).

Host: this machine (12 cores, 14 GB RAM). Stack: OpenJDK 25.0.5.1 + CPython 3.12.8
(uv standalone venv) + PySpark/Spark **3.5.10**, `local[4]`. Script:
`scripts/live_experiment.py`. Raw evidence committed alongside this report
(`results.csv`, `summary.json`, `stage_rows_*.json`, per-arm Spark event logs,
`fairscheduler.xml`, plots).

## What actually ran

Three arms, same two real Spark jobs each arm: a long deferrable **flex** job
(shuffle-reduce + join, submitted first, via the `carbon_flex` pool where pools
exist) and a short **critical** job (submitted 1 s later, `critical` pool).
Jobs run concurrently from threads; per-job pool assignment is verified from the
raw event logs (`spark.scheduler.pool` in JobStart properties):

| Arm | Scheduler | Flex gate | Critical wall | Flex wall | Total CO₂ (RAPL-apportioned) |
|---|---|---|---|---|---|
| fifo | FIFO (default) | none | 9.5 s | 21.1 s | **0.147 g** |
| fair | FAIR pools (critical w=1000, flex w=1) | none | 8.86 s | 20.38 s | **0.143 g** |
| bd01 | FAIR pools + policy gate | flex held to 04:00Z | **3.59 s** | 16.91 s | **0.117 g** |

Stage evidence: 6 real Spark stages/arm; stage-duration sums 30.2 / 29.1 / 20.4 s
(fifo/fair/bd01) parsed from the committed event logs via the existing
`integration.spark_harness` parser + `scheduler.listener_hook`.

**Policy:** after the FIFO arm (profiling), `scheduler.carbon_policy.plan_deferrals`
planned on the real trace (durations warped ×600; long non-deferrable anchor stage
sets makespan, cf. the overnight-scan story in `scripts/demo_e2e.py`) returned
`flex: defer_until 2026-12-25T04:00Z, expected CI 658.63` (lowest-CI window inside
59,359 s slack). The flex *submission* was physically held until the warped clock
reached that epoch (~72 s real); the critical job ran immediately in the critical
pool (event log order: `critical ×3`, then `carbon_flex ×6`).

**Result (RAPL-measured):** flex-job CO₂ **0.092 g vs 0.101 g FIFO (−8.8%)**,
total CO₂ **0.117 g vs 0.147 g (−20.4%)**, deadline miss = false (warped finish
before the +20 h trace-time deadline). Measured socket energy over the union of
job windows: fifo 635 J / fair 619 J / bd01 611 J at a consistent ~30 W package
draw in all arms (matches the 2026-12-22 RAPL spin record on this host). So the
BD-01 win is almost entirely *placement* (flex energy at CI 658.63 instead of
830.87, −20.7% CI) plus critical-job isolation (3.59 s alone during the gate vs
9.5 s queued/contended), **not** less total energy. Per-job splits apportion the
measured arm total by the wall×28 W model (see caveats) — flex-alone windows draw
the full ~30 W socket, so flex-attributed joules rise when uncontended, eating
part of the CI gain (an earlier same-day run with purely modelled 28 W energy
claimed −36.5% flex CO₂; measurement corrected that overstatement).

FAIR pools alone: −2.7% total CO₂ and −6.8% critical latency vs FIFO — small here
because shuffle barriers between stages let later-job tasks run in gaps even
under FIFO. The gate, not pool weights, is the main mechanism — consistent with
`report/`'s finding that Spark has no public stage-deferral API.

## Trace (real, fetched live)

`https://api.energymap.in/v1/carbon/grid/intensity` — 24 hourly all-India points,
2026-12-24T05:00Z…2026-12-25T04:00Z, basis *modelled*, source `metered_npp`,
factor set CEA v22, confidence 0.6; peak 830.87 (16:00Z = 21:30 IST), trough
539.12 (07:00Z = 12:30 IST). Raw JSON + cleaned CSV (loaded via the repo's own
`data_pipeline.india_grid.load_clean_trace`) are committed. Note the endpoint is
live/modelled: the last point revised between fetches (631.2 → 658.63) during
this session.

## Energy accounting — RAPL measured (split privilege)

`energy_uj` sysfs is `0400 root:root`; Spark-as-root itself is broken on this
Java/Hadoop combination (`UserGroupInformation: getSubject is not supported`),
so privilege was split: the user approved a desktop polkit dialog (`pkexec`) to
run only `scripts/rapl_logger.py` as root (samples package+core counters every
0.25 s to a log), while Spark ran unprivileged. `live_experiment.py` with
`BD01_RAPL_LOG` integrates the unwrapped package counter over the **union of job
windows** per arm (fifo 635.3 J/21.1 s, fair 619.0 J/20.4 s, bd01 611.2 J/20.5 s;
~30 W in all arms) and apportions that measured arm total to jobs by their
wall×28 W modelled shares (`results.csv: energy_j` vs `energy_j_modelled28w`;
`summary.json: rapl_scale_vs_modelled28w`, sample counts). Sampler coverage was
verified before the run (587 samples over the experiment; first samples precede
the first job window).

Caveats: (1) socket RAPL includes the whole desktop host — background load adds
noise, n=1 run per arm; (2) per-job splits are apportionment, not per-job counter
reads (concurrent jobs share the socket); (3) the 28 W figure is retained only as
the apportionment key and for comparison with the earlier modelled-only run.
To reproduce measured energy: start the sampler (approve the polkit prompt),
then `BD01_RAPL_LOG=/tmp/opencode/rapl_samples.log /tmp/opencode/bd01live-venv/bin/python scripts/live_experiment.py`.

## Time warp (disclosed)

The 12 trace-hour deferral is compressed 600× (~72 s real) so the experiment fits
a session; execution durations and stage timings are real seconds. Warped epochs
are used only for CI lookup/deadline accounting and are labelled as such in
`results.csv` (`warped_start`, `deadline_miss_warped`).

## Not run (and why)

- **TPC-DS / HiBench:** HiBench is archived and supports Spark ≤ 3.1 (verified via
  GitHub API), incompatible with Spark 3.5.10; the TPC-DS spark-sql-perf fork was
  not run in this session (host disk had only ~1.3 GB free after installing
  PySpark). Workload here is spin+shuffle/join RDD stages — real Spark stages,
  not an official benchmark suite.
- **Cluster enforcement:** all arms are `local[4]` on one host. FAIR-pool files
  and submission gating are the same mechanisms a cluster uses, but multi-node
  executor-ramp behaviour was not exercised.
