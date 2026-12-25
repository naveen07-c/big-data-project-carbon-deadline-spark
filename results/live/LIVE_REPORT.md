# BD-01 Live Experiment — Real Spark + FAIR Pools + Real India CI Trace (2026-12-25)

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

| Arm | Scheduler | Flex gate | Critical wall | Flex wall | Total CO₂ (modelled) |
|---|---|---|---|---|---|
| fifo | FIFO (default) | none | 9.55 s | 21.07 s | **0.198 g** |
| fair | FAIR pools (critical w=1000, flex w=1) | none | 8.82 s | 20.37 s | **0.189 g** |
| bd01 | FAIR pools + policy gate | flex held to 04:00Z | **3.68 s** | 16.88 s | **0.110 g** |

Stage evidence: 6 real Spark stages/arm; stage-duration sums 30.3 / 29.1 / 20.5 s
(fifo/fair/bd01) parsed from the committed event logs via the existing
`integration.spark_harness` parser + `scheduler.listener_hook`.

**Policy:** after the FIFO arm (profiling), `scheduler.carbon_policy.plan_deferrals`
planned on the real trace (durations warped ×600; long non-deferrable anchor stage
sets makespan, cf. the overnight-scan story in `scripts/demo_e2e.py`) returned
`flex: defer_until 2026-12-25T04:00Z, expected CI 658.63` (lowest-CI window inside
59,359 s slack). The flex *submission* was physically held until the warped clock
reached that epoch (~72 s real); the critical job ran immediately in the critical
pool (event log order: `critical ×3`, then `carbon_flex ×6`).

**Result:** flex-job CO₂ **0.086 g vs 0.136 g FIFO (−36.5%)**, deadline miss = false
(warped finish before the +20 h trace-time deadline). Decomposition of the flex
saving: CI effect 658.63/830.87 = **−20.7%** (pure counterfactual at FIFO wall:
0.108 g) × wall effect 16.88/21.07 s = −19.9% (flex runs uncontended after the
gate; in FIFO/FAIR it shares cores with critical). FAIR pools alone: −4.5% total
CO₂ and −7.6% critical latency vs FIFO — small here because shuffle barriers
between stages let later-job tasks run in gaps even under FIFO. The gate, not pool
weights, is the main mechanism — consistent with `report/`'s finding that Spark
has no public stage-deferral API.

## Trace (real, fetched live)

`https://api.energymap.in/v1/carbon/grid/intensity` — 24 hourly all-India points,
2026-12-24T05:00Z…2026-12-25T04:00Z, basis *modelled*, source `metered_npp`,
factor set CEA v22, confidence 0.6; peak 830.87 (16:00Z = 21:30 IST), trough
539.12 (07:00Z = 12:30 IST). Raw JSON + cleaned CSV (loaded via the repo's own
`data_pipeline.india_grid.load_clean_trace`) are committed. Note the endpoint is
live/modelled: the last point revised between fetches (631.2 → 658.63) during
this session.

## Energy accounting — the honest caveat

Per-job energy is **modelled at 28 W** (host package watts from the 2026-12-22
live RAPL record in `docs/PROGRESS.md`, ~25–30 W under compute on this host class),
*not* the contracts' 200 W default. True RAPL joules could not be read
non-interactively: `energy_uj` is `0400 root:root` and this session has no
passwordless sudo (`tools/rapl_live_validate.py` re-confirmed: same 4 domains
discovered, read refused, exit 2). `summary.json` records
`rapl_package.status = unavailable (PermissionError)` per arm. For true RAPL
joules on this machine, run the same script under sudo:

```bash
sudo /tmp/opencode/bd01live-venv/bin/python scripts/live_experiment.py
# venv (already built here): uv venv --python 3.12 /tmp/opencode/bd01live-venv &&
#   uv pip install pyspark==3.5.10 matplotlib   (with VIRTUAL_ENV set)
```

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
