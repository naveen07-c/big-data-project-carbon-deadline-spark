# BD-01 Cluster Runbook — Spark 3.5 Runs, RAPL Ground Truth, Real CI Traces

Status: harness built and unit-tested (2026-12-22). This runbook covers the two
phases that cannot complete on the orchestration host: (1) RAPL live validation
(needs root on bare metal), (2) real cluster runs with HiBench/TPC-DS workloads.

## 0. What exists today (verified on this host)

- Full BD-01 stack implemented and green: scheduler (DAG/critical-path/carbon
  policy), profiler + SparkListener hook (duck-typed, no pyspark import),
  integration pipeline + Spark driver (FAIR XML, executor ramp), telemetry
  (RAPL reader, stage CSV logger), data pipeline (India grid traces, smart
  city, DSFS), baselines (FIFO/DSFS-energy/naive-carbon), experiments
  (aggregate, plots). 268 tests passing; see docs/PROGRESS.md.
- `integration/spark_harness.py` — bridges a live Spark job to the BD-01 stack:
  event-log parsing (lenient: nested/flat/legacy shapes), feeds the REAL
  `SparkStageListenerHook`, builds the DAG from a workload manifest, runs
  `run_bd01_pipeline` vs the FIFO baseline on identical real durations, and
  writes results.csv / summary.json / fairscheduler.xml / executor_plan.json /
  stage_energy.csv / plots / demo_report.md. Unit-tested (11 tests,
  `tests/lane_a/test_spark_harness.py`).
- `tools/rapl_live_validate.py` — live RAPL validation against real sysfs
  counters (domain discovery works unprivileged; counter reads need root).

Honesty labels used everywhere: durations/task-counts are REAL from the event
log; energy is the contract's simulated model (`duration_s * 200 W`) until RAPL
ground truth is collected; CI is the synthetic India daily pattern until real
energymap.in traces are loaded.

## 1. RAPL live validation (needs root — one command, run manually)

On this host `energy_uj` is mode 0400 root:root and passwordless sudo is not
configured, so the privileged read must be run by a human:

```bash
sudo -E /usr/bin/python3 /home/naveen/big-data-project-carbon-deadline-spark/tools/rapl_live_validate.py --seconds 5
```

What it does: discovers RAPL domains (this host: package-0, core, uncore, psys),
takes a baseline snapshot, applies a built-in CPU spin load for --seconds,
computes wraparound-aware deltas via `telemetry.rapl_reader` and average power,
cross-checks `power_w()`, and sanity-bounds results (0.2–400 W).

Exit codes: 0 pass · 2 permission denied (not root) · 3 no domains ·
4 stuck/implausible counters (driver/hardware issue).

On success, record measured idle+load wattage per domain in
docs/PROGRESS.md and use it to calibrate the 200 W default in
`SparkStageListenerHook(power_w=...)` / StageSpec.energy_j predictions for this
hardware class.

For continuous stage-level RAPL during Spark runs on bare metal: run the
validator alongside, or extend the harness with a RAPL-reading listener that
snapshots `intel-rapl:0/energy_uj` at stage boundaries (delta per stage =
attributed energy; remember the CPU-time-proportional attribution caveat for
memory-bound shuffle stages — research report §2).

## 2. Local Spark verification (this host, no root)

Prereqs found on this host: OpenJDK 25 (`/usr/bin/java`), Python 3.14,
12 cores, ~5 GB free RAM, Docker available (user in docker group).

```bash
cd /home/naveen/big-data-project-carbon-deadline-spark
python3 -m venv .venv-spark
.venv-spark/bin/pip install pyspark==3.5.10 matplotlib
# Layer-1 demo (no Spark needed):
.venv-spark/bin/python -m integration.spark_harness --skip-spark \
    --out experiments/results/demo-synthetic
# Real local-mode Spark run (stage-heavy synthetic workload, event log on):
.venv-spark/bin/python -m integration.spark_harness --master "local[4]" \
    --work-seconds 2 --out experiments/results/demo-local
```

VERIFIED findings (2026-12-22, this host):
- **Working stack: Spark 3.5.10 + OpenJDK 25 + CPython 3.12.8** (uv
  standalone build). Java 25 is fine for driver+workers.
- **CPython 3.14 SEGFAULTS Spark 3.5.10** when closures execute (JVM-side
  crash, rc=139, no hs_err; SparkContext start/stop alone survives). Do not
  use 3.14 for Spark 3.5 workloads. Fix used: `uv venv --python 3.12
  .venv-spark312`; pyspark+py4j are pure-Python (copied from the 3.14 venv;
  a fresh `uv pip install pyspark==3.5.10 matplotlib` also works).
- **Pin the worker interpreter**: the JVM resolves `python` from PATH, so
  without `PYSPARK_PYTHON` pointing at the driver's venv you get
  PYTHON_VERSION_MISMATCH (or a 3.14 worker crash). The harness now pins
  `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` to `sys.executable` automatically.
- **Real event-log schema** (Spark 3.5.10, captured): stage fields nest under
  `"Stage Info"`; the task-count key is **`"Number of Tasks"`** (the
  listener-API name `Num Tasks` does NOT appear in the JSON log). The harness
  parser accepts both; durations/times parse from `Submission Time` /
  `Completion Time` (ms) inside `Stage Info`.
- Verified demo run: `--master local[2] --work-seconds 2` → 4 real stages
  (4.95/0.26/4.49/4.15 s), 3/3 manifest-mapped, 13 artifacts in
  experiments/results/demo-local, suite of 13 harness tests green.
- Keep `local[N]` cores ≤ 6 and driver memory modest (~2g) given ~4 GB free
  disk / 5 GB free RAM.
- Artifacts land in the --out dir; demo_report.md carries the honesty labels.

## 3. Real cluster runs (HiBench / TPC-DS)

Target per README/research report: Spark 3.5, India grid CI traces, RAPL energy,
metrics = gCO2/job, RAPL Joules, deadline-miss rate, makespan, carbon-reduction
%, scheduler overhead.

### 3.1 Hardware/class
- Bare-metal nodes required for RAPL ground truth (public clouds hide RAPL —
  research report §2, Moawad et al. caveat). K8s fallback: Kepler pod energy
  attribution (CPU-time share; mis-charges memory-bound shuffles — quantify
  with HiBench sleep/repartition workloads).
- Single-node pseudo-cluster is acceptable for the course deadline: local[*] or
  standalone master+worker on one box still produces real event logs, real
  stage timings, and real RAPL deltas.

### 3.2 Workload choice (verified constraints)
- HiBench is ARCHIVED and supports Spark ≤ 3.1 → incompatible with Spark 3.5
  without patching (research report §4). Use its `sleep`/`repartition` workload
  ideas hand-rolled (the harness workload already does stage-heavy spins).
- TPC-DS on Spark 3.5: use the KubedAI fork of spark-sql-perf
  (github.com/KubedAI/spark-sql-perf) — build the jar with sbt or take a
  release artifact, then `spark-submit --jars spark-sql-perf-assembly.jar ...`.
  (Not on PyPI — verified `pip index versions spark-sql-perf` → no dist.)
- Deadlines: attach `deadline_s` per StageSpec from the benchmark's expected
  runtime (e.g. p50 of 10 FIFO runs × 1.3 slack) so the deferral policy has
  real constraint semantics.

### 3.3 Carbon traces (real data)
- energymap.in (India Energy Atlas): hourly CI 2019–2026 for 35 Indian zones +
  15-min near-real-time national CI (beta). Download as CSV with columns
  `timestamp_epoch,zone,carbon_intensity_gco2_per_kwh,source` (CARBON_TRACE_
  COLUMNS contract) → `data_pipeline.india_grid.load_clean_trace(path)`.
- Electricity Maps API: 5/15/60-min CI, Indian zones IN, IN-WE/SO/NO/EA/NE,
  72-h forecasts (real-time values preliminary).
- Fallback with no trace: CEA FY2025-26 EF = 675 gCO2/kWh
  (`contracts.interfaces.INDIA_CEA_EF_GCO2_PER_KWH`). State provenance + EF
  vintage in every results table (research report risk #3).

### 3.4 Enforcing carbon-aware deferrals on real Spark
Spark has NO public API to reorder DAGScheduler stage submission (research
report §1). Supported levers, in order of preference:
1. FAIR scheduler pools: harness writes `fairscheduler.xml` from the BD-01 plan
   (critical stages → weight 1000 pool, carbon-flex → weight 1 pool); set
   `spark.scheduler.allocation.file`.
2. Executor-count modulation: harness writes `executor_plan.json`
   ((start_epoch, executor_count) ramp); drive dynamic allocation requests from
   it (`ExecutorAllocationClient.requestTotalExecutors()`), modeling the
   exponential ramp (1,2,4,8…).
3. `ExternalClusterManager` SPI (custom master URL, e.g. `carbonsched://`) for
   true deferral — only if 1+2 prove insufficient; PCAPS forked Spark for this
   (arXiv:2502.09717, 32.9% carbon reduction on 100-node K8s).

### 3.5 Run protocol (per configuration)
1. Baseline: FIFO (`--master` cluster/standalone, eventLog on, 3+ repeats).
2. DSFS-energy and naive-carbon baselines via `baselines.*.run` on the captured
   profiles (harness Layer 1) — no cluster time needed.
3. BD-01: `run_bd01_pipeline` on the same profiles → FAIR xml + executor plan →
   re-run with `spark.scheduler.allocation.file` + ramp driver.
4. Collect: event logs (durations), RAPL deltas (energy), CI trace (carbon),
   deadlines (miss rate) → `experiments.aggregate.summarize` + `make_plots`.
5. Report carbon-reduction % vs FIFO, makespan penalty, scheduler overhead;
   sensitivity to CI error (CarbonScaler-style) if time permits.

## 4. Known gaps / follow-ups
- Harness manifest matching is name-pattern based; for TPC-DS queries, extend
  the manifest from the query plan's stage names (or map by stage ordinal).
- Energy attribution per stage from RAPL needs boundary snapshots (stage
  start/end epoch ↔ counter deltas); the hook currently models energy.
- No deadline enforcement loop yet in local mode (deferrals are planned, not
  executed) — cluster runs with FAIR pools are the enforcement path (§3.4).
