# BD-01 Explained — How the Project Was Built, Folder by Folder, File by File

A plain-language walkthrough of **BD-01: Carbon- and Deadline-Aware Task
Scheduling for Apache Spark**. Written so you can read it start-to-finish and
explain the whole project to someone else.

---

## 1. The project in one breath

Spark breaks a big job into small pieces called **stages**. The electricity
that powers the machines gets cleaner and dirtier hour by hour (its
**carbon intensity**, I(t)). BD-01 is a scheduler that **postpones the stages
that can wait until the electricity is cleaner — but never so long that a
deadline is missed** — and then measures how much CO2, energy, and time that
saved compared to dumb "just run everything now" scheduling.

## 2. The analogy (for explaining to others)

Think of a delivery company with one day of packages.

- Some packages are **urgent** (a surgery kit must arrive by noon). Delaying
  them breaks a promise. In Spark terms: stages on the **critical path**.
- Some packages **can wait** (tomorrow's catalog prints). In Spark terms:
  stages with **slack** — room to move.
- The power grid is like traffic: sometimes clean, sometimes dirty. BD-01
  shifts the "can wait" packages into the clean windows.
- Then you compare three delivery strategies — run-everything-now (FIFO),
  energy-only, and carbon-only-but-careless — against BD-01, and count the
  grams of CO2, the joules, and whether anything arrived late.

That's the whole project: **a policy + the measurement rig around it.**

---

## 3. How it was built — step by step

### Step 0 — The research phase (before any code)

The project started as an academic write-up. That phase produced:

- `docs/00_scope.md` … `docs/04_section_contracts.md` — the literature
  review's working papers: scope, hard facts traced to sources, a
  claim→evidence table, the argument map, and per-section contracts.
- `docs/literature_review.md` (+ Word versions stored as `.docx.b64`) — the
  finished literature review on carbon-aware scheduling (Nov 2025–2026).
- `report/implementation_research.md` — the engineering-level research: how
  Spark internals work, what's measurable (RAPL), which carbon APIs exist,
  and an architecture proposal. Every claim cited; unconfirmable claims
  flagged `[UNVERIFIED]`.
- `report/implementation_summary.md` — the decision-ready distillation.
- `sources/` — verification that every cited paper is real.
- `scripts/` — helpers that built/checked the write-ups (citation links,
  DOCX generation, BD-36 style matching, source verification) plus
  `demo_e2e.py`, a cross-lane end-to-end demo used later.

Why this mattered: the implementation phase refused to guess. Every design
choice in the code traces back to a cited fact in these documents.

### Step 1 — Freeze the contracts before writing any code

`contracts/interfaces.py` is a single file that defines **every data shape
the system shares**: CSV column names, function signatures, JSON payload
keys, energy↔carbon conversion rules. It was written and committed FIRST
("Phase 0, contract-first rule") and then **frozen**.

Why: two work crews (Step 2) build against the same contract without ever
editing it. If a crew needs a contract change, it files an "ICR"
(Interface Change Request) instead of touching the file. This is what made
parallel building safe.

### Step 2 — Two work crews, strictly separated folders

The build ran as a **dual-harness multi-agent orchestration** (the full
recipe is in `dual_harness_multi_agent_orchestration_guide.md` at the repo
root):

- **Lane A** — built by the Hermes Agent and its bounded subagents:
  owns `scheduler/`, `integration/`, `tests/lane_a/`.
- **Lane B** — built by OpenCode CLI workers on rotating free AI models:
  owns `telemetry/`, `data_pipeline/`, `baselines/`, `experiments/`,
  `tests/lane_b/`.

The rules that kept chaos out (enforced by `.agent-ops/agent_rules.md`, a
local-only runtime file):

1. **Disjoint folders** — each crew only creates/edits files in its own
   directories. A path-guard script rejects any change outside them.
2. **Read-only contract** — neither crew may edit `contracts/`.
3. **One merge gate** — only the orchestrator integrates into `main`;
   workers push only their own feature branches.
4. **A gitignored message bus** — `.agent-ops/` (never committed) holds task
   specs, worker reports, heartbeats, logs, and a live status board. Status
   never lands in git, so it never causes merge conflicts.
5. **Rate-limit governance** — free AI models throttle hard; workers run
   one-per-model with locks, jittered launches, and exponential backoff
   (several 429 storms were hit and routed around by rotating providers).

### Step 3 — Six build tasks

- **A-01 scheduler-core** — `scheduler/dag.py`, `critical_path.py`,
  `carbon_policy.py`: parse a job DAG, find the critical path and each
  stage's slack, and decide which stages to defer and until when.
- **A-02 listener-profiler** — `scheduler/profiler.py`,
  `listener_hook.py`: a per-stage runtime/energy profiler plus a Spark
  stage listener that fills it from real (or simulated) stage events.
- **A-03 integration** — `integration/pipeline.py`, `spark_driver.py`: wire
  everything end-to-end and render Spark's FAIR-scheduler XML + an executor
  ramp plan (the two supported ways to actually enforce a plan on Spark).
- **B-01 rapl-reader** — `telemetry/rapl_reader.py`, `stage_logger.py`: read
  Intel RAPL energy counters from sysfs (with counter-wraparound handling)
  and log per-stage energy rows to CSV atomically.
- **B-02 carbon-csv** — `data_pipeline/india_grid.py`, `smart_city.py`,
  `dsfs.py`: load/clean Indian grid carbon-intensity traces (with a
  synthetic generator fallback), preprocess smart-city CSVs, and do DSFS
  energy segregation.
- **B-03 baselines-experiments** — `baselines/*.py`, `experiments/*.py`:
  the three comparison schedulers plus results aggregation and plotting.

### Step 4 — Verify, don't trust

Every worker wrote a JSON report, but the orchestrator **re-ran every test
suite itself** before accepting any task (this caught two workers whose
launcher reported failure but which had actually finished). Final state:
**281 tests, all passing**, plus cross-lane smoke runs proving the lanes
don't contaminate each other.

### Step 5 — Bridge to a real Spark job

`integration/spark_harness.py` connects reality: a real Spark job writes an
**event log** (JSON lines of stage timings); the harness parses it (leniently
— it handles Spark 3.5's real `"Number of Tasks"` schema, nested and flat
event shapes, and garbage lines), feeds the **real** listener hook, builds
the DAG from the measured durations, runs BD-01 vs the FIFO baseline on
identical data, and writes 13 artifacts (results CSV, summary JSON, FAIR
XML, executor plan, stage-energy CSV, 4 plots, a demo report, a policy
showcase, a mapping file).

A verified demo ran on Spark 3.5.10 (`local[2]`): 4 real stages with measured
durations (4.95/0.26/4.49/4.15 s), 3/3 workload stages mapped. The report
carries **honesty labels**: durations are REAL; energy uses the contract's
simulated 200 W model until RAPL ground truth is collected; carbon uses a
synthetic India daily-CI trace until real energymap.in data is loaded.

Two environment truths were discovered the hard way and documented:
**CPython 3.14 segfaults Spark 3.5 workers** (the verified stack is Spark
3.5.10 + OpenJDK 25 + CPython 3.12.8), and Spark's JVM resolves the worker
interpreter from PATH unless you pin `PYSPARK_PYTHON` (the harness now does
this automatically).

### Step 6 — Hardware truth: RAPL live validation

`telemetry/rapl_reader.py` was proven against **real hardware counters**:
run as root (`tools/rapl_live_validate.py`), it measured the package drawing
~24–28 W under a 5-second compute spin, core ~18–23 W, with consistent
cross-checks. Two findings recorded: the **uncore domain idles near zero
under compute-only load** (correct physics — the validator now labels that
"idle (OK)" instead of failing), and this host's **psys reads anomalously
low**, so package/core are the trustworthy domains here. Calibration note:
the contract's 200 W default overestimates this class of machine (~25–30 W)
— calibrate per host when moving to real runs.

### Step 7 — Publish and hand off the cluster phase

Everything was committed in logical commits and pushed to GitHub. The
remaining work — real cluster runs — is fully proceduralized in
`docs/CLUSTER_RUNBOOK.md`: HiBench is archived (Spark ≤3.1), so TPC-DS via
the KubedAI spark-sql-perf fork; real CI traces from energymap.in; and the
two supported enforcement levers (FAIR scheduler pools + executor ramp) since
Spark has no public API to reorder stage submission.

---

## 4. How the system works (the data flow)

```
 Spark job (real or demo workload)
        |  writes
        v
 event log (JSON lines: stage ids, names, timings, task counts)
        |  parsed by  integration/spark_harness.py
        v
 scheduler/listener_hook.py + scheduler/profiler.py
        |  per-stage: duration, energy_j, cpu_time, num_tasks
        v
 scheduler/dag.py            -> the job as a DAG of stages
 scheduler/critical_path.py  -> which stages are critical, each stage's slack
 data_pipeline/india_grid.py -> the carbon-intensity trace I(t)
        |                     (real CSV or synthetic generator)
        v
 scheduler/carbon_policy.py  -> the deferral plan:
        |                      run-now vs defer-until per stage,
        |                      respecting slack + deadlines + CI windows
        v
 integration/pipeline.py     -> SchedulePlan (expected gCO2, energy,
        |                      makespan, deadline misses)
        |                      + comparison vs baselines/fifo.py,
        |                        baselines/dsfs_energy.py,
        |                        baselines/naive_carbon.py
        v
 experiments/aggregate.py + experiments/plots.py
        |
        v
 results.csv, summary.json, plots, demo_report.md
 (plus integration/spark_driver.py's fairscheduler.xml + executor_plan.json,
  the two files Spark itself can consume to enforce the plan)
```

Measurement side-channels: `telemetry/rapl_reader.py` reads real joules from
`/sys/class/powercap/*/energy_uj` (root), `telemetry/stage_logger.py` writes
per-stage energy rows to CSV atomically, and `data_pipeline/smart_city.py` /
`dsfs.py` preprocess the other two input datasets.

---

## 5. Folder map — what each folder contains

| Folder | What's inside (plain terms) |
|---|---|
| `contracts/` | The frozen agreement: every shared data shape and function signature. Read-only for everyone except the orchestrator. |
| `scheduler/` | The brain: DAG parsing, critical-path/slack math, the carbon-deferral policy, the stage profiler, and the Spark listener that feeds real events in. |
| `integration/` | The wiring: end-to-end pipeline, Spark config renderers (FAIR XML, executor ramp), and the real-Spark harness that bridges event logs to the pipeline. |
| `telemetry/` | The measurement: RAPL energy-counter reader and the atomic per-stage CSV logger. |
| `data_pipeline/` | The inputs: Indian grid carbon-intensity traces, smart-city CSV preprocessing, DSFS energy segregation. |
| `baselines/` | The comparison runners: FIFO (run everything ASAP), DSFS energy-only, naive carbon-only. Same data, different brains. |
| `experiments/` | The outputs: results aggregation + CSV export, and the plotting utilities. |
| `tests/` | 281 tests, split by lane (`tests/lane_a/`, `tests/lane_b/`) plus shared `conftest.py`. |
| `tools/` | One-off hardware tooling: the live RAPL validator. |
| `scripts/` | Write-up-era helpers (DOCX creation, citation links, style matching, source verification) + the cross-lane e2e demo. |
| `docs/` | Progress log, cluster runbook, this explanation, and the literature-review working papers (scope, canon, evidence, argument map, section contracts) + Word exports. |
| `report/` | The engineering research report + its executive summary. |
| `sources/` | Source-verification and QA logs for the literature review. |

**Local-only (gitignored, not in the repo):** `.agent-ops/` (the coordination
bus: task queue, reports, heartbeats, logs, scripts), `.venv-spark312/` (the
verified Spark venv), `experiments/results/` (generated demo artifacts —
rebuildable with the harness CLI), `.env` (secrets).

---

## 6. File by file — what each file does

### Root

- `README.md` — project README: what BD-01 is, the repo layout, entry points.
- `pyproject.toml` — Python project config: dependencies, pytest settings
  (`addopts = -q`, so runs are quiet by default).
- `.gitignore` — keeps secrets (`.env`), runtime dirs (`.agent-ops/`,
  `.worktrees/`), virtualenvs (`.venv*/`), generated results
  (`experiments/results/`), and binary DOCX blobs out of git.
- `dual_harness_multi_agent_orchestration_guide.md` — the full recipe of the
  two-harness build process (architecture, ownership matrix, rate-limit
  governance, watchdog protocol, failure playbook).

### `contracts/`

- `interfaces.py` — **the frozen contract** (~450 lines): `StageSpec`,
  `DAGSpec`, `DeferralDecision`, `SchedulePlan`, `JobResult` dataclasses;
  CSV column contracts (`STAGE_ENERGY_COLUMNS`, `CARBON_TRACE_COLUMNS`,
  `RESULTS_COLUMNS`); `JOULES_PER_KWH = 3.6e6` and the energy↔gCO2 helpers;
  report/heartbeat key lists; the `ci_at`/`resolution_s` trace reference
  behaviour. Every other module codes against this file.
- `__init__.py` — package marker; re-exports the contract names.

### `scheduler/` (Lane A — the brain)

- `dag.py` — parses a job description into a `DAGSpec` (rejects duplicate
  stages and unknown edges), deterministic topological sort (ties broken by
  stage id), iterative cycle detection.
- `critical_path.py` — CPM forward/backward pass: `compute_slack(dag,
  durations)` gives each stage its slack (how long it can move without
  delaying the job); `classify_critical` marks zero-slack stages.
- `carbon_policy.py` — the deferral policy (`plan_deferrals`): two-phase —
  critical stages run immediately; deferrable stages are moved to the
  lowest-carbon-intensity window inside their slack, respecting a
  stages-per-slot capacity and deadlines; produces `expected_ci`,
  `expected_energy_j`, `expected_gco2` per decision, and the plan totals
  (gCO2, energy, makespan, deadline misses).
- `profiler.py` — `StageProfiler`: per-stage runtime/energy records with
  last-value-wins semantics, prior fallback, and reset; defaults 200 W /
  60 s / 12000 J when nothing is observed.
- `listener_hook.py` — `SparkStageListenerHook`: a duck-typed Spark 3.5
  stage listener (`onStageSubmitted` / `onStageCompleted` / `onTaskEnd`) that
  consumes event-log-shaped dicts, converts ms→s and ns→s, computes
  `energy_j = duration_s × power_w`, and emits rows with exactly the frozen
  `STAGE_ENERGY_COLUMNS` key set. Works with real Spark or plain dicts —
  no pyspark import needed.

### `integration/` (Lane A — the wiring)

- `pipeline.py` — `run_bd01_pipeline(dag, durations, trace, now_epoch)`:
  validates inputs, runs the carbon policy, and assembles the `SchedulePlan`
  (the headline numbers: expected gCO2, energy, makespan, misses). Also
  `summarize_results()` for the comparison table.
- `spark_driver.py` — renders the two artifacts Spark can actually consume:
  `build_fair_scheduler_xml(plan, ...)` (FAIR scheduler pool weights:
  critical stages heavy, carbon-flex stages light) and
  `build_executor_plan(plan, now, window)` (an executor-count ramp over
  time — Spark's supported lever for modulating resources).
- `spark_harness.py` — the real-Spark bridge (~600 lines): runs a
  stage-heavy RDD workload (or consumes an existing event log), parses the
  event log leniently (nested/flat/legacy shapes, garbage-tolerant, both
  `"Num Tasks"` and Spark 3.5's real `"Number of Tasks"`), feeds the real
  listener hook, matches workload stages to real stage ids via a manifest,
  builds the DAG from **measured** durations, runs BD-01 vs FIFO on identical
  data, writes all 13 artifacts, and runs a deterministic hours-scale
  **policy showcase** (a parallel deferrable branch with 5 h of slack gets
  deferred to a lower-CI window, makespan-neutral, zero misses). Pins
  `PYSPARK_PYTHON` to the driver interpreter automatically.

### `telemetry/` (Lane B — measurement)

- `rapl_reader.py` — `RaplReader`: discovers RAPL domains under
  `/sys/class/powercap`, reads `energy_uj` (root-only, 0400), handles
  counter wraparound via `max_energy_range_uj`, computes deltas and
  `power_w()`. Mock-sysfs fixtures in the tests cover the logic without root.
- `stage_logger.py` — `StageCsvLogger`: writes per-stage energy rows to CSV
  **atomically** (temp file + `os.replace`), append-only by design, header
  from the frozen column contract, injects the `source` label.

### `data_pipeline/` (Lane B — inputs)

- `india_grid.py` — loads/cleans Indian grid carbon-intensity traces
  (`load_clean_trace`, output matching `CARBON_TRACE_COLUMNS`) and generates
  synthetic daily-pattern traces (`make_synthetic_trace`: base 400, amplitude
  150 gCO2/kWh, 900 s resolution) when real data isn't available.
- `smart_city.py` — smart-city CSV preprocessing (cleaning/normalisation for
  the city-dataset input path).
- `dsfs.py` — DSFS-style energy segregation (splits workload records by
  energy behaviour for the DSFS baseline).

### `baselines/` (Lane B — the comparison runners)

All three take the same `(dag, durations, trace, now)` and return a
`JobResult`, so the comparison is apples-to-apples:

- `fifo.py` — the status-quo baseline: run everything as early as possible
  (models a serialized FIFO queue), energy = observed or duration × 200 W,
  carbon = time-weighted CI over each stage's window.
- `dsfs_energy.py` — energy-only baseline: schedules to minimise energy,
  ignores carbon entirely (the "efficiency without carbon-awareness"
  control).
- `naive_carbon.py` — the careless carbon-aware baseline: always chases the
  lowest-CI window regardless of deadlines/slack (the control that shows why
  constraints matter).

### `experiments/` (Lane B — outputs)

- `aggregate.py` — `summarize()` + `results_to_csv()`: per-scheduler
  totals (gCO2, energy, wall time, miss rate, carbon-reduction % vs FIFO)
  with the frozen `RESULTS_COLUMNS` header and `'true'/'false'` booleans.
- `plots.py` — `make_plots()`: exactly 4 PNGs (gCO2 by scheduler, energy,
  makespan, CI-window timeline), matplotlib Agg backend, deterministic
  filenames, graceful skip if matplotlib is absent.

### `tools/`

- `rapl_live_validate.py` — live hardware validation: discovers RAPL
  domains, permission-probes `energy_uj` (exit 2 + instructions if root is
  needed), snapshots counters, applies a CPU spin load, computes
  wraparound-aware deltas and watts per domain, cross-checks `power_w()`,
  and verdicts each domain (package/core must be active under load; uncore's
  near-idle band under compute-only load is labelled "idle (OK)" — correct
  physics; exit 0 pass / 2 permission / 3 no domains / 4 stuck-or-implausible).

### `scripts/` (write-up era + demo)

- `demo_e2e.py` — cross-lane end-to-end demo used at the integration gate
  (ran the full pipeline across both lanes' modules).
- `create_docx.py` — builds the formatted Word project write-up.
- `project_writeup.py` — generates the 3-page academic write-up content.
- `bd01_match_bd36_style.py` — reformats the BD-01 write-up to match the
  BD-36 literature survey's exact style.
- `add_citation_links.py` — turns `[N]` citation markers into clickable links.
- `verify_sources.py` — checks all 5 cited sources exist and are real papers.
- `decode_docx.sh` — decodes the `.docx.b64` blobs back into Word files.

### `tests/` (281 tests)

- `conftest.py` — shared pytest config (repo root on sys.path, shared
  fixtures).
- `lane_a/test_dag.py` — parse/topo-sort/cycle-detection behaviour.
- `lane_a/test_critical_path.py` — slack + critical classification.
- `lane_a/test_carbon_policy.py` — deferral decisions, windows, capacity,
  deadline safety, the gCO2-sum invariant.
- `lane_a/test_profiler.py` — record/estimate/reset semantics.
- `lane_a/test_listener_hook.py` — event consumption, unit conversion,
  exact row key sets, malformed-event tolerance.
- `lane_a/test_integration.py` — `run_bd01_pipeline` end-to-end behaviour.
- `lane_a/test_spark_driver.py` — FAIR XML + executor-ramp rendering.
- `lane_a/test_spark_harness.py` — 13 tests: event-log parsing shapes
  (including Spark 3.5's real `"Number of Tasks"` schema), hook contract,
  manifest matching, DAG building, comparison wiring, artifact writing,
  CLI smoke, and the policy-showcase mechanics (defer-until within slack,
  makespan-neutral, deterministic).
- `lane_b/test_rapl_reader.py` — RAPL reads + wraparound via mock sysfs.
- `lane_b/test_stage_logger.py` — atomic CSV logging behaviour.
- `lane_b/test_india_grid.py` — trace loading/cleaning + synthetic traces.
- `lane_b/test_smart_city.py` — CSV preprocessing.
- `lane_b/test_dsfs.py` — energy segregation.
- `lane_b/test_baselines.py` — all three baselines' scheduling + carbon math.
- `lane_b/test_experiments.py` — aggregation + the 4 plots.

### `docs/`

- `PROGRESS.md` — the tracked build log: every task, worker, test result,
  and milestone (including today's RAPL PASS and the git unfreeze).
- `CLUSTER_RUNBOOK.md` — how to take this to a real cluster: RAPL procedure,
  the verified local stack, TPC-DS/HiBench workload notes, real CI traces,
  and the deferral-enforcement levers.
- `PROJECT_EXPLANATION.md` — this file.
- `00_scope.md` … `04_section_contracts.md` — literature-review working
  papers (scope, hard facts, evidence table, argument map, section
  contracts).
- `literature_review.md` (+ `_linked`, `_pro`, `_pandoc` variants and
  `.docx.b64` blobs) — the finished literature review and its Word exports
  (binary-safe base64 in git; decode with `scripts/decode_docx.sh`).

### `report/` and `sources/`

- `report/implementation_research.md` — the engineering research report
  (Spark internals, RAPL, carbon APIs, architecture; every claim cited).
- `report/implementation_summary.md` — the decision-ready executive summary.
- `sources/final_verification.md` — all cited sources verified legitimate.
- `sources/review_qa.md` — the QA gate-check log for the review.

---

## 7. Key numbers to remember

- **281 tests**, all passing; 9 commits on `main` (8 build + 1 RAPL fix).
- **Verified Spark stack:** Spark 3.5.10 + OpenJDK 25 + **CPython 3.12.8**
  (3.14 segfaults Spark 3.5 workers — documented, don't use it).
- **RAPL measured (5 s spin, root):** package 23.8–28.4 W, core 18.2–22.9 W,
  uncore ~0.05–0.08 W (idle under compute load — expected), psys 0.20 W
  (anomalously low on this host — use package/core).
- **Energy model:** the contract's default is 200 W per stage-second; this
  host actually draws ~25–30 W under light compute — calibrate per machine
  (runbook §1). `JOULES_PER_KWH = 3.6e6` converts energy to gCO2 via the CI
  trace.
- **Synthetic CI trace:** base 400 ± 150 gCO2/kWh daily pattern, 900 s
  resolution — clearly labelled until real energymap.in data is loaded.

## 8. Try it yourself

```bash
# the whole test suite (281 tests)
/usr/bin/python3 -m pytest tests/ -q

# Layer-1 demo (no Spark needed): synthetic durations, full artifacts
/usr/bin/python3 -m integration.spark_harness --skip-spark \
    --out experiments/results/demo-synthetic

# real Spark demo (uses the verified 3.12 venv)
.venv-spark312/bin/python -m integration.spark_harness \
    --master "local[2]" --work-seconds 2 --out experiments/results/demo-local

# live RAPL validation (needs root; prints a PASS/FAIL verdict per domain)
sudo -E /usr/bin/python3 tools/rapl_live_validate.py --seconds 5
```

## 9. Jargon buster

- **Stage** — one piece of a Spark job (a shuffle/reduce step).
- **DAG** — the dependency graph of stages ("B needs A's output").
- **Critical path** — the longest chain of stages; any delay there delays
  the whole job. Stages on it have **zero slack**.
- **Slack** — how long a stage can start late without delaying the job.
- **Deferral** — deliberately starting a deferrable stage later (in a
  cleaner-CI window) because it has slack.
- **Carbon intensity I(t)** — grams of CO2 per kWh of electricity at time t;
  falls and rises through the day.
- **RAPL** — Intel's power-limit interface; `/sys/class/powercap/*/energy_uj`
  gives real joule counters per domain (package/core/uncore/psys). Root-only.
- **Makespan** — total wall-clock time of the job.
- **Miss rate** — fraction of deadlines missed (BD-01 keeps this at zero).
- **Event log** — Spark's JSON-lines record of everything that happened
  (stage submissions/completions, timings, task counts).
- **FAIR scheduler XML / executor ramp** — the two levers Spark actually
  supports for influencing scheduling (pool weights; changing executor
  counts over time). There is no public API to reorder stages directly.
- **Baseline** — a comparison scheduler run on identical data (FIFO,
  energy-only, naive-carbon).
- **Contract / ICR** — the frozen `interfaces.py` agreement / the formal
  request mechanism for changing it.

## 10. What's next

The simulation stack is complete, hardware-verified, and published. The
cluster phase (real TPC-DS/HiBench runs on bare metal with real
energymap.in traces and RAPL ground truth) is fully proceduralized in
`docs/CLUSTER_RUNBOOK.md` §3 — it needs a cluster and root access, and
nothing else.
