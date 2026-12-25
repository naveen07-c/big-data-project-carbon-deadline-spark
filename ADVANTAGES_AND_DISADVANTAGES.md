# BD-01 — Advantages and Disadvantages

**Project:** Carbon- and Deadline-Aware Task Scheduling for Apache Spark.
**Bottom line:** worth it for deferrable batch work — proven live on this host
with real Spark, real RAPL energy, and a real India carbon trace
(`results/live/LIVE_REPORT.md`). It is *not* a universal win for every job.

---

## Advantages

1. **Same energy, much less carbon.** In the live run all arms used almost the
   same energy (611–635 J at ~30 W), yet BD-01 emitted **20.4% less CO₂**
   (0.117 g vs FIFO 0.147 g) purely by running the flexible job at a cleaner
   time (grid CI 659 instead of 831 gCO₂/kWh). This is the core proof:
   *when* you run matters as much as *how much* energy you use.
2. **Works with real Spark, no fork needed.** Spark has no public API to defer
   a stage, so BD-01 enforces deferral the supported way: hold the job's
   *submission* until a low-carbon window, and use FAIR pools
   (critical weight 1000 vs flex weight 1) so urgent work is never blocked.
   In the live run the critical job finished in **3.59 s instead of 9.5 s**
   because it no longer queued behind the flex job.
3. **Deadlines stay safe.** The policy only defers inside proven slack
   (deadline minus duration). Live run: **0 deadline misses**.
4. **Measured, not modelled.** Energy was measured with Intel RAPL counters
   (split-privilege sampler, GUI-approved), and stage times came from real
   Spark event logs — not estimates. This matters because software energy
   models under-read by 16–24% (Moawad et al.), and our own modelled-only run
   overstated the saving (−36.5% flex CO₂) until RAPL corrected it (−8.8%).
5. **Real India data.** The trace is a live, hourly, all-India carbon-intensity
   series calibrated to the official CEA emission factor (0.675 tCO₂/MWh,
   v22.0) — see *Dataset advantages* below.
6. **External proof it scales.** PCAPS measured up to **32.9%** carbon reduction
   with a real Spark prototype on a 100-node Kubernetes cluster; CWM reports
   42% (simulation, 2× deadline slack). Our single-host result points the
   same way.

## Dataset advantages

| Dataset / signal | Advantage for this project |
|---|---|
| **India grid CI — energymap.in** (`/v1/carbon/grid/intensity`) | Real, hourly, all-India (+state/region) series from 2020, derived from grid-operator data and calibrated to CEA factors; free public API; showed a true daily swing of **539–831 gCO₂/kWh** (solar trough at midday). A synthetic sine trace cannot show real weather/day patterns. |
| **CEA emission-factor API** (energymap.in) | Official per-MWh factors by fiscal year (v22.0 headline 0.675), so carbon accounting is auditable — not a guessed constant. |
| **Intel RAPL sysfs counters** | Hardware ground truth in µJ per domain (package/core/uncore), wraparound-aware, no model error. Exposed the modelled-run overstatement directly. |
| **Spark event logs** | Every real run freely produces exact per-stage durations/task metrics — profiling needs no extra instrumentation. |
| **Smart-city / DSFS pipelines** (`data_pipeline/`) | Locally generated, licence-free Spark-native ETL stages (join/aggregate/shuffle) for repeatable experiments with no downloads. Ideal for unit tests and demos; *not* representative of production scale. |
| **HiBench / TPC-DS** (standard suites, *not run*) | Would give comparability with published results. Not used: HiBench is archived and supports only Spark ≤ 3.1; official TPC-DS needs the spark-sql-perf fork and large generated data. |

Dataset limits: the India CI series is *modelled* (confidence 0.6, values
revise between fetches — the last point moved 631→659 gCO₂/kWh within this
session); India publishes no official real-time CI. Smart-city data is
synthetic, so stage behaviour is indicative, not production-true.

## Disadvantages and caveats (in simple words)

1. **Only waitable work benefits.** Some jobs can wait — like washing clothes
   at night or homework due tomorrow (offline ETL, reports, training prep).
   Other work must finish instantly — like a phone call (interactive queries,
   tight-SLA jobs). Waiting is useless, even harmful, for urgent work.
2. **Honest measurement shrinks the saving.** When a job runs alone it runs
   faster and uses more power per second — like a car uses more petrol when
   speeding. So flex CO₂ saving fell from a modelled −36.5% to a measured
   **−8.8%**. Models flatter; meters tell the truth.
3. **If everyone shifts to noon, the benefit disappears.** If all jobs move to
   sunny midday (cleanest electricity), midday becomes crowded, demand shoots
   up, and noon is no longer so clean — like everyone taking one shortcut
   road until it jams. A scheduler must watch the *marginal* carbon signal
   as adoption grows.
4. **Socket counters include the whole machine.** RAPL package energy counts
   everything running on this desktop host, not just Spark — background load
   is noise (n = 1 run per arm, per-job splits are apportioned by a model).
   Bare-metal, otherwise idle machines give cleaner attribution.
5. **The live gate was time-compressed.** The 12 trace-hour deferral ran in
   ~72 s real time (600× warp) so the experiment fits a session. Real
   deferral means jobs genuinely wait hours — users feel queueing delay,
   and forecasts must stay accurate over that horizon (today's trace is
   modelled and revises).
6. **Single host, not a cluster.** `local[4]` proves the mechanism; multi-node
   executor ramping, network shuffle, and spot/preemptible capacity at scale
   are untested here.
7. **Waiting can waste energy if done wrong.** Holding a *running* Spark app
   idle burns power. BD-01 instead holds *submission* (nothing allocated
   while waiting) — the only correct way to gate.

## Verdict

Do this project when the workload is flexible batch work with real deadlines
and a variable grid signal — the carbon saving is real, measured, and grows
as the grid gets more solar. Do not expect gains on urgent, tight-deadline,
or flat-carbon workloads. Next step if continuing: a small cluster trial with
FAIR pools, day-ahead CI forecasts, and socket-level RAPL on idle machines.
