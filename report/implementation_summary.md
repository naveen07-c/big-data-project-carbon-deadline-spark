# Implementation Research — Executive Summary

**Full report:** `implementation_research.md` (same folder). This is the distilled, decision-ready version for the BD-01 project.

## 1. How to hook a custom scheduler into Spark 3.5 (verified against source)

| Lever | Mechanism | Notes |
|-------|-----------|-------|
| **SparkListener** | `spark.extraListeners` → `onStageSubmitted/Completed`, `onTaskEnd` | Officially supported; this is the observation + accounting backbone |
| **FAIR pools** | `fairscheduler.xml` weights via `spark.scheduler.allocation.file` | Encode deadline priority without any fork (critical job = weight 1000, carbon-flex = weight 1) |
| **Dynamic allocation** | `ExecutorAllocationClient.requestTotalExecutors()`, `killExecutors()` | Modulate executor count with carbon windows; exponential ramp (1,2,4,8…) must be modeled |
| **Custom TaskScheduler via SPI** | `ExternalClusterManager` (ServiceLoader, custom master URL e.g. `carbonsched://`) | The only supported way to swap `TaskSchedulerImpl`/`SchedulerBackend` without forking `SparkContext` |
| **Stage-level scheduling** | `ResourceProfile` per stage | Supported on YARN+dynamic allocation; K8s/standalone have caveats |
| **Stage deferral** | ⚠ **No public API** to reorder `DAGScheduler` stage submission | Options: FAIR weights, executor-count modulation, `ExternalClusterManager`, or fork (PCAPS forked) |

## 2. Energy measurement (RAPL)

- **Counters:** `MSR_PKG_ENERGY_STATUS` 0x611H, `MSR_DRAM_ENERGY_STATUS` 0x619H; energy unit typically 61.035 µJ/LSB; 32-bit counters wrap ≈262 kJ — handle via `max_energy_range_uj`.
- **Interface:** `/sys/class/powercap/intel-rapl:*/energy_uj` (kernel powercap sysfs); compute power = ΔE/Δt (no instantaneous power attribute).
- **JVM libs:** jRAPL (MSR reads, superuser), JoularJX (method-level agent). **K8s:** Kepler (CNCF) attributes pod energy by CPU-time share: `kepler_pod_cpu_joules_total`, `kepler_pod_cpu_watts{pod,zone}`.
- **⚠ Caveats:** public clouds hide RAPL → bare-metal required for ground truth (matches Moawad et al. [2]); Plundervolt microcode restricts writes (reads OK on bare metal); CPU-time-proportional attribution mis-charges memory-bound shuffle stages (Kepler docs admit this).

## 3. Carbon intensity signals (India focus)

| Source | What | Key fact |
|--------|------|----------|
| **energymap.in (India Energy Atlas)** | Hourly CI 2019–2026 for 35 Indian zones + **15-min near-real-time national CI (beta)** | Closest ready-made Indian trace; derived from POSOCO/SLDC + IEX, calibrated to CEA |
| **Electricity Maps** | Global consumption-based CI via flow tracing; 5/15/60-min; 72-h forecasts; Indian zones `IN`, `IN-WE/SO/NO/EA/NE` | Real-time values preliminary (refetched 48 h) |
| **CEA CO₂ Baseline DB v22.0** | Official Indian grid emission factor | **0.675 tCO₂/MWh (FY 2025-26)** — NOT the stale 0.71–0.82 range (older vintages) |
| **POSOCO/Grid-India** | Daily PSP reports (generation mix) | Raw material; India publishes **no official real-time CI** |
| **carbonintensity.org.uk** | Free half-hourly API, no auth | Good for unit tests/mocks |

Forecasting: EM native 72-h forecast, or ARIMA/Prophet on stored Parquet traces. Report sensitivity to CI error (CarbonScaler does).

## 4. Existing systems to build on (verified)

| System | Result | Code |
|--------|--------|------|
| **PCAPS** (arXiv:2502.09717) | **Spark prototype on 100-node K8s: up to 32.9% carbon reduction**; CAP wrapper for any carbon-agnostic scheduler | paper page |
| **CWM** (arXiv:2605.27652, Euro-Par'26) | 42% median carbon reduction vs CaWoSched at 2× deadline slack; knapsack DP + HEFT-SL + local search | [KIT-EAE/CWM](https://github.com/KIT-EAE/CWM) |
| **CarbonScaler** (SoCC'23) | Carbon+workload forecast-driven autoscaling | [umassos/CarbonScaler](https://github.com/umassos/CarbonScaler) |
| **CASPER** (IGSC'23) / **GAIA** (ASPLOS'24) | Carbon-aware provisioning / carbon-cost trade-offs | author site |
| **Kepler + GreenK8s** (CLUSTER'25) | Green-aware K8s scheduling over Kepler metering | — |

**⚠ Citation corrections found during verification:**
- **"FONTE" (carbon-aware gang scheduling, Souza et al.) does not exist** — checked the author's full publication list. Use CASPER/GAIA instead.
- **"Li et al. 2020/2023" deadline/DRL Spark papers mis-attributed** — the actual deadline paper is **dSpark (Islam et al., IEEE e-Science 2017, code: github.com/Cloudslab/dSpark)**; the DRL paper is **Verma et al., J. Cloud Computing 14(1), 2025** (DOI 10.1186/s13677-025-00773-6).
- HiBench is **archived** and supports only Spark ≤3.1 → patch or use fork; its **sleep** workload is purpose-built for scheduler testing. Use the KubedAI fork of spark-sql-perf for TPC-DS on Spark 3.5.

## 5. Architecture (one line)

`SparkListener + stage profiler → tree-ensemble duration/cost model (per arXiv:2607.11415) → carbon-deadline deferral policy (CWM-style interval budgeting + PCAPS precedence-awareness) → RAPL/Kepler + CI accounting → HiBench/TPC-DS harness`

Metrics: gCO₂/job, RAPL Joules, deadline-miss rate, makespan, carbon-reduction %, scheduler overhead.

## 6. Top risks

1. RAPL unavailable in clouds → bare-metal lab cluster for ground truth.
2. No native stage-deferral API in Spark → FAIR pools + executor modulation first; fork only if needed.
3. Indian CI is derived, not published → state the trace provenance and EF vintage (0.675, CEA v22.0).
4. Stage-duration variance (skew, speculation, ramp) → train per-attempt on event logs; HEFT-SL fallback.
5. Attribution error on memory-bound stages → quantify with HiBench `sleep`/`repartition`.
