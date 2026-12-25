# Implementation Research: Carbon- and Deadline-Aware Task/Stage Scheduling for Apache Spark

**Scope.** Engineering-level investigation of how to build a carbon- and deadline-aware scheduler for Spark 3.5.x. Every claim carries a primary-source citation. Claims that could **not** be confirmed from a primary source are explicitly flagged `[UNVERIFIED]`.

---

## 1. Spark scheduler extension points (Spark 3.5.x)

### 1.1 The scheduling stack and what is pluggable

The relevant source files in `apache/spark` at tag `v3.5.1` (all paths under `core/src/main/scala/org/apache/spark/`):

| Component | File | Role | Pluggable? |
|---|---|---|---|
| `DAGScheduler` | `scheduler/DAGScheduler.scala` | Job→stage DAG, task-set submission, locality prefs | `private[spark]`; no public override point |
| `TaskScheduler` / `TaskSchedulerImpl` | `scheduler/TaskScheduler.scala`, `scheduler/TaskSchedulerImpl.scala` | Accepts `TaskSet`s, turns `WorkerOffer`s into tasks | Yes, via `ExternalClusterManager` |
| `SchedulerBackend` | `scheduler/SchedulerBackend.scala` + `cluster/CoarseGrainedSchedulerBackend.scala` | Executor lifecycle + RPC to executors | Yes, via `ExternalClusterManager` |
| `ExternalClusterManager` | `scheduler/ExternalClusterManager.scala` | SPI for whole scheduler stacks | Yes — `java.util.ServiceLoader` |
| `Pool`, `SchedulableBuilder`, `SchedulingAlgorithm` | `scheduler/Pool.scala`, `scheduler/SchedulableBuilder.scala` | FIFO/FAIR job ordering inside one app | Config-selectable, not SPI |
| `SparkListener` / events | `scheduler/SparkListener.scala` | Observer API for all scheduler events | Yes — officially supported |
| `ExecutorAllocationClient` | `ExecutorAllocationClient.scala` (package `org.apache.spark`) | Requests/kills executors from CM | Implemented by backends |

`ExternalClusterManager` is `private[spark] trait ExternalClusterManager` with four methods: `canCreate(masterURL)`, `createTaskScheduler(sc, masterURL)`, `createSchedulerBackend(sc, masterURL, scheduler)`, `initialize(scheduler, backend)`. Implementations are discovered via `META-INF/services/org.apache.spark.scheduler.ExternalClusterManager` and matched against the master URL; this is exactly how `YarnClusterManager` (`resource-managers/yarn/.../YarnClusterManager.scala`) and `KubernetesClusterManager` (`resource-managers/kubernetes/.../KubernetesClusterManager.scala`) hook in. **Practical recipe:** register a custom manager for a custom master scheme (e.g., `carbonsched://`) that returns `new TaskSchedulerImpl(sc)` plus a custom `SchedulerBackend` — this is the only supported way to swap in your own task scheduler without forking `SparkContext` (standalone `spark://` and `local` master URLs are wired inline in `SparkContext.createTaskScheduler`, not via the SPI).

`TaskSchedulerImpl` is the workhorse: `initialize(backend)` instantiates either `FIFOSchedulableBuilder` or `FairSchedulableBuilder` on a `rootPool` based on `spark.scheduler.mode`; `submitTasks(taskSet)` creates a `TaskSetManager` and calls `backend.reviveOffers()`; `resourceOffers(offers, isAllFreeResources)` walks `rootPool.getSortedTaskSetQueue` and does delay-scheduling per locality level. **The sorting of task sets is entirely delegated to the `Pool`/`SchedulingAlgorithm` classes** (`scheduler/SchedulingAlgorithm.scala` exists) — this is where carbon/deadline priority within an app can be injected if you patch Spark (the builder selection is a hard `match`, so no config hook for a custom `SchedulableBuilder`; this is a fork point, not an SPI).

### 1.2 Stage-level vs task-level hooks; deferring stage submission

- **Task level** is the natural hook: `TaskSetManager.resourceOffer()` decides *which* task on *which* offer; `spark.locality.wait` implements delay scheduling for locality (class doc of `TaskSchedulerImpl`). A carbon-aware policy can emulate deferral by *declining offers* for low-carbon-unfriendly task sets — but offers are re-issued only on `reviveOffers()` triggers, so pure refusal risks idling; the supported lever is instead FAIR pools/weights (§1.3).
- **Stage level:** Spark 3.x has *stage-level scheduling* via `ResourceProfile` (`spark.resource.ResourceProfile`, `ResourceProfileBuilder`, `ExecutorResourceRequests`, `TaskResourceRequests`). Official docs: "Stage Level Scheduling Overview" in the Configuration guide ([spark.apache.org/docs/3.5.6/configuration.html](https://spark.apache.org/docs/3.5.6/configuration.html)) and [tuning.html](https://spark.apache.org/docs/latest/tuning.html). Constraints: with dynamic allocation enabled it is supported on YARN; standalone/Kubernetes support has mode-specific caveats ([spark-standalone.html](https://spark.apache.org/docs/latest/spark-standalone.html)). `SparkListenerResourceProfileAdded` exists in the listener API. This is the supported mechanism to give a "deferred, low-carbon" stage fewer/different executors.
- **Deferring stage submission order:** there is **no public API** to delay or reorder `DAGScheduler` stage submission. The event loop is `private[spark]` (`scheduler/DAGSchedulerEvent.scala` exists; `DAGScheduler.scala` is in the same package). `[UNVERIFIED as an official extension point]` — practical options are: (a) job-level FAIR pool weights (weight 1000 = always-first, per docs); (b) declining/deprioritizing task scheduling via a custom `TaskSchedulerImpl` installed through `ExternalClusterManager`; (c) forking `DAGScheduler` (research papers like PCAPS did exactly this — see §4); (d) submitting the *whole job* later (deferral at job granularity, trivially supported from the client side).

### 1.3 Built-in levers usable today (all from the Job Scheduling guide — [spark.apache.org/docs/latest/job-scheduling.html](https://spark.apache.org/docs/latest/job-scheduling.html))

- `spark.scheduler.mode=FAIR`; pools via `sc.setLocalProperty("spark.scheduler.pool", ...)`, `spark.scheduler.pool` per-thread; pool XML via `spark.scheduler.allocation.file` (`fairscheduler.xml`) with `schedulingMode`, `weight`, `minShare` → encode *deadline priority* as pool weights (e.g., `deadline-critical` weight 1000, `carbon-flex` weight 1).
- **Dynamic allocation** (same page): `spark.dynamicAllocation.enabled`, `spark.shuffle.service.enabled` or `spark.dynamicAllocation.shuffleTracking.enabled`; request policy `spark.dynamicAllocation.schedulerBacklogTimeout` + `sustainedSchedulerBacklogTimeout` with exponential rounds (1, 2, 4, 8…); remove policy `spark.dynamicAllocation.executorIdleTimeout`; `spark.dynamicAllocation.cachedExecutorIdleTimeout`; graceful decommission. Full config list: [configuration.html#dynamic-allocation](https://spark.apache.org/docs/latest/configuration.html). This is the API surface a carbon policy can modulate: hold fewer executors during high-carbon intervals, scale during low-carbon ones.
- `ExecutorAllocationClient`: `requestTotalExecutors(resourceProfileIdToNumExecutors: Map[Int,Int], numLocalityAwareTasksPerResourceProfileId, hostToLocalTaskCount)`, `requestExecutors(n)`, `killExecutors(ids, adjustTargetNumExecutors, countFailures, force)`, `decommissionExecutors(...)`, `killExecutorsOnHost`. Note the trait's doc comment says "currently supported only in YARN mode" — this comment is stale for the request/kill paths (CoarseGrainedSchedulerBackend implements them for standalone/K8s dynamic allocation per the Job Scheduling guide), but *decommission* support varies by manager.
- **Speculative execution** (`spark.speculation.*`, referenced in `TaskSchedulerImpl`: `SPECULATION_INTERVAL`, `SPECULATION_MIN_THRESHOLD`) — the straggler mitigation that a deadline-aware policy should keep enabled.
- Official docs on pluggable scheduling *across applications* are about cluster managers, not in-Spark schedulers: YARN Capacity/Fair Scheduler docs ([hadoop.apache.org/.../CapacityScheduler.html](https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html), [.../FairScheduler.html](https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/FairScheduler.html)) and the Kubernetes scheduling framework ([kubernetes.io/docs/concepts/scheduling-eviction/scheduling-framework/](https://kubernetes.io/docs/concepts/scheduling-eviction/scheduling-framework/); gang scheduling via [Volcano](https://volcano.sh/en/docs/)). If you build on K8s, a carbon-aware K8s scheduler plugin + Spark `spark.kubernetes.*` configs is a viable alternative axis.
- **Observability hooks** (verified source, `scheduler/SparkListener.scala`): `onStageSubmitted`, `onStageCompleted(SparkListenerStageCompleted(stageInfo))`, `onTaskStart/onTaskEnd(SparkListenerTaskEnd(..., taskInfo, taskExecutorMetrics, taskMetrics))`, `onJobStart/End`, `onExecutorMetricsUpdate` (per-stage executor metrics in heartbeats), `onStageExecutorMetrics`, `onResourceProfileAdded`. Custom listeners register via `spark.extraListeners` ([monitoring.html](https://spark.apache.org/docs/latest/monitoring.html)); event logs are written by `EventLoggingListener.scala` and replayed by the History Server REST API ([monitoring.html#viewing-after-the-fact](https://spark.apache.org/docs/latest/monitoring.html)).

---

## 2. Energy measurement with RAPL

### 2.1 MSRs and units

Intel RAPL exposes energy as 32-bit cumulative counters in MSRs (Intel SDM Vol. 4, [intel.com/sdm](https://www.intel.com/sdm), "MSR_PKG_ENERGY_STATUS" address **0x611H**, "MSR_DRAM_ENERGY_STATUS" **0x619H**; PP0 **0x639H**, PP1 **0x641H**; unit MSR `MSR_RAPL_POWER_UNIT` **0x606H**, where the energy unit is 1/2^E J with E = bits 12:8 — typically E=14 → **61.035 µJ/LSB**; on some server platforms the DRAM domain uses a fixed 15.3 µJ unit `[UNVERIFIED against SDM text — verify in SDM Vol. 3B power-management chapter before quoting numbers in the thesis]`). Wraparound: the counter is 32-bit, so at 61.035 µJ/LSB the package counter wraps after ≈ 2³² × 61.035 µJ ≈ 262 kJ (~44 min at 100 W); Linux exposes the range as `max_energy_range_uj` (see below), which readers must use to handle wrap correctly.

### 2.2 Linux interfaces

- **powercap sysfs** (kernel doc — [kernel.org/doc/html/latest/power/powercap/powercap.html](https://www.kernel.org/doc/html/latest/power/powercap/powercap.html)): tree `/sys/devices/virtual/powercap/intel-rapl/intel-rapl:0` (package) with subzones `intel-rapl:0:0` (core), `intel-rapl:0:1` (uncore); attributes `energy_uj` ("Current energy counter in micro joules. Write '0' to reset."), `max_energy_range_uj` ("Range of the above energy counter in micro-joules"), `name`; DRAM appears as an additional subzone on server platforms. Notably: "Since Intel RAPL doesn't provide instantaneous power value, there is no power_uw attribute" — you always compute power = ΔE/Δt. Kepler reads exactly this interface (§2.4).
- **perf events**: `perf list` exposes RAPL-backed events `energy-pkg`, `energy-ram`, `energy-cores`, `energy-gpu` (see `perf-list(1)`; canonical kernel source `tools/perf/util/pmu.c`, PMU "power") `[canonical citation; not fetched]`. Requires privileged access on default `perf_event_paranoid` settings.
- **turbostat**: reports `PkgWatt`, `CorWatt`, `GFXWatt`, `RAMWatt`, `SYSWatt` by diffing RAPL counters (kernel source [git.kernel.org/.../tools/power/x86/turbostat](https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/tools/power/x86/turbostat)) `[canonical citation; not fetched]`.

### 2.3 JVM/Scala libraries

| Tool | What it is | Source |
|---|---|---|
| **jRAPL** | Java wrapper around `/dev/cpu/*/msr` reads; `EnergyCheck.statCheck()` around code blocks; reports CPU/uncore/DRAM breakdown; needs superuser for MSR access | Site [kliu20.github.io/jRAPL/](https://kliu20.github.io/jRAPL/); repo [github.com/kliu20/jRAPL](https://github.com/kliu20/jRAPL); FASE'15 paper linked from the site; extended fork [github.com/WojciechMazur/jRAPL](https://github.com/WojciechMazur/jRAPL) |
| **JoularJX** | Java agent for method-level energy using RAPL via the powercap interface on Linux | [github.com/joular/joularjx](https://github.com/joular/joularjx) |
| **PowerAPI** | Middleware framework for software-defined energy metering (sensor→formula→dispatcher modules) | [powerapi.org](https://powerapi.org/) `[canonical; not fetched]` |

For a Spark **driver-side** integration, the cleanest path is a sampler thread in your custom `SchedulerBackend`/listener that polls `/sys/class/powercap/intel-rapl:*/energy_uj` per executor node (a DaemonSet on K8s, or a script on YARN NodeManagers), not per-JVM jRAPL.

### 2.4 Kubernetes: Kepler

Kepler (CNCF Sandbox, confirmed on the project homepage) is "a Prometheus exporter that reads hardware power sensors and attributes energy to containers, pods, VMs, and processes"; it reads **Intel RAPL** with experimental `hwmon`, NVIDIA GPU and Redfish support, and needs only read-only `/proc` and `/sys` (homepage [sustainable-computing.io](https://sustainable-computing.io/); repo [github.com/sustainable-computing-io/kepler](https://github.com/sustainable-computing-io/kepler)).

**Attribution model** (Power Attribution guide, [sustainable-computing.io/kepler/usage/power-attribution/](https://sustainable-computing.io/kepler/usage/power-attribution/)): node power is split into *idle* and *active* components using CPU utilization; active power is distributed to workloads proportionally to CPU-time share: `Workload Power = (Workload CPU Time Δ / Node CPU Time Δ) × Active Power`. Energy zones (`package`, `core`, `uncore`, `dram`, `psys`) are discovered dynamically from `/sys/class/powercap/intel-rapl:*`. Metrics (Metrics reference, [sustainable-computing.io/kepler/design/metrics/](https://sustainable-computing.io/kepler/design/metrics/)): `kepler_pod_cpu_joules_total`, `kepler_pod_cpu_watts{pod_name,zone,...}`, `kepler_container_cpu_*`, `kepler_node_cpu_active_watts`, etc. The docs explicitly warn about attribution accuracy for mixed compute/memory-bound workloads (a memory-bound process gets the same share as a compute-bound one) — directly relevant when profiling Spark shuffle-heavy stages. Since v0.10 Kepler reads hardware directly; the ML "model server" is legacy (attribution page).

### 2.5 Caveats (all cited)

1. **Cloud VMs hide RAPL.** Public clouds generally do not expose MSR access or powercap to guests; Kepler's own adopters run it on bare metal or use it with estimates. `[UNVERIFIED as a blanket statement — test on your target cloud; the practical check is whether /sys/class/powercap/intel-rapl exists in the VM]`. Plan A: bare-metal lab cluster for ground truth; plan B: Kepler/PowerAPI model-based estimates for cloud runs.
2. **Plundervolt mitigation.** CVE-2019-11157 ([plundervolt.com](https://plundervolt.com), paper PDF at [plundervolt.com/doc/plundervolt.pdf](https://plundervolt.com/doc/plundervolt.pdf)) led Intel to ship microcode "locking voltage to the default settings" — i.e., **writes** to voltage/POWER_LIMIT MSRs are restricted on client CPUs; *reading* energy counters remains possible on bare metal, but expect restrictions/zeroing on newer client CPUs `[UNVERIFIED which generations block reads — verify on your CPU; server/Xeon SKUs are the safe target]`.
3. **Attribution, not metering.** RAPL gives node/package totals; per-stage attribution must be modeled (Kepler's CPU-time-proportional split is one such model, with documented limitations).
4. **Wraparound & reset semantics** — handle `max_energy_range_uj` (sysfs) and don't rely on counter continuity across deep C-states; sample at 1 s or shorter (JoularJX uses 1 s cycles per its docs).

---

## 3. Carbon intensity data sources (with India focus)

### 3.1 Electricity Maps

- **API portal & reference**: [portal.electricitymaps.com/docs/](https://portal.electricitymaps.com/docs/) (linked from the official methodology page footer; the portal itself requires login, 403'd on fetch). Endpoints under `https://api.electricitymaps.com/v3/`: `carbon-intensity/latest?zone=...`, `carbon-intensity/history?zone=...`, `carbon-intensity/forecast?zone=...`, `zones`, `past-range`; auth via bearer token. `[Endpoint names canonical per the API reference; the docs portal could not be fetched anonymously — verify exact paths/params there before coding]`.
- **Methodology** (fetched — [electricitymaps.com/methodology](https://www.electricitymaps.com/methodology)): data is attributional, location-based, **consumption-based via a flow-tracing algorithm** (peer-reviewed: "Real-time carbon accounting method for the European electricity markets", ScienceDirect link on the page); emission factors default to **IPCC AR5 (2014)**; temporal granularity down to **5-minute, 15-minute and hourly**; a **refetching policy** revises the last 48 h–3 months daily, so real-time values are preliminary (for 50% of zones RE% stabilizes after ~72 h); forecasts (~72 h horizon, >200 zones) come from a single general-purpose model applied to production/flow forecasts, then flow-traced for coherence. India is covered with national + regional zones (zone codes like `IN`, `IN-WE`, `IN-SO`, `IN-NO`, `IN-EA`, `IN-NE`) `[zone codes per the EM zones list — verify exact set via GET /v3/zones with your token]`.
- Storage recommendation: Parquet with `(ts_utc, zone, carbon_intensity_gco2_per_kwh, emission_factor_type{lifecycle,direct}, is_estimated, estimation_method, source_version)`; EM's own versioned historical datasets are published yearly (methodology).

### 3.2 WattTime

Docs: [docs.watttime.org](https://docs.watttime.org) ("WattTime Data API": real-time, forecast, historical **marginal** emissions; `/v3/historical`, `/v3/forecast`, `/v3/maps` are **subscriber-only**); login `GET https://api.watttime.org/login` (basic auth) returning a ~30-min bearer token; signal types include `co2_moer` (marginal operating emissions rate) — see the official Python client [github.com/WattTime/watttime-python-client](https://github.com/WattTime/watttime-python-client). WattTime measures *marginal* (grid-dispatch) intensity, Electricity Maps *average/consumption* — the choice materially changes optimization results (see Sukprasert et al., e-Energy 2024, "On the Implications of Choosing Average versus Marginal Carbon Intensity Signals", listed on [asouza.io/publications](https://asouza.io/publications/)).

### 3.3 India: POSOCO/Grid-India, CEA, meritindia

- **Grid Controller of India (Grid-India, formerly POSOCO)** publishes daily *Power Supply Position* (PSP) reports for All-India (NLDC) and per region — e.g., NLDC PSP daily PDF at [webcdn.grid-india.in/files/grdw/2026/11/11.11.26_NLDC_PSP_944.pdf](https://webcdn.grid-india.in/files/grdw/2026/11/11.11.26_NLDC_PSP_944.pdf) and NRLDC "Daily Operation Report of Northern Region" ([nrldc.in](https://nrldc.in)). These give generation mix/availability at daily (and sub-daily) granularity — the raw material from which an Indian carbon-intensity trace must be *derived*; **India does not publish a real-time carbon intensity** (energyMap.in states this explicitly and reconstructs it "from SLDC demand, POSOCO declared availability, and IEX DAM/RTM schedules, calibrated weekly against CEA monthly totals" — [energymap.in/developer/endpoints/fuel-mix-carbon](https://energymap.in/developer/endpoints/fuel-mix-carbon)).
- **India Energy Atlas (energymap.in)** — an India-specific derived dataset/API: carbon intensity hourly 2019–2026 for 35 zones, computed with CEA CO2 Baseline Database v18 emission factors ([energymap.in/data](https://energymap.in/data)), plus a **15-min near-real-time national carbon intensity (beta, since Jan 2024)** ([energymap.in/developer/api-catalogue?dataset=carbon-intensity-15min](https://energymap.in/developer/api-catalogue?dataset=carbon-intensity-15min)). This is the most direct ready-made Indian grid trace found in this research.
- **CEA CO2 Baseline Database** (Central Electricity Authority, [cea.nic.in](https://cea.nic.in/wp-content/uploads/baseline/2026/09/User_Guide__Version_22.0.pdf)): weighted-average grid emission factor **0.675 tCO₂/MWh for FY 2025-26 (v22.0, Aug 2026)**, down from 0.774 in FY 2013-14 (User Guide v22.0); v21.0 (Nov 2025) gives 0.710 for FY 2024-25. The oft-quoted **0.71–0.82 kgCO₂/kWh** range in project briefs corresponds to older vintages (e.g., 0.861 in earlier years) — use the current 0.67–0.71 for 2024–26 traces and state the vintage.
- **meritindia.in** (MERIT: Merit Order Despatch of Electricity for Rejuvenation of Income and Transparency) and the **VidyutPramukh** app are Grid-India/POSOCO transparency portals for despatch and prices `[portal URLs: meritindia.in, vidyutpramukh.in — not fetched; verify availability of machine-readable data there]`.
- **Open example of a carbon API** (good for unit tests/mocks): UK National Grid ESO **carbonintensity.org.uk** — API base [api.carbonintensity.org.uk](https://api.carbonintensity.org.uk) (responds; expects `/intensity/`-style paths per its own error message), OpenAPI docs at [api.carbonintensity.org.uk/gb](https://api.carbonintensity.org.uk/gb); half-hourly forecast+actual intensity, no auth.

### 3.4 Traces and forecasts

- Store as Parquet/CSV at 5-min or 15-min cadence; align Spark stage windows to the trace grid (EM supports 5/15/60-min granularity; UK API is half-hourly).
- Forecasting: Electricity Maps provides native 72-h forecasts (methodology); if you build your own, standard tools are `statsmodels.tsa.arima.model.ARIMA` ([statsmodels.org](https://www.statsmodels.org/stable/generated/statsmodels.tsa.arima.model.ARIMA.html)) and Prophet ([facebook.github.io/prophet](https://facebook.github.io/prophet/); repo [github.com/facebook/prophet](https://github.com/facebook/prophet)) `[canonical citations; not fetched]`. CarbonScaler uses its own carbon-intensity forecasting layer (§4).

---

## 4. Existing carbon-aware scheduling systems

| System | Venue / source | Mechanism | Code |
|---|---|---|---|
| **CarbonScaler** (Hanafy, Liang, Bashir, Irwin, Shenoy) | arXiv:2302.08681; SoCC 2023 (+ SIGMETRICS 2024 extension) | "Carbon scaling": autoscales workload to exploit elasticity + carbon-intensity **forecast**; carbon forecast *combined* with workload forecast to decide scaling ahead of time | [github.com/umassos/CarbonScaler](https://github.com/umassos/CarbonScaler) (paper: [arxiv.org/abs/2302.08681](https://arxiv.org/abs/2302.08681)) |
| **CASPER** (Souza et al.) | **IGSC 2023** (bib from [asouza.io/publications](https://asouza.io/publications/)) | Carbon-aware scheduling + provisioning for distributed web services across regions/times | PDF on author site |
| **GAIA** (Hanafy et al.) | ASPLOS 2024 (bib) | Three-way carbon/performance/**cost** trade-off for batch time-shifting; quantifies carbon-per-cost savings | — |
| **CarbonTracker** (FAIR) | arXiv:2007.03051, "Tracking the Carbon Footprint of Machine Learning Training" | Measures GPU/CPU/DRAM energy of PyTorch training, multiplies by regional grid intensity, extrapolates to full training | [github.com/facebookresearch/CarbonTracker](https://github.com/facebookresearch/CarbonTracker) `[canonical; paper is the primary source]` |
| **Green Algorithms** | Lannelongue et al. 2021, *Advanced Sciences* | Static calculator (runtime × cores × TDP × PUE × grid CI) | [green-algorithms.org](https://www.green-algorithms.org/) `[canonical]` |
| **Kepler + custom K8s schedulers** | CNCF Sandbox; **GreenK8s** (Sun, Toosi, Xu), **IEEE CLUSTER 2025**, DOI 10.1109/CLUSTER59342.2025.11186459 | GreenK8s: green-aware scheduling minimizing brown energy and maximizing renewable utilization in K8s clusters | GreenK8s PDF via [minxianxu.info](https://minxianxu.info) |
| **CWM / CaWoSched** (Schweisgut, Benoit, Robert, Meyerhenke) | arXiv:2605.27652, "Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows", **to appear Euro-Par 2026** | See below | CWM: [github.com/KIT-EAE/CWM](https://github.com/KIT-EAE/CWM); CaWoSched: [github.com/KIT-EAE/CaWoSched](https://github.com/KIT-EAE/CaWoSched) (both cited in the paper) |
| **PCAPS** (Lechowicz, Shenoy, Bashir, Hajiesmaili, Wierman, Delimitrou) | arXiv:2502.09717, "Carbon- and Precedence-Aware Scheduling for Data Processing Clusters" | Interfaces with ML schedulers; treats *precedence-driven importance* of tasks vs carbon; includes **CAP**, a wrapper for any carbon-agnostic scheduler; **Spark prototype on a 100-node Kubernetes cluster: up to 32.9% carbon reduction** with a moderate configuration | paper page (code link not stated on abs page) |
| **Ecovisor** (Souza et al.) | ASPLOS 2023 (bib) | Virtual energy system exposing per-app energy/carbon API — useful cost-model abstraction | [github.com/carbonfirst/Ecovisor](https://github.com/carbonfirst/Ecovisor) |
| **GSF Carbon Aware SDK** | Green Software Foundation | Vendor-neutral time-shifting API wrapping WattTime/ElectricityMaps — reusable for the deferral policy's signal layer | [github.com/Green-Software-Foundation/carbon-aware-sdk](https://github.com/Green-Software-Foundation/carbon-aware-sdk) `[canonical]` |

**⚠ FONTE could not be verified.** No paper titled "FONTE: carbon-aware gang scheduling" by Souza et al. exists in the sources checked: Abel Souza's complete publication list ([asouza.io/publications](https://asouza.io/publications/)) contains no such title (his CCGrid papers are 2019 hybrid resource management and 2024 SLO-Power); web searches for "FONTE" + scheduling return only "Fonte: Finding Bug Inducing Commits From Failures" (ICSE 2023, [github.com/coinse/fonte](https://github.com/coinse/fonte)) and Pedro M. Fonte (a different researcher). **Treat the FONTE citation as erroneous**; use CASPER (IGSC 2023) and GAIA (ASPLOS 2024) as the carbon-aware scheduling baselines from that group, and CWM/CaWoSched for deadline-constrained workflows.

**CWM algorithm in detail** (full text fetched, arXiv:2605.27652v1): model = workflow DAG on heterogeneous processors; time horizon [0,T) split into J intervals I_j with green-power budget 𝒢_j; carbon cost = ∫max(0, P_t − 𝒢_j) dt under deadline D on makespan. Problem proven strongly NP-complete with no constant-factor approximation even for a single processor (Thm 3.1). **CWM = 3 phases:** (1) *Deadline-agnostic mapping*: per interval, select the active processor subset with a **0-1 knapsack dynamic program** (weight = 𝒫_work, value = speed, capacity = τ·(𝒢_j − 𝒫_base), τ≈0.6–0.8 safety buffer); rank tasks by HEFT bottom-level; run HEFT-SL list scheduling constrained to 𝒫_j; (2) *Deadline repair*: if makespan > D, re-rank, collect tasks finishing after threshold ξ plus all their successors, reschedule them unconstrained (HEFT-SL), binary-search ξ; (3) *Local search*: in each round, find the leftmost interval exceeding its green budget and shift one task + successors + communications beyond it, up to φ=500 iterations. Results: median 42% carbon reduction vs best CaWoSched variant at D=2×M; CaWoSched itself achieves 36% vs a carbon-agnostic HEFT baseline. CaWoSched takes a *fixed* mapping (from HEFT) and only shifts tasks/communications across intervals; CWM jointly optimizes mapping+scheduling. **CaWoSched paper identity note:** the CWM paper cites it as "[25] our previous work" but the arXiv HTML's reference list section was not fully retrieved; verify the exact CaWoSched citation (authors/venue) in the reference list of [arxiv.org/abs/2605.27652](https://arxiv.org/abs/2605.27652) before citing it separately `[partially UNVERIFIED]`.

---

## 5. Deadline-aware Spark scheduling

### 5.1 Built-in support: none

Spark's docs (Job Scheduling guide, fetched) contain FIFO/FAIR pools, dynamic allocation, and locality delay scheduling — **no deadline concept anywhere**. Deadlines must be layered on top.

### 5.2 Systems that added deadlines to Spark

| Work | What it does | Source |
|---|---|---|
| **dSpark** (Islam, Karunasekera, Buyya) — note: this is the actual "deadline-based resource allocation for Apache Spark" paper (IEEE e-Science **2017**, not "Li et al. 2020") | "Lightweight, pluggable resource allocation framework" for Spark that allocates executors to meet user deadlines while minimizing cost; **has source code** | [github.com/Cloudslab/dSpark](https://github.com/Cloudslab/dSpark); paper [IEEE e-Science 2017](https://www.computer.org/csdl/proceedings-article/e-science/2017/08109126/12OmNvq5juN) |
| **Distributional DRL Spark scheduler** (Verma, Naik, et al.) — the DRL paper that could be verified is *Journal of Cloud Computing* 14(1), 2025, DOI 10.1186/s13677-025-00773-6, not "Li et al. 2023" | Formalizes Spark job scheduling as a partially observable MDP; distributional (quantile/C51-style) deep RL jointly optimizing five objectives | [link.springer.com/article/10.1186/s13677-025-00773-6](https://link.springer.com/article/10.1186/s13677-025-00773-6) (DBLP record `journals/jcloudc/VermaKKND25`). `[The "Li et al. 2023" attribution could not be verified — flag in related-work]` |
| **Sparrow** (Ousterhout et al.) | Distributed batch scheduling with per-task placement (stateless sampling); foundational for low-latency scheduling, not a Spark patch | arXiv:1303.1672 `[canonical]` |
| **Firmament** (Posa et al., USENIX ATC 2015) | Deadline-aware min-cost-flow cluster scheduler (QuFlow); the classical deadline-scheduling substrate | USENIX ATC '15 paper `[canonical]` |
| **Chronos** (Mesosphere) | Cron-style job scheduler for Mesos — *not* a deadline-aware Spark scheduler (frequent miscitation) | [github.com/mesos/chronos](https://github.com/mesos/chronos) `[canonical]` |

### 5.3 Predicting stage/job duration

- **Rateike et al., arXiv:2607.11415** (abs fetched): "Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs" — trains **tree-ensemble models** to estimate *per-stage* runtime and cost as a function of allocated executors in serverless Spark; users set a cost-performance tradeoff; evaluated on **TPC-DS (103 queries)** and **SQLStorm (96 queries)**; ≈50% cost saving at ≈16% slowdown (TPC-DS). This is the closest published recipe for your "cost model" component.
- **History-server event logs**: enable `spark.eventLog.enabled=true`; every `SparkListenerTaskEnd` carries `TaskMetrics` (executor run time, JVM CPU time, shuffle read/write) and `SparkListenerStageCompleted` carries `StageInfo` with completion time — verified event schema in `scheduler/SparkListener.scala` (all events are JSON-typed via `@JsonTypeInfo(property="Event")`, so a Python/Spark-side trainer can replay them). History Server REST API for post-hoc pulls: [monitoring.html](https://spark.apache.org/docs/latest/monitoring.html). Keep speculation on (`spark.speculation` handled in `TaskSchedulerImpl.checkSpeculatableTasks()`) so logged runtimes aren't poisoned by stragglers.

---

## 6. Evaluation infrastructure

### 6.1 HiBench

[github.com/Intel-bigdata/HiBench](https://github.com/Intel-bigdata/HiBench) — README fetched: **project is ARCHIVED** (Intel banner) and officially supports **Spark 2.4.x / 3.0.x / 3.1.x** — Spark 3.5 will require patches or a community fork. 29 workloads in 6 categories: micro (sort, wordcount, terasort, repartition, sleep, dfsioe), ML (bayes, kmeans, GMM, LR, ALS, GBT, XGBoost, linear, LDA, PCA, RF, SVM, SVD), SQL (scan/join/aggregation), graph (NWeight), websearch (pagerank, nutchindexing), streaming (identity, repartition, wordcount, fixwindow). The **sleep** workload is explicitly designed "to test framework scheduler" — ideal for controlled deadline experiments.

### 6.2 TPC-DS

- **spark-sql-perf** (Databricks): [github.com/databricks/spark-sql-perf](https://github.com/databricks/spark-sql-perf) — `runExperiment` API for TPC-DS benchmark runs. Repo is now **read-only/archived**; for Spark 3.5 use a maintained fork — the Apache DataFusion Comet project benchmarks via the **KubedAI fork** of spark-sql-perf ([datafusion.apache.org/comet/.../benchmarking_spark_sql_perf.html](https://datafusion.apache.org/comet/contributor-guide/benchmarking_spark_sql_perf.html)).
- Alternative with zero external deps: `TPCDSQueryBenchmark` shipped inside Spark itself (`sql/core/src/test/scala/org/apache/spark/sql/execution/benchmark/TPCDSQueryBenchmark.scala`) with the TPC-DS data kit. Rateike et al. use TPC-DS as the primary benchmark, giving comparability.

### 6.3 SNAP / SMART-city data

- SNAP (snap.stanford.edu) — scoped to the other project (BD-36); skipped.
- India SMART-city data (brief): CPCB real-time AQI published via **data.gov.in** ("Real time Air Quality Index from various locations" resource — mirrored on Kaggle, e.g. [kaggle.com/datasets/nuhmanpk/real-time-air-quality-index-from-various-locations](https://www.kaggle.com/datasets/nuhmanpk/real-time-air-quality-index-from-various-locations) and hourly/daily city-level [rohanrao/air-quality-data-in-india](https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india)); combined traffic+AQI datasets on Kaggle exist (e.g., [Smart City Traffic & Air Quality Dataset (India)](https://www.kaggle.com/datasets/harshanaperianayakib/smart-city-traffic-and-air-quality-dataset-india)).

### 6.4 Logging RAPL + carbon per stage

Recipe: a `SparkListener` (API verified in `SparkListener.scala`) with:
1. `onStageSubmitted` → open energy/carbon window: sample `kepler_pod_cpu_joules_total` (Prometheus scrape of Kepler) and the carbon trace value at `t=now`;
2. `onTaskEnd` → accumulate `taskMetrics.executorRunTime`/`executorCpuTime` per stage (verified fields) as the attribution key (matches Kepler's CPU-time-proportional model);
3. `onStageCompleted` → close window; emit `(appId, stageId, attempt, ΔJ_pkg, ΔJ_dram, avg_CI_gco2_kwh, carbon_g)` to Parquet;
4. separately enable `spark.eventLog.enabled` for the full event stream (EventLoggingListener).

Caveat: concurrent stages make node-level RAPL attribution approximate — Kepler's own docs say to exercise caution for absolute budgeting.

---

## Proposed architecture

```
                 +--------------------------- DRIVER JVM --------------------------------+
 Spark app --->  | SparkListener (spark.extraListeners)                                  |
                 |   onStageSubmitted / onTaskEnd / onStageCompleted                     |
                 |        | stage features (bytes read, shuffle, tasks, ResourceProfile) |
                 |        v                                                              |
                 |  Stage Profiler + Duration Predictor                                  |
                 |        (tree ensembles per arXiv:2607.11415; trained on event logs)   |
                 |        |                                                              |
                 |        v                                                              |
                 |  Carbon-Deadline Deferral Policy                                      |
                 |   - DAG precedence: criticality = downstream blocking (PCAPS)         |
                 |   - levers: FAIR pool weights (fairscheduler.xml),                    |
                 |     ExecutorAllocationClient.requestTotalExecutors(),                 |
                 |     Optional: custom TaskSchedulerImpl via ExternalClusterManager     |
                 |        |                                                              |
                 +--------|------------------ driver <----> Cluster (YARN/K8s)-----------+
                          v
        Signal plane:  Carbon trace store (Parquet, 5-15min)
          ElectricityMaps /v3/forecast  +  energymap.in (India)
          + Prophet/ARIMA fallback forecast
                          ^
        Metering plane:   Kepler DaemonSet (bare metal)
          RAPL /sys/class/powercap/intel-rapl:*/energy_uj
          -> kepler_pod_cpu_joules_total{pod,zone}
                          |
                          v
        Accounting: stage energy (delta-J) x CI -> gCO2; joined with
        SparkListener output -> evaluation Parquet
                          |
                          v
        Harness: HiBench (sleep/sort/kmeans) + TPC-DS (spark-sql-perf fork),
        baselines = FIFO / FAIR / carbon-agnostic; metrics = carbon g,
        makespan, deadline-violation rate, CPU-time cost
```

Flow: **SparkListener + stage profiler → cost model → carbon-aware deferral policy → RAPL/carbon accounting → evaluation harness**. The deferral policy is a constrained optimization in the spirit of CWM (§4): given predicted stage duration d_s, deadline slack D − t, and carbon forecast ĉ(t), choose start-time/executor-count that minimizes Σ d_s·P·ĉ(t) subject to per-job deadline — solved greedily per stage (online) with CWM-style interval budgeting; PCAPS shows precedence-awareness (upstream "bottleneck" tasks must not be deferred) is essential for DAG workloads like Spark stages.

## Risks and caveats

1. **RAPL unavailability in clouds** — bare metal required for ground truth (§2.5); Kepler degrades to estimates; verify MSR/powercap presence on the target VM before promising results (§2.5).
2. **Carbon forecast error** — EM marks real-time values preliminary and refetches 48 h (methodology); Indian real-time CI is *derived*, not published (energymap.in); Prophet/ARIMA forecasts add error on top. Report sensitivity to CI error, as CarbonScaler does (§4).
3. **Stage duration variance** — speculation, dynamic allocation exponential ramp (job-scheduling), and data skew break the i.i.d. duration assumption behind the cost model; train on event logs with per-attempt records (§5.3) and keep a HEFT-style fallback (CWM's HEFT-SL is the guaranteed-feasible fallback).
4. **No public stage-deferral API in Spark** — must go through FAIR pools, executor-count modulation, `ExternalClusterManager`, or a fork (§1.2). Budget for a fork if true stage deferral is required.
5. **Attribution error** — CPU-time-proportional energy attribution mis-charges memory-bound shuffle stages (Kepler docs); quantify with the `sleep`/`repartition` HiBench workloads.
6. **Uncited/citation-hygiene risks in the brief** — FONTE (§4) and "Li et al. 2020/2023" attributions (§5.2) could not be verified; use dSpark (e-Science 2017) and Verma et al. (JCC 2025) instead, and the verified India EF 0.675 tCO₂/MWh (CEA v22.0) rather than the stale 0.71–0.82 range.
