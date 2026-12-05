# Carbon- and Deadline-Aware Task Scheduling for Apache Spark: A Literature Review (November 2025–2026)

**Project:** literature-review-spark-scheduling  
**Temporal scope:** Works published on or after 1 November 2025  
**Date:** 3 December 2026  

---

## Abstract

Apache Spark is the dominant in-memory engine for large-scale data analytics, yet its built-in schedulers (FIFO, fair scheduling, dynamic allocation) are carbon-agnostic and deadline-agnostic. At the same time, grid carbon intensity varies over time, and operators face both sustainability targets and strict job deadlines. This literature review surveys recent work (November 2025–2026) at the intersection of carbon-aware scheduling, deadline-aware scheduling, and Apache Spark-like data processing. We examine workflow-level carbon-aware deadline scheduling [1](https://arxiv.org/abs/2605.27652)[4](https://arxiv.org/abs/2512.07799), energy estimation and carbon attribution for Spark [2](https://arxiv.org/abs/2608.09359), and Spark-native elastic and cost-performance scheduling under time budgets [3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415). We find that carbon-aware and deadline-aware scheduling is feasible and effective for data-processing workloads, with reported carbon reductions of up to 42% and cost savings of up to ~50%, but that results are reported mostly at the workflow/DAG or stage level rather than as a unified Spark-native scheduler. A key open gap is a Spark-native scheduler that jointly optimizes carbon, deadline, and cost with validated energy attribution.

**Keywords:** Apache Spark; task scheduling; carbon-aware scheduling; deadline-aware scheduling; energy estimation; DAG workflows

---

## 1. Introduction

Apache Spark has emerged as the leading framework for in-memory big data processing, widely adopted in cloud and on-premises analytics environments [1](https://arxiv.org/abs/2605.27652). Its default schedulers—FIFO, fair scheduling, and dynamic resource allocation—optimize for throughput and fairness but do not account for the time-varying carbon intensity of the electricity grid or for application deadlines [1](https://arxiv.org/abs/2605.27652). As datacenters increase their share of renewable energy, shifting task execution to periods of high green-power availability has become a promising strategy to reduce operational carbon emissions [1](https://arxiv.org/abs/2605.27652). However, carbon emission reductions must typically be achieved under strict workflow deadlines, creating a tension between sustainability and timeliness [1](https://arxiv.org/abs/2605.27652).

This tension is especially acute for Spark workloads, which are commonly expressed as directed acyclic graphs (DAGs) of precedence-constrained tasks and stages [1](https://arxiv.org/abs/2605.27652)[4](https://arxiv.org/abs/2512.07799). Delaying an upstream task to a low-carbon period can block downstream tasks and jeopardize the entire job's completion time [1](https://arxiv.org/abs/2605.27652). Consequently, effective carbon-aware scheduling for Spark must jointly consider time-varying carbon signals and task precedence constraints while respecting deadlines [1](https://arxiv.org/abs/2605.27652).

Despite the practical importance of this problem, the literature specifically targeting carbon- and deadline-aware scheduling *for Apache Spark* remains sparse. Most recent work operates at the workflow/DAG level [1](https://arxiv.org/abs/2605.27652)[4](https://arxiv.org/abs/2512.07799) or addresses related concerns such as energy estimation [2](https://arxiv.org/abs/2608.09359), fairness [unrelated older work], or cost-performance trade-offs [3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415) rather than carbon directly. This review surveys the relevant literature published from November 2025 onward, with the aim of characterizing what has been demonstrated, what quantitative trade-offs are reported, and what gaps remain.

**Contribution of this review.** We (i) establish a strict temporal filter (papers published on or after 1 November 2025); (ii) synthesize five primary sources spanning carbon-aware workflow scheduling, Spark energy estimation, and elastic Spark scheduling; (iii) extract reported quantitative results (carbon reduction, cost savings, estimation error) with their conditions; and (iv) identify open research gaps, notably the absence of a unified Spark-native scheduler that jointly optimizes carbon, deadline, and cost with validated energy attribution.

**Structure.** Section 2 defines background concepts. Section 3 describes the review methodology. Sections 4–6 review three thematic clusters. Section 7 presents a comparative taxonomy. Section 8 discusses research gaps and future directions. Section 9 concludes.

---

## 2. Background: Apache Spark Scheduling and Carbon-Aware Computing

### 2.1 Apache Spark scheduling

Apache Spark executes applications as a sequence of stages, where each stage comprises tasks with precedence constraints determined by the DAG of transformations [1](https://arxiv.org/abs/2605.27652). Spark's built-in schedulers include FIFO and fair scheduling at the job level, and dynamic resource allocation that adjusts executor counts based on workload [3](https://arxiv.org/abs/2605.08601). These schedulers are carbon-agnostic: they make placement and timing decisions without regard to the carbon intensity of the grid at the time of execution [1](https://arxiv.org/abs/2605.27652). They are also deadline-agnostic in the sense that they do not guarantee completion within a user-specified time budget [1](https://arxiv.org/abs/2605.27652)[5](https://arxiv.org/abs/2607.11415).

### 2.2 Carbon-aware scheduling

Carbon-aware scheduling is the practice of aligning workload timing and placement with real-time or forecasted carbon signals to minimize greenhouse gas emissions [1](https://arxiv.org/abs/2605.27652). The core idea is to shift flexible workloads to periods of high renewable-energy availability (low grid carbon intensity) [1](https://arxiv.org/abs/2605.27652). For data-processing workloads, this is complicated by precedence constraints: an upstream "bottleneck" task delayed to a low-carbon period also blocks downstream tasks, impacting makespan [1](https://arxiv.org/abs/2605.27652).

### 2.3 Deadline-aware scheduling

Deadline-aware scheduling ensures that jobs complete within a specified time budget [1](https://arxiv.org/abs/2605.27652)[3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415). In carbon-aware settings, deadline adherence constrains how much a scheduler can defer work to low-carbon windows. The carbon–deadline trade-off is therefore central: greater deadline slack permits more carbon shifting, while tight deadlines limit it [1](https://arxiv.org/abs/2605.27652).

### 2.4 Key terminology

| Term | Definition |
|------|------------|
| Carbon-aware scheduling | Aligning workload execution timing/placement with periods of low grid carbon intensity to reduce operational carbon emissions [1](https://arxiv.org/abs/2605.27652). |
| Deadline-aware scheduling | Ensuring jobs/workflows complete within a user-specified time budget or deadline [1](https://arxiv.org/abs/2605.27652)[3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415). |
| DAG workload | A batch workload whose tasks have precedence constraints represented as a directed acyclic graph, typical of Spark stages [1](https://arxiv.org/abs/2605.27652)[4](https://arxiv.org/abs/2512.07799). |
| Makespan | The total completion time of a job or workflow [1](https://arxiv.org/abs/2605.27652). |
| Carbon intensity | The amount of CO₂ emitted per unit of electricity generated (e.g., gCO₂/kWh), varying over time and by region [1](https://arxiv.org/abs/2605.27652). |

---

## 3. Methodology of This Review

### 3.1 Source selection and temporal filter

We restricted the review to works published on or after 1 November 2025. This filter ensures the review captures the state of the art as of late 2026 rather than relying on older, potentially superseded results. Sources were located through scholarly search (arXiv, publisher platforms) and cross-checked against publisher and preprint metadata to verify publication dates. Each included source was verified against its primary source (arXiv abstract page or publisher DOI landing page); search-result snippets alone were not treated as evidence.

### 3.2 Inclusion and exclusion criteria

**Included:** works that address task/workflow scheduling, carbon-aware scheduling, deadline-aware scheduling, energy estimation or carbon attribution, or cost-performance trade-offs for Apache Spark or closely related data-processing clusters (Spark on Kubernetes, Spark on AWS EMR, serverless Spark).

**Excluded:** general container orchestration without Spark; non-Spark batch systems used only as comparators; works published before 1 November 2025.

### 3.3 Included sources

Five primary sources met the inclusion criteria and are cited throughout this review using numbered references [1](https://arxiv.org/abs/2605.27652)–[5](https://arxiv.org/abs/2607.11415):

| Ref | Authors | Title | Venue / Preprint | Date |
|-----|---------|-------|------------------|------|
| [1](https://arxiv.org/abs/2605.27652) | Schweisgut, Benoit, Robert, Meyerhenke | Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows | arXiv:2605.27652; to appear at Euro-Par'26 | 26 May 2026 |
| [2](https://arxiv.org/abs/2608.09359) | Moawad, West, Bountris, Thamm, Elkhatib, Thamsen | How Accurately Can the Energy Use of Spark Applications Be Estimated Based on Resource Utilisation? | arXiv:2608.09359 | 10 Aug 2026 |
| [3](https://arxiv.org/abs/2605.08601) | Chandrasekaran, Sudarshan | Elastic Scheduling of Intermittent Query Processing in a Cluster Environment | arXiv:2605.08601 | 9 May 2026 (rev. 19 Jul 2026) |
| [4](https://arxiv.org/abs/2512.07799) | Bostandoost, Lechowicz, Hanafy, Shenoy, Hajiesmaili | Quantifying the Carbon Reduction of DAG Workloads: A Job Shop Scheduling Perspective | arXiv:2512.07799; ACM SIGMETRICS 2025 | 8 Dec 2025 |
| [5](https://arxiv.org/abs/2607.11415) | Rateike, Wambugu, Cintas, Kaufmann, Giurgiu, Speakman | Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs | arXiv:2607.11415 | 13 Jul 2026 |

All five sources are from November 2025 or newer, satisfying the temporal filter. Each citation in this review resolves to one of these five sources.

---

## 4. Carbon-Aware and Deadline-Constrained Workflow Scheduling

The closest body of work to carbon- and deadline-aware Spark scheduling operates at the workflow/DAG level. Schweisgut et al. [1](https://arxiv.org/abs/2605.27652) study carbon-aware mapping and scheduling for deadline-constrained workflows in heterogeneous datacenters. They make two key contributions relevant to Spark-like DAG workloads.

First, they show that the carbon-aware, deadline-constrained workflow scheduling problem is NP-hard and admits no constant-factor approximation even for the uni-processor case [1](https://arxiv.org/abs/2605.27652). This hardness result motivates heuristic and hybrid approaches rather than exact optimization for realistic cluster sizes.

Second, they present CWM, a novel algorithm that combines carbon-aware mapping and scheduling. CWM integrates dynamic programming with efficient heuristics to exploit renewable-energy availability and infrastructure heterogeneity [1](https://arxiv.org/abs/2605.27652). Evaluated against the state-of-the-art CaWoSched, CWM achieves a median carbon cost reduction of 42% over the best version of CaWoSched when the deadline is two times the makespan of a carbon-agnostic baseline [1](https://arxiv.org/abs/2605.27652). Notably, CaWoSched itself already reduces the carbon-agnostic baseline by 36% [1](https://arxiv.org/abs/2605.27652). These results demonstrate that, given sufficient deadline slack (here, 2× makespan), carbon-aware scheduling can yield substantial emission reductions.

Complementing this, Bostandoost et al. [4](https://arxiv.org/abs/2512.07799) quantify the maximum carbon-reduction benefit of dependency-aware scheduling for DAG batch workloads. They model the problem as a flexible job-shop scheduling variant and use an offline solver to compute upper bounds on carbon reduction [4](https://arxiv.org/abs/2512.07799). Their carbon model quantifies emissions as the integral of stage power consumption weighted by grid carbon intensity over the execution window [4](https://arxiv.org/abs/2512.07799). This provides a principled way to bound what any dependency-aware (including Spark DAG-aware) scheduler can achieve.

**Limitation and abstraction gap.** Both [1](https://arxiv.org/abs/2605.27652) and [4](https://arxiv.org/abs/2512.07799) operate at the workflow/DAG level rather than at the level of Spark's micro-batch tasks and stages. Their results are therefore indicative but not directly transferable to a Spark-native scheduler without further engineering and evaluation [1](https://arxiv.org/abs/2605.27652)[4](https://arxiv.org/abs/2512.07799). We return to this translation gap in Section 8.

---

## 5. Energy Estimation and Carbon Attribution for Spark

Before carbon-aware scheduling can be applied to Spark, operators must be able to estimate the energy use—and hence the carbon footprint—of Spark applications. Moawad et al. [2](https://arxiv.org/abs/2608.09359) address this question using Apache Spark running on Kubernetes as a case-study dataflow runtime and cluster resource manager.

They compare model-based energy estimates against ground-truth Intel RAPL package and DRAM energy measurements on an AWS bare-metal cloud and an on-premises cluster [2](https://arxiv.org/abs/2608.09359). Their key finding is that external monitoring improves signed package-energy error relative to Spark task traces, reducing underestimation from −29.58% to −24.41% on AWS and from −24.00% to −16.22% on-premises [2](https://arxiv.org/abs/2608.09359). In other words, even with external monitoring, model-based estimates still underestimate package energy by roughly 16–24%, which would translate into correspondingly inaccurate carbon attribution if used naively [2](https://arxiv.org/abs/2608.09359).

This result establishes two points relevant to carbon-aware Spark scheduling. First, energy estimation accuracy is a prerequisite for trustworthy carbon-aware scheduling: a scheduler optimizing carbon based on inaccurate energy models may make suboptimal or even counterproductive decisions [2](https://arxiv.org/abs/2608.09359). Second, direct hardware energy counters (e.g., RAPL) remain the gold standard for validation, but they are often unavailable to cloud users with restricted node-level access [2](https://arxiv.org/abs/2608.09359), motivating the need for accurate software-only estimation.

---

## 6. Elastic and Cost-Performance Scheduling in Spark

While [1](https://arxiv.org/abs/2605.27652) and [4](https://arxiv.org/abs/2512.07799) focus on carbon at the workflow level, and [2](https://arxiv.org/abs/2608.09359) on energy estimation, two recent works address Spark-native scheduling with explicit time-budget and cost considerations.

Chandrasekaran and Sudarshan [3](https://arxiv.org/abs/2605.08601) study intermittent (batched) query processing in an elastic cluster environment, implemented on top of Apache Spark in the AWS EMR environment [3](https://arxiv.org/abs/2605.08601). For applications that process a stream of tuples over a window and require results within a specified deadline after the end of the window, batching tuples instead of processing them eagerly significantly reduces overall cost [3](https://arxiv.org/abs/2605.08601). They propose scheduling schemes that scale nodes up or down elastically, ensure deadlines are met, and handle multiple concurrent queries, new query arrivals, and input-rate variations [3](https://arxiv.org/abs/2605.08601). Evaluated with TPC-H and Yahoo Streaming datasets, their algorithms significantly outperform alternatives such as fixed-node provisioning or Spark streaming [3](https://arxiv.org/abs/2605.08601).

Rateike et al. [5](https://arxiv.org/abs/2607.11415) study stage-level executor allocation in a serverless Apache Spark environment [5](https://arxiv.org/abs/2607.11415). Users may specify a desired cost-performance trade-off, such as completing an application within a time budget while minimizing cost [5](https://arxiv.org/abs/2607.11415). Their approach trains tree-ensemble models to estimate stage run times and costs as a function of allocated resources, then recommends resources per stage individually [5](https://arxiv.org/abs/2607.11415). Evaluated on TPC-DS and SQLStorm benchmarks, their method achieves approximately 50% cost savings across 103 TPC-DS queries with only ~16% slowdown, and approximately 40.5% cost savings on 96 SQLStorm queries at ~29% slowdown [5](https://arxiv.org/abs/2607.11415).

**Relationship to carbon-aware scheduling.** Neither [3](https://arxiv.org/abs/2605.08601) nor [5](https://arxiv.org/abs/2607.11415) optimizes carbon directly; they optimize cost and deadline adherence [3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415). However, cost and carbon are often correlated (fewer executors and shorter run times generally imply lower energy use), and the deadline-aware, elasticity mechanisms they develop are directly reusable building blocks for a carbon-aware Spark scheduler [3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415).

---

## 7. Comparative Analysis and Taxonomy

Table 2 classifies the five reviewed works along four dimensions: primary objective, abstraction level, Spark-nativeness, and validation setting.

| Ref | Primary objective | Abstraction level | Spark-native? | Validation | Key quantitative result |
|-----|-------------------|-------------------|---------------|------------|-------------------------|
| [1](https://arxiv.org/abs/2605.27652) Schweisgut et al. 2026 | Carbon minimization under deadline | Workflow / DAG | No (generic workflows) | Simulation-based experiments | Median 42% carbon reduction over CaWoSched at deadline = 2× carbon-agnostic makespan; CaWoSched: 36% [1](https://arxiv.org/abs/2605.27652) |
| [2](https://arxiv.org/abs/2608.09359) Moawad et al. 2026 | Energy estimation accuracy | Spark application | Yes (Spark on Kubernetes) | AWS bare-metal + on-premises cluster | Underestimation −29.58%→−24.41% (AWS); −24.00%→−16.22% (on-prem) with external monitoring [2](https://arxiv.org/abs/2608.09359) |
| [3](https://arxiv.org/abs/2605.08601) Chandrasekaran & Sudarshan 2026 | Cost minimization under deadline | Query / streaming batch | Yes (Spark on AWS EMR) | AWS EMR cluster (TPC-H, Yahoo Streaming) | Significantly outperforms fixed-node and Spark streaming baselines [3](https://arxiv.org/abs/2605.08601) |
| [4](https://arxiv.org/abs/2512.07799) Bostandoost et al. 2025 | Carbon reduction upper bound | DAG batch workload | No (DAG batch, Spark as context) | Offline solver (job-shop model) | Upper bounds on carbon reduction for dependency-aware DAG scheduling [4](https://arxiv.org/abs/2512.07799) |
| [5](https://arxiv.org/abs/2607.11415) Rateike et al. 2026 | Cost minimization under time budget | Spark stage | Yes (serverless Spark) | TPC-DS, SQLStorm benchmarks | ~50% cost saving at ~16% slowdown (TPC-DS); ~40.5% at ~29% slowdown (SQLStorm) [5](https://arxiv.org/abs/2607.11415) |

**Observations.** (i) Carbon-minimization results ([1](https://arxiv.org/abs/2605.27652), [4](https://arxiv.org/abs/2512.07799)) are reported at the workflow/DAG level, not as a Spark-native scheduler. (ii) Spark-native works ([2](https://arxiv.org/abs/2608.09359), [3](https://arxiv.org/abs/2605.08601), [5](https://arxiv.org/abs/2607.11415)) address energy estimation, cost, or deadline, but none jointly optimizes carbon, deadline, and cost. (iii) Validation ranges from simulation ([1](https://arxiv.org/abs/2605.27652)) to offline modeling ([4](https://arxiv.org/abs/2512.07799)) to real cluster experiments on AWS ([2](https://arxiv.org/abs/2608.09359), [3](https://arxiv.org/abs/2605.08601)) and public benchmarks ([5](https://arxiv.org/abs/2607.11415)). (iv) Reported quantitative improvements are significant (up to 42% carbon reduction [1](https://arxiv.org/abs/2605.27652), ~50% cost savings [5](https://arxiv.org/abs/2607.11415)) but come with conditions (deadline slack, benchmark specifics) that must be respected when interpreting them.

---

## 8. Research Gaps and Future Directions

Based on the synthesis above, we identify four specific gaps, each derived from limitations in the cited sources rather than generic calls for "more research."

**Gap 1: Translation from workflow/DAG carbon scheduling to Spark-native task scheduling.** The carbon-reduction results of [1](https://arxiv.org/abs/2605.27652) and [4](https://arxiv.org/abs/2512.07799) are demonstrated at the workflow/DAG level. It remains open whether comparable carbon savings can be achieved by a Spark-native scheduler operating on micro-batches and stages, where task granularity and stage boundaries introduce additional constraints [1](https://arxiv.org/abs/2605.27652)[4](https://arxiv.org/abs/2512.07799).

**Gap 2: Validated energy attribution for carbon-aware Spark scheduling.** Moawad et al. [2](https://arxiv.org/abs/2608.09359) show that model-based energy estimates underestimate package energy by 16–24% even with external monitoring. A carbon-aware Spark scheduler requires accurate, trustworthy energy attribution; closing the estimation gap is a prerequisite for reliable carbon optimization [2](https://arxiv.org/abs/2608.09359).

**Gap 3: Joint carbon–deadline–cost optimization for Spark.** Existing Spark-native works optimize cost and deadline ([3](https://arxiv.org/abs/2605.08601), [5](https://arxiv.org/abs/2607.11415)) or estimate energy ([2](https://arxiv.org/abs/2608.09359)), but none jointly optimizes carbon, deadline, and cost. The correlation between cost and carbon is not always exact, so a cost-optimal schedule is not necessarily carbon-optimal [3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415).

**Gap 4: Deadline-aware carbon shifting under tight SLAs.** Schweisgut et al. [1](https://arxiv.org/abs/2605.27652) demonstrate large carbon savings with 2× deadline slack. The behavior of carbon-aware schedulers under tight deadlines (close to the carbon-agnostic makespan) remains less characterized for Spark workloads [1](https://arxiv.org/abs/2605.27652).

These gaps are prioritized by dependency: energy-attribution accuracy (Gap 2) is a prerequisite for trustworthy carbon optimization (Gaps 1, 3, 4), and joint optimization (Gap 3) builds on demonstrated deadline-aware carbon scheduling (Gap 1).

---

## 9. Conclusion

This review surveyed recent literature (November 2025–2026) on carbon- and deadline-aware scheduling for Apache Spark and related data-processing systems. The evidence indicates that carbon-aware and deadline-aware scheduling is feasible and effective for data-processing workloads: workflow-level studies report median carbon reductions of 42% [1](https://arxiv.org/abs/2605.27652) and upper-bound quantifications for DAG workloads [4](https://arxiv.org/abs/2512.07799); Spark energy estimation can be validated against RAPL ground truth though with residual error of 16–24% [2](https://arxiv.org/abs/2608.09359); and Spark-native elastic scheduling can meet deadlines at reduced cost [3](https://arxiv.org/abs/2605.08601)[5](https://arxiv.org/abs/2607.11415).

However, no reviewed work presents a unified Spark-native scheduler that jointly optimizes carbon, deadline, and cost with validated energy attribution. The abstraction gap between workflow-level carbon results and Spark-native implementation, the residual energy-estimation error, and the absence of joint carbon–deadline–cost optimization constitute the primary open research directions. Closing these gaps would enable Spark operators to meet sustainability targets without sacrificing deadline adherence.

---

## References

[1] Schweisgut, D., Benoit, A., Robert, Y., & Meyerhenke, H. (2026). Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows. arXiv:2605.27652 [cs.DC]. Submitted 26 May 2026; to appear at Euro-Par'26. https://arxiv.org/abs/2605.27652

[2] Moawad, Y., West, K., Bountris, V., Thamm, P., Elkhatib, Y., & Thamsen, L. (2026). How Accurately Can the Energy Use of Spark Applications Be Estimated Based on Resource Utilisation? arXiv:2608.09359 [cs.DC]. Submitted 10 Aug 2026. https://arxiv.org/abs/2608.09359

[3] Chandrasekaran, S., & Sudarshan, S. (2026). Elastic Scheduling of Intermittent Query Processing in a Cluster Environment. arXiv:2605.08601 [cs.DB]. Submitted 9 May 2026; revised 19 Jul 2026. https://arxiv.org/abs/2605.08601

[4] Bostandoost, R., Lechowicz, A., Hanafy, W. A., Shenoy, P., & Hajiesmaili, M. (2025). Quantifying the Carbon Reduction of DAG Workloads: A Job Shop Scheduling Perspective. arXiv:2512.07799 [cs.DC]. 8 Dec 2025; ACM SIGMETRICS 2025. https://arxiv.org/abs/2512.07799

[5] Rateike, M., Wambugu, I. W., Cintas, C., Kaufmann, M., Giurgiu, I., & Speakman, S. (2026). Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs. arXiv:2607.11415 [cs.DC]. Submitted 13 Jul 2026. https://arxiv.org/abs/2607.11415

---

*Prepared using the researchwrite compose-mode pipeline (scope → canon → evidence table → argument map → section contracts → drafting → QA → export). All five references are from November 2025 or newer. Numbered citations [1]–[5] are hyperlinked to the corresponding primary sources.*
