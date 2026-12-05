# 01_research_canon.md — Hard Facts and Constraints

## Literature facts (each traced to a source)

| # | Statement | Source |
|---|-----------|--------|
| L1 | Carbon-aware scheduling for data processing benefits from knowledge of both time-varying carbon intensity and task precedence constraints. | Schweisgut et al. (2026), arXiv:2605.27652 [1] |
| L2 | The carbon-aware, deadline-constrained workflow scheduling problem is NP-hard and admits no constant-factor approximation even for the uni-processor case. | Schweisgut et al. (2026), arXiv:2605.27652 [1] |
| L3 | A novel algorithm CWM (combining carbon-aware mapping and scheduling with dynamic programming and heuristics) achieves a median carbon cost reduction of 42% over the best version of CaWoSched when the deadline is 2× the makespan of a carbon-agnostic baseline. | Schweisgut et al. (2026), arXiv:2605.27652 [1] |
| L4 | CaWoSched itself reduces the carbon-agnostic baseline by 36%. | Schweisgut et al. (2026), arXiv:2605.27652 [1] |
| L5 | Model-based energy estimates for Spark applications on Kubernetes underestimate package energy; external monitoring reduces underestimation from −29.58% to −24.41% on AWS bare-metal and from −24.00% to −16.22% on-premises. | Moawad et al. (2026), arXiv:2608.09359 [2] |
| L6 | Intel RAPL package and DRAM energy counters provide ground truth for validating energy/carbon attribution in Spark. | Moawad et al. (2026), arXiv:2608.09359 [2] |
| L7 | Intermittent (batched) query processing on Spark, with elastic node scaling (up/down), can meet deadlines at minimum cost and significantly outperform fixed-node or Spark-streaming baselines on TPC-H and Yahoo Streaming datasets. | Chandrasekaran & Sudarshan (2026), arXiv:2605.08601 [3] |
| L8 | A flexible job-shop scheduling model quantifies the upper bound on carbon reduction achievable by dependency-aware scheduling of DAG batch workloads. | Bostandoost et al. (2025), arXiv:2512.07799 [4] |
| L9 | Stage-level executor allocation in serverless Spark, using tree-ensemble models to estimate stage run time and cost, achieves ~50% cost savings across 103 TPC-DS queries at ~16% slowdown, and ~40.5% on 96 SQLStorm queries at ~29% slowdown. | Rateike et al. (2026), arXiv:2607.11415 [5] |

## Terminology definitions
- **Carbon-aware scheduling**: aligning workload execution timing/placement with periods of low grid carbon intensity to reduce operational carbon emissions.
- **Deadline-aware scheduling**: ensuring jobs/workflows complete within a user-specified time budget or deadline.
- **DAG workload**: a batch workload whose tasks have precedence constraints represented as a directed acyclic graph (typical of Spark stages).
- **Makespan**: total completion time of a job/workflow.

## Forbidden claims
- Do not claim any scheduler is "the first" carbon-aware Spark scheduler without verifying novelty against the cited sources.
- Do not claim specific percentage carbon savings for Spark unless the cited paper measures Spark directly (only [1], [3], [5] report quantitative results; [2] reports energy estimation error).
- Do not generalize workflow-level results ([1], [4]) to Spark task-level scheduling without noting the abstraction gap.

## Unresolved claims / open questions
- Whether carbon-aware workflow scheduling results ([1], [4]) transfer directly to Spark's micro-batch task model remains an open translation question.
- The interaction between deadline pressure and carbon shifting under Spark's stage-based execution is not yet fully characterized.
