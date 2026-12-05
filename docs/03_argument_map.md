# 03_argument_map.md — Argument Map

## Scientific tension
Spark is the dominant in-memory big-data analytics engine, yet its default schedulers (FIFO, fair) are carbon-agnostic and deadline-agnostic. Meanwhile, datacenter carbon intensity varies over time, and operators face sustainability targets plus job deadlines. The tension: reducing operational carbon by shifting work to low-carbon periods can conflict with deadline adherence, especially for precedence-constrained DAG workloads typical of Spark.

## Central research question
How do recent (Nov 2025–2026) approaches reconcile carbon-awareness with deadline-awareness in Spark-like data processing, and what quantitative trade-offs (carbon vs. makespan vs. cost) do they report?

## Central thesis
Recent literature shows carbon-aware and deadline-aware scheduling is feasible and effective for data-processing workloads, but results are mostly reported at the workflow/DAG or stage level rather than as a unified Spark-native scheduler; energy estimation accuracy remains a prerequisite for trustworthy carbon attribution, and elastic stage-level resource allocation offers a practical path to cost-performance trade-offs under deadlines.

## Supporting arguments
| Argument | Claim | Evidence (from evidence table) | Limitation |
|----------|-------|-------------------------------|------------|
| A1 | Carbon-aware scheduling must jointly consider carbon intensity and precedence constraints | [1] NP-hardness result; CWM algorithm | Workflow/DAG model, not Spark micro-batch tasks |
| A2 | Deadline-aware carbon scheduling yields large carbon savings with modest deadline slack | [1] 42% reduction at 2× makespan; [4] job-shop upper bounds | Abstraction gap to Spark-native implementation |
| A3 | Accurate energy/carbon estimation is required before carbon-aware Spark scheduling can be trusted | [2] model-based estimates underestimate energy; RAPL validation | Estimation error still −16% to −24% even with monitoring |
| A4 | Elastic, deadline-aware Spark scheduling can cut cost significantly under time budgets | [3] intermittent batched processing; [5] stage-level executor allocation | [3] is query-streaming, [5] is cost-focused not carbon-focused |

## Counterarguments
- Workflow-level carbon results ([1], [4]) may not transfer to Spark's stage/task model → acknowledged as translation gap; addressed by framing §4 as "workflow/DAG layer" and §6 as "Spark-native layer."
- Cost optimization ([5]) is not carbon optimization → acknowledged; cost and carbon are correlated but distinct objectives.

## Final move
The reader should conclude that carbon- and deadline-aware scheduling for Spark is an active, promising direction (Nov 2025–2026), with concrete algorithms and quantified trade-offs, but a unified Spark-native scheduler that jointly optimizes carbon, deadline, and cost with validated energy attribution remains an open research gap.
