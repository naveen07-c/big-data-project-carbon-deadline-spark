# 04_section_contracts.md — Section Contracts

## §1 Introduction
- Purpose: Frame the problem (Spark dominance + carbon deadline tension), state the review's scope and contribution, and preview the structure.
- Inputs: 00_scope, 01_research_canon (L1–L2), 03_argument_map (tension, thesis).
- Allowed claims: Spark is widely adopted; default schedulers are carbon-agnostic; carbon intensity varies over time; review covers Nov 2025–2026 literature.
- Forbidden claims: Any claim about specific percentage savings (belongs to §4–§6).
- Required evidence: None beyond scope statement.
- Validation: Scope and temporal filter (Nov 2025+) clearly stated.

## §2 Background: Apache Spark Scheduling and Carbon-Aware Computing
- Purpose: Define terminology and explain Spark scheduling (FIFO/fair/dynamic allocation), carbon intensity signals, and the carbon–deadline trade-off.
- Inputs: 01_research_canon (terminology), 03_argument_map (tension).
- Allowed claims: Definitions of carbon-aware scheduling, deadline-aware scheduling, DAG workload, makespan.
- Forbidden claims: Quantitative results from specific papers (belong to §4–§6).
- Required evidence: Terminology definitions traceable to canon.
- Validation: All key terms defined before use.

## §3 Methodology of This Review
- Purpose: Explain source selection, temporal filter, and how papers were located and verified.
- Inputs: 00_scope, 02_evidence_table.
- Allowed claims: Search sources (arXiv, publisher sites), inclusion criterion (published ≥ 1 Nov 2025), dedup by DOI/title.
- Forbidden claims: Claiming exhaustiveness of the field.
- Required evidence: List of databases searched.
- Validation: All 5 included sources have verified publication dates ≥ Nov 2025.

## §4 Carbon-Aware and Deadline-Constrained Workflow Scheduling
- Purpose: Review workflow-level carbon-aware deadline scheduling (the closest analog to Spark DAG scheduling).
- Inputs: 02_evidence_table (claims from [1], [4]).
- Allowed claims: NP-hardness/no constant-factor approximation; CWM 42% reduction; CaWoSched 36%; job-shop upper bounds on carbon reduction.
- Forbidden claims: Attributing these results directly to Spark (they are workflow/DAG level).
- Required evidence: [1], [4] with quantitative figures.
- Validation: Numbers match source abstracts exactly; abstraction gap noted.

## §5 Energy Estimation and Carbon Attribution for Spark
- Purpose: Review how Spark energy use is estimated and validated, a prerequisite for carbon-aware Spark scheduling.
- Inputs: 02_evidence_table (claims from [2]).
- Allowed claims: Model-based estimates underestimate package energy; external monitoring reduces underestimation; RAPL as ground truth.
- Forbidden claims: Claiming carbon-aware scheduling is deployed based on these estimates (not shown).
- Required evidence: [2] percentage figures for AWS and on-premises.
- Validation: Signs and magnitudes of underestimation match source.

## §6 Elastic and Cost-Performance Scheduling in Spark
- Purpose: Review Spark-native elastic/deadline-aware scheduling with cost-performance trade-offs.
- Inputs: 02_evidence_table (claims from [3], [5]).
- Allowed claims: Elastic intermittent batched Spark processing meets deadlines at min cost; stage-level executor allocation saves cost under time budgets.
- Forbidden claims: Claiming carbon minimization (these optimize cost/time, not carbon directly).
- Required evidence: [3], [5] dataset names and percentage results.
- Validation: Dataset names (TPC-H, Yahoo Streaming, TPC-DS, SQLStorm) match sources.

## §7 Comparative Analysis and Taxonomy
- Purpose: Classify the reviewed works by objective (carbon vs. cost vs. deadline), abstraction level (workflow vs. stage vs. task), and validation (simulation vs. cluster experiment).
- Inputs: 02_evidence_table, §4–§6.
- Allowed claims: Comparative statements supported by the evidence table.
- Forbidden claims: Declaring one approach "best" across all objectives.
- Required evidence: A comparison table mapping each paper to its attributes.
- Validation: Each row traceable to a source.

## §8 Research Gaps and Future Directions
- Purpose: Identify open problems derived from the review's own analysis.
- Inputs: 03_argument_map (counterarguments, gaps), §7.
- Allowed claims: Translation gap (workflow→Spark), validation gap (energy estimation error), missing unified carbon+deadline+cost optimizer for Spark.
- Forbidden claims: "More research is needed" without specificity; overstating any gap as proven.
- Required evidence: Each gap tied to a specific limitation in §4–§6.
- Validation: Gaps are specific, prioritized, and derived from cited limitations.

## §9 Conclusion
- Purpose: Summarize findings and restate the central thesis.
- Inputs: §1–§8.
- Allowed claims: Summary statements already made elsewhere.
- Forbidden claims: New claims not supported by cited sources.
- Required evidence: None new.
- Validation: No new citations introduced.
