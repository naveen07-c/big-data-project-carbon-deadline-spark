# 02_evidence_table.md — Claim → Evidence Mapping

| Claim | Evidence / Source | Strength | Usable section | Risk | Status |
|-------|-------------------|----------|----------------|------|--------|
| Carbon-aware data-processing scheduling needs time-varying carbon + precedence knowledge | [1] Schweisgut et al. 2026, arXiv:2605.27652 | evidence-backed | §3, §4 | Low | usable |
| Deadline-constrained carbon-aware scheduling is NP-hard, no constant-factor approximation (uni-processor) | [1] Schweisgut et al. 2026 | evidence-backed | §4 | Low | usable |
| CWM algorithm: median 42% carbon reduction over CaWoSched at deadline = 2× carbon-agnostic makespan | [1] Schweisgut et al. 2026 | evidence-backed | §4, §7 | Medium (workflow-level, not Spark-native) | usable |
| CaWoSched: 36% carbon reduction over carbon-agnostic baseline | [1] Schweisgut et al. 2026 | evidence-backed | §4 | Low | usable |
| Spark energy estimates underestimate package energy; external monitoring cuts underestimation (−29.58%→−24.41% AWS; −24.00%→−16.22% on-prem) | [2] Moawad et al. 2026, arXiv:2608.09359 | evidence-backed | §5 | Low | usable |
| RAPL package/DRAM counters as ground truth for Spark energy/carbon attribution | [2] Moawad et al. 2026 | evidence-backed | §5 | Low | usable |
| Elastic intermittent batched Spark query processing meets deadlines at min cost; beats fixed-node & Spark streaming (TPC-H, Yahoo Streaming) | [3] Chandrasekaran & Sudarshan 2026, arXiv:2605.08601 | evidence-backed | §6 | Low | usable |
| Flexible job-shop model upper-bounds carbon reduction for dependency-aware DAG batch workloads | [4] Bostandoost et al. 2025, arXiv:2512.07799 | evidence-backed | §4, §7 | Medium (DAG batch, Spark-mentioned as context) | usable |
| Stage-level executor allocation in serverless Spark: ~50% cost saving (TPC-DS, ~16% slowdown); ~40.5% (SQLStorm, ~29% slowdown) | [5] Rateike et al. 2026, arXiv:2607.11415 | evidence-backed | §6 | Low | usable |
| Tree-ensemble models estimate per-stage run time and cost as function of allocated resources | [5] Rateike et al. 2026 | evidence-backed | §6 | Low | usable |
