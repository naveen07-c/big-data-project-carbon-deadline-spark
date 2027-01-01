# Original review requirements

| Original item | Status | Evidence or remaining work |
| --- | --- | --- |
| Preserve the Spark FIFO and FAIR comparison and urgent priority | Verified | The original run and the repeated trials remain archived. Spark events confirm FAIR pool assignments. In the native-stage probe, urgent q42 completed while the flexible result stage waited. |
| Start-time sensitivity | Verified | Six randomly sampled live start times with paired savings distributions and a replay across all 24 start hours. |
| Repeats, variation, idle energy, and dedicated host | Partial | Five live repeats per sampled hour and arm. The archive reports means, sample standard deviations, no-query package energy, and job timings. Both live studies used a shared desktop and compressed trace time. A dedicated-host run with physical-time waits remains open. |
| Real TPC-DS workloads and mixed urgency | Partial | Two genuine SF1 query definitions and a 12-query wall-clock pilot with arrivals across 23 compressed trace hours. The three-worker sustained runs exceed two minutes per arm, but the individual queries run in seconds. Multi-minute individual queries on a larger dataset remain open. |
| Multiple trace weeks and forecast errors | Verified in replay | India and Great Britain historical data; previous-day India forecasts and archived NESO forecasts, compared with perfect foresight. NESO forecast issue times are unavailable in the archived endpoint. |
| Stronger live baselines | Verified | FIFO, FAIR, BD-01, a DSFS-style energy-only arm, a carbon-only arm, and the non-interrupting Let's Wait Awhile adaptation. |
| Native stage deferral | Verified for result stages | The Spark 3.5.10 overlay holds a dependency-ready native result stage, then submits its tasks after release. Evidence includes the parent completion, the hold and release, the first task, urgent progress, and result checks. Stage-policy generalization and broader fault testing remain open. |
| Three or four workers and per-node energy | Partial | Three co-located worker endpoints and three executor JVMs on one physical host. The machine supplies one CPU package energy counter. Three or more physical workers and separate node-level energy readings are still required. |
| Sensitivity to deadline slack and flexible share | Verified in replay | Four slack values and three flexible shares, with active and idle energy assumptions. |
| Preserve raw results and verify report tables | Verified | The original peak-start result remains under `results/live`. The follow-up archives trials, sample counters, event evidence, forecasts, and the new results tables. |
| Incremental commits and individual contributions | Partial | Follow-up work is in incremental commits. The available Git history cannot establish the students' personal division of work. Both team members must confirm their own contribution statements. |
| BD-36 template attribution and AI disclosure | Documented | The Word/PDF report and [contribution notes](CONTRIBUTIONS.md) credit the layout references and disclose Codex use on the follow-up. Earlier AI use requires team confirmation. |
| Viva readiness | Pending team review | The contribution notes identify which code paths and measurements both team members should be prepared to explain. |

[Repeated trials and replay](REVIEW_RESULTS.md) · [Native-stage experiment](NATIVE_SPARK.md) · [Protocol](REVIEW_PROTOCOL.md)
