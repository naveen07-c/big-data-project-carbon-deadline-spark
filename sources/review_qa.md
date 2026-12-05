# QA Log — Literature Review (Carbon- and Deadline-Aware Task Scheduling for Apache Spark)

## Gate checks (researchwrite compose-mode Steps 8–9)

### Temporal filter (all sources ≥ 1 November 2025) — PASS
| Ref | Paper | Verified date | ≥ Nov 2025? | Source |
|-----|-------|---------------|-------------|--------|
| [1] | Schweisgut et al., Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows | 26 May 2026 | Yes | arxiv.org/abs/2605.27652 |
| [2] | Moawad et al., How Accurately Can the Energy Use of Spark Applications Be Estimated? | 10 Aug 2026 | Yes | arxiv.org/abs/2608.09359 |
| [3] | Chandrasekaran & Sudarshan, Elastic Scheduling of Intermittent Query Processing | 9 May 2026 (rev. 19 Jul 2026) | Yes | arxiv.org/abs/2605.08601 |
| [4] | Bostandoost et al., Quantifying the Carbon Reduction of DAG Workloads | 8 Dec 2025 | Yes | arxiv.org/abs/2512.07799 |
| [5] | Rateike et al., Stage-Level Executor Allocation in Apache Spark | 13 Jul 2026 | Yes | arxiv.org/abs/2607.11415 |

### Citation traceability — PASS
- Every in-text citation marker [1]–[5] resolves to exactly one reference in the reference list.
- Each reference includes authors, title, venue/preprint ID, date, and URL.
- In the DOCX export, each citation marker [N] is a clickable hyperlink to the corresponding arXiv primary source (verified: 5 external URL relationships in document.xml.rels; 122 hyperlink refs in body).

### Quantitative claim accuracy — PASS
- [1] median 42% carbon reduction over CaWoSched at deadline = 2× carbon-agnostic makespan; CaWoSched 36% — matches source abstract.
- [2] underestimation −29.58%→−24.41% (AWS); −24.00%→−16.22% (on-premises) with external monitoring — matches source abstract.
- [5] ~50% cost saving at ~16% slowdown (103 TPC-DS queries); ~40.5% at ~29% slowdown (96 SQLStorm queries) — matches source abstract.
- [3] significant outperformance over fixed-node and Spark streaming on TPC-H and Yahoo Streaming — matches source abstract (qualitative; no specific % claimed in text beyond "significantly outperform").

### Section contract compliance — PASS
- §1 Introduction: scope + temporal filter stated; no quantitative results.
- §2 Background: terminology defined; no paper-specific results.
- §3 Methodology: sources, filter, inclusion/exclusion criteria documented.
- §4–§6: claims limited to allowed evidence from evidence table; abstraction gaps noted.
- §7: comparison table traceable to sources; no "best overall" claim.
- §8: gaps specific, derived from cited limitations, prioritized.
- §9: no new citations introduced.

### DOCX export — PASS
- File: exports/literature_review.docx (valid ZIP/DOCX, 20,984 bytes).
- Includes table of contents (--toc).
- Hyperlinked citations [1]–[5] resolve to primary sources.
- Markdown source: literature_review_linked.md (with links) and literature_review.md (canonical).

### Residual risks
- All five sources are preprints (arXiv) or to-appear conference papers; peer-reviewed publication status should be re-checked before final submission to a venue.
- [1] and [4] are workflow/DAG-level, not Spark-native; the abstraction gap is explicitly acknowledged in §4 and §8 (Gap 1).
- [3] and [5] optimize cost/deadline, not carbon directly; relationship to carbon-aware scheduling is noted as correlational, not causal.

## Recommended next step
Re-verify peer-reviewed publication status of the five sources (Euro-Par'26, ACM SIGMETRICS 2025, etc.) and update the reference list with any published DOI/venue details before final submission.
