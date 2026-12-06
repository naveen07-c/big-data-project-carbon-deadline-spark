# BD-01: Carbon- and Deadline-Aware Task Scheduling for Apache Spark

**Theme 1: Spark Performance & Optimization — Big Data Analytics Project**

> Energy-efficient scheduling is not carbon-efficient scheduling: grid carbon intensity varies by hour. This project designs a deadline-constrained, carbon-aware Spark scheduler that shifts deferrable stages to low-carbon periods using real carbon-intensity traces, subject to explicit user deadlines, with RAPL-measured energy.

---

## 📁 Repository structure

```
big_data_project/
├── README.md                        ← this file
├── report/
│   ├── implementation_research.md   ← detailed implementation research (Spark internals, RAPL,
│   │                                   carbon APIs, existing systems, architecture)
│   └── implementation_summary.md    ← decision-ready executive summary + citation corrections
├── docs/                            ← deliverable documents
│   ├── BD-01 Project Write-up (.docx)       ← 3-page academic project write-up
│   ├── Literature review (.docx)            ← formatted literature review
│   ├── 00_scope.md … 04_section_contracts.md ← researchwrite foundation files
│   ├── literature_review.md                 ← full literature review (Markdown source)
│   ├── literature_review_linked.md          ← Markdown with clickable [N] citations
│   └── *.docx.b64                           ← base64 backups of the .docx artifacts
├── sources/                         ← QA logs & verification
│   ├── review_qa.md                 ← content QA log
│   └── final_verification.md        ← source verification (5 papers, all ≥ Nov 2025)
└── scripts/                         ← document generation scripts (Python)
    ├── bd01_match_bd36_style.py     ← generates BD-01 write-up .docx
    ├── create_docx.py               ← generates literature review .docx
    ├── verify_sources.py            ← verifies all cited papers on arXiv
    ├── add_citation_links.py        ← converts [N] citations to hyperlinks
    ├── project_writeup.py           ← earlier write-up generator variant
    └── decode_docx.sh               ← restores .docx from the .b64 backups
```

---

## 🎯 Project summary

| Item | Detail |
|------|--------|
| **Base paper** | Ishak et al., *Enhancing Task Management in Apache Spark Through Energy-Efficient Data Segregation and Time-Based Scheduling (DSFS)*, IEEE Access, Vol. 12, pp. 105080–105095, 2024. [DOI](https://doi.org/10.1109/ACCESS.2024.3435705) |
| **Base-paper limitation** | DSFS is energy-only: no grid carbon intensity, no explicit deadlines, no RAPL validation |
| **Novelty** | Deadline-constrained, carbon-aware stage deferral on Spark 3.5; India grid (POSOCO/NLDC) carbon traces; RAPL-measured energy |
| **Problem** | Minimize Σ E_s(r_s)·CI(t_s) subject to deadlines, precedence, capacity — NP-hard; two-phase heuristic (stage profiling + carbon-aware list scheduling) |
| **Datasets** | Smart-city (traffic, air quality), HiBench; carbon traces (India grid, 5-min); Spark 3.5 |
| **Metrics** | gCO₂/job, Energy (J, RAPL), deadline-miss rate, makespan, carbon-reduction %, scheduler overhead |
| **Syllabus units** | Unit 2 (Big Data Processing Frameworks), Unit 3 (Performance Optimization & Scheduling) |

## 📚 Key related work (all verified ≥ Nov 2025 unless base paper)

1. Schweisgut et al. 2026 — *Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows* (Euro-Par'26) — [arXiv:2605.27652](https://arxiv.org/abs/2605.27652)
2. Moawad et al. 2026 — *How Accurately Can the Energy Use of Spark Applications Be Estimated?* — [arXiv:2608.09359](https://arxiv.org/abs/2608.09359)
3. Chandrasekaran & Sudarshan 2026 — *Elastic Scheduling of Intermittent Query Processing* — [arXiv:2605.08601](https://arxiv.org/abs/2605.08601)
4. Bostandoost et al. 2025 — *Quantifying Carbon Reduction of DAG Workloads* (SIGMETRICS'25) — [arXiv:2512.07799](https://arxiv.org/abs/2512.07799)
5. Rateike et al. 2026 — *Stage-Level Executor Allocation in Apache Spark* — [arXiv:2607.11415](https://arxiv.org/abs/2607.11415)

## 🔧 Reproducing the documents

```bash
pip install python-docx requests
python scripts/verify_sources.py        # verifies all 5 cited papers on arXiv
python scripts/create_docx.py           # regenerates literature review .docx
python scripts/bd01_match_bd36_style.py # regenerates BD-01 write-up .docx
```

The `.docx` binaries are generated artifacts (not stored in git) — run the scripts above to rebuild them.

## 🚀 Planned implementation (see `report/implementation_research.md`)

```
┌──────────────┐   ┌──────────────┐   ┌──────────────────┐   ┌─────────────────┐
│ SparkListener│──▶│ Stage        │──▶│ Carbon-aware     │──▶│ Deferred stage  │
│ + event logs │   │ profiler     │   │ deferral policy  │   │ submission      │
│ (duration,   │   │ (duration &  │   │ (deadline check  │   │ (DAGScheduler   │
│  resources)  │   │ energy model)│   │ + CI lookahead)  │   │   hook)         │
└──────────────┘   └──────────────┘   └──────────────────┘   └─────────────────┘
                                               ▲                      │
┌──────────────┐   ┌──────────────┐            │                      ▼
│ India grid   │──▶│ Carbon trace │────────────┘            ┌─────────────────┐
│ CI traces    │   │ store + ARIMA│                         │ RAPL energy +   │
│ (POSOCO)     │   │ forecast     │                         │ carbon account  │
└──────────────┘   └──────────────┘                         └─────────────────┘
```

---
*Prepared: December 2026 · Author: [Student Name] ([Reg Number])*
