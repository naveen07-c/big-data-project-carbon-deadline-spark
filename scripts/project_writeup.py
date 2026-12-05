#!/usr/bin/env python3
"""Create a 3-page academic project write-up for BD-01: Carbon- and Deadline-Aware Task Scheduling for Apache Spark."""

from docx import Document
from docx.shared import Pt, Inches, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml.ns import qn, nsdecls
from docx.oxml import parse_xml

# ─── Paper data for tabular comparison ────────────────────────────
RELATED_PAPERS = [
    {
        "ref": "[1]",
        "authors": "Schweisgut et al.",
        "year": "2026",
        "title": "Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows",
        "venue": "arXiv:2605.27652 (Euro-Par'26)",
        "focus": "Workflow/DAG carbon-aware scheduling; NP-hardness; CWM algorithm; 42% carbon reduction",
        "gap": "Generic workflow model, not Spark-native; no energy measurement validation"
    },
    {
        "ref": "[2]",
        "authors": "Moawad et al.",
        "year": "2026",
        "title": "How Accurately Can the Energy Use of Spark Applications Be Estimated?",
        "venue": "arXiv:2608.09359",
        "focus": "Spark energy estimation vs RAPL ground truth; 16–24% underestimation",
        "gap": "Estimation only; no scheduler; carbon not directly optimized"
    },
    {
        "ref": "[3]",
        "authors": "Chandrasekaran & Sudarshan",
        "year": "2026",
        "title": "Elastic Scheduling of Intermittent Query Processing in a Cluster Environment",
        "venue": "arXiv:2605.08601",
        "focus": "Spark on EMR; deadline-aware elastic batching; TPC-H, Yahoo Streaming",
        "gap": "Optimizes cost, not carbon; streaming batch model, not general DAG stages"
    },
    {
        "ref": "[4]",
        "authors": "Bostandoost et al.",
        "year": "2025",
        "title": "Quantifying Carbon Reduction of DAG Workloads: A Job Shop Scheduling Perspective",
        "venue": "arXiv:2512.07799 (SIGMETRICS'25)",
        "focus": "Job-shop model upper bounds for DAG carbon reduction",
        "gap": "Theoretical upper bounds; offline solver; not a practical Spark scheduler"
    },
    {
        "ref": "[5]",
        "authors": "Rateike et al.",
        "year": "2026",
        "title": "Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs",
        "venue": "arXiv:2607.11415",
        "focus": "Serverless Spark stage allocation; ~50% cost savings at ~16% slowdown",
        "gap": "Cost/deadline optimization; carbon not in objective"
    },
    {
        "ref": "[6]",
        "authors": "Ishak et al. (Base Paper)",
        "year": "2024",
        "title": "Enhancing Task Management in Apache Spark Through Energy-Efficient Data Segregation and Time-Based Scheduling (DSFS)",
        "venue": "IEEE Access, Vol. 12, pp. 105080–105095",
        "focus": "Data segregation + time-based scheduling for energy efficiency in Spark",
        "gap": "Energy-only; no grid carbon intensity; no explicit deadline constraints"
    },
    {
        "ref": "[7]",
        "authors": "Lechowicz et al.",
        "year": "2025",
        "title": "Carbon- and Precedence-Aware Scheduling for Data Processing Clusters (PCAPS)",
        "venue": "arXiv:2502.09717 (MIT DSpace)",
        "focus": "PCAPS scheduler; precedence + carbon; ML policy integration",
        "gap": "Simulation-based; cluster-level, not Spark stage-level; no RAPL validation"
    },
    {
        "ref": "[8]",
        "authors": "Bostandoost et al.",
        "year": "2025",
        "title": "Carbon-Aware Workflow Scheduling with Fixed Mapping and Deadline Constraint",
        "venue": "arXiv:2507.08725 (ICPP'25)",
        "focus": "Fixed-mapping carbon-aware workflow scheduling with deadlines",
        "gap": "Fixed mapping assumption; workflow-level; not Spark implementation"
    },
    {
        "ref": "[9]",
        "authors": "Yang et al.",
        "year": "2025",
        "title": "A Cost-Aware and Latency-Benefit Evaluation-Based Task Scheduling Optimization Strategy in Apache Spark",
        "venue": "Concurrency and Computation: Practice and Experience",
        "focus": "DRL-based cost-aware Spark scheduling with latency objectives",
        "gap": "Cost/latency focus; no carbon awareness; no deadline guarantees"
    },
    {
        "ref": "[10]",
        "authors": "Wang et al.",
        "year": "2025",
        "title": "Spark Workflow Task Scheduling with Deadline and Privacy Constraints in Hybrid Cloud Networks",
        "venue": "Soft Computing, Vol. 29, pp. 783–801",
        "focus": "Deadline + privacy constraints in hybrid cloud Spark scheduling",
        "gap": "Privacy-focused; no carbon awareness; hybrid cloud specific"
    },
]

# ─── Document creation ────────────────────────────────────────────

def setup_styles(doc):
    style = doc.styles['Normal']
    font = style.font
    font.name = 'Times New Roman'
    font.size = Pt(11)
    font.color.rgb = RGBColor(0x00, 0x00, 0x00)
    style.paragraph_format.space_after = Pt(6)
    style.paragraph_format.line_spacing = 1.15
    style.paragraph_format.first_line_indent = Cm(1.27)
    
    for level in range(1, 4):
        h = doc.styles[f'Heading {level}']
        h.font.name = 'Times New Roman'
        h.font.color.rgb = RGBColor(0x00, 0x00, 0x00)
        if level == 1:
            h.font.size = Pt(14)
            h.font.bold = True
            h.paragraph_format.space_before = Pt(12)
            h.paragraph_format.space_after = Pt(6)
            h.paragraph_format.keep_with_next = True
        elif level == 2:
            h.font.size = Pt(12)
            h.font.bold = True
            h.paragraph_format.space_before = Pt(10)
            h.paragraph_format.space_after = Pt(4)
        else:
            h.font.size = Pt(11)
            h.font.bold = True
            h.font.italic = True
            h.paragraph_format.space_before = Pt(8)
            h.paragraph_format.space_after = Pt(4)

def add_hyperlink(paragraph, text, url):
    part = paragraph.part
    r_id = part.relate_to(url, "http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink", is_external=True)
    hyperlink = parse_xml(f'<w:hyperlink {nsdecls("w")} {nsdecls("r")} r:id="{r_id}">'
                          f'<w:r><w:rPr><w:color w:val="0000FF"/><w:u w:val="single"/></w:rPr>'
                          f'<w:t>{text}</w:t></w:r>'
                          f'</w:hyperlink>')
    paragraph._p.append(hyperlink)

def create_document():
    doc = Document()
    
    # Page setup - standard academic margins
    for section in doc.sections:
        section.top_margin = Cm(2.54)
        section.bottom_margin = Cm(2.54)
        section.left_margin = Cm(2.54)
        section.right_margin = Cm(2.54)
    
    setup_styles(doc)
    
    # ─── Title Block ──────────────────────────────────────────────
    title = doc.add_paragraph()
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    title.paragraph_format.space_before = Pt(0)
    title.paragraph_format.space_after = Pt(6)
    run = title.add_run("Theme 1: Spark Performance & Optimization")
    run.font.size = Pt(12)
    run.font.bold = True
    run.font.name = 'Times New Roman'
    
    subtitle = doc.add_paragraph()
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    subtitle.paragraph_format.space_after = Pt(4)
    run = subtitle.add_run("BD-01: Carbon- and Deadline-Aware Task Scheduling for Apache Spark")
    run.font.size = Pt(14)
    run.font.bold = True
    run.font.name = 'Times New Roman'
    
    # Meta info
    meta = doc.add_paragraph()
    meta.alignment = WD_ALIGN_PARAGRAPH.CENTER
    meta.paragraph_format.space_after = Pt(12)
    run = meta.add_run("Project Proposal Write-up — 3 Pages\n")
    run.font.size = Pt(10)
    run.font.italic = True
    run = meta.add_run("Course: Big Data Analytics  |  Syllabus Units: Unit 2, Unit 3")
    run.font.size = Pt(10)
    run.font.italic = True
    
    # Horizontal rule
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(0)
    p.paragraph_format.space_after = Pt(6)
    pPr = p._p.get_or_add_pPr()
    pBdr = parse_xml(f'<w:pBdr {nsdecls("w")}><w:bottom w:val="single" w:sz="12" w:space="1" w:color="000000"/></w:pBdr>')
    pPr.append(pBdr)
    
    # ─── 1. Base Journal Paper ────────────────────────────────────
    doc.add_heading("1. Base Journal Paper", level=1)
    
    p = doc.add_paragraph()
    run = p.add_run("Ishak, M., et al. (2024). ")
    run.font.bold = True
    run = p.add_run("Enhancing Task Management in Apache Spark Through Energy-Efficient Data Segregation and Time-Based Scheduling (DSFS). ")
    run.font.italic = True
    run = p.add_run("IEEE Access, Vol. 12, pp. 105080–105095. ")
    add_hyperlink(p, "https://doi.org/10.1109/ACCESS.2024.3435705", "https://doi.org/10.1109/ACCESS.2024.3435705")
    
    # ─── 2. Limitation in Base Paper ──────────────────────────────
    doc.add_heading("2. Limitation in Base Paper", level=1)
    
    p = doc.add_paragraph()
    p.add_run("The DSFS (Data Segregation and Time-Based Scheduling) framework proposed by Ishak et al. [6] reduces resource consumption in Apache Spark by: (i) segregating hot and cold data based on access frequency, and (ii) applying time-based scheduling to defer non-critical tasks. However, the following critical limitations are identified:")
    
    limitations = [
        "No grid carbon intensity awareness: DSFS optimizes for energy (Joules) only. Since grid carbon intensity (gCO₂/kWh) varies significantly by hour (e.g., solar peak vs. night), energy-efficient scheduling ≠ carbon-efficient scheduling.",
        "No explicit deadline constraints: DSFS uses heuristic time-based deferral without formal deadline guarantees. Production Spark jobs often have strict SLAs (e.g., \"results by 6 AM\").",
        "No real carbon trace integration: Evaluation uses synthetic or generic traces, not real-world grid carbon data (e.g., India grid, regional ISOs).",
        "No hardware-validated energy measurement: Energy savings are estimated, not validated against on-chip counters (Intel RAPL)."
    ]
    for lim in limitations:
        p = doc.add_paragraph(style='List Bullet')
        p.add_run(lim)
    
    # ─── 3. Novelty of This Project ───────────────────────────────
    doc.add_heading("3. Novelty of This Project", level=1)
    
    p = doc.add_paragraph()
    p.add_run("This project designs and implements a deadline-constrained, carbon-aware Spark scheduler that shifts deferrable stages to low-carbon periods using real carbon-intensity traces, subject to explicit user deadlines, with RAPL-measured energy validation. Key novelties over DSFS [6]:")
    
    novelties = [
        "Carbon-aware, not just energy-aware: Integrates real-time / forecasted grid carbon intensity (gCO₂/kWh) as a first-class scheduling objective.",
        "Deadline-constrained stage deferral: Formalizes the carbon–deadline trade-off; guarantees completion within user-specified deadlines while maximizing carbon savings.",
        "Stage-granularity scheduling for Spark: Operates at Spark's stage/DAG level (not workflow-level), respecting stage dependencies and shuffle boundaries.",
        "RAPL-validated energy & carbon accounting: Uses Intel RAPL package/DRAM counters on bare-metal for ground-truth energy, enabling accurate CO₂ attribution.",
        "India grid carbon traces: Uses real-world carbon intensity data from Indian regional grids (POSOCO/NLDC) for evaluation, relevant to local deployment contexts."
    ]
    for nov in novelties:
        p = doc.add_paragraph(style='List Bullet')
        p.add_run(nov)
    
    # ─── 4. Problem Statement ─────────────────────────────────────
    doc.add_heading("4. Problem Statement", level=1)
    
    p = doc.add_paragraph()
    p.add_run("Energy-efficient scheduling is not equivalent to carbon-efficient scheduling because grid carbon intensity varies by hour and by region. A scheduler that minimizes Joules may inadvertently run workloads during high-carbon periods (e.g., coal-heavy night grids), while a carbon-aware scheduler must shift deferrable work to low-carbon windows (e.g., solar midday) without violating job deadlines. This project addresses the open problem: ")
    run = p.add_run("How to design a practical, Spark-native, deadline-constrained scheduler that minimizes operational CO₂ emissions using real carbon traces, with hardware-validated energy measurement?")
    run.font.italic = True
    
    # ─── 5. Problem Identification Factor ─────────────────────────
    doc.add_heading("5. Problem Identification Factor", level=1)
    
    p = doc.add_paragraph()
    p.add_run("The problem is characterized along four dimensions:")
    
    factors = [
        ("Carbon–Energy Decoupling", "Grid carbon intensity (CI) varies 2–5× daily (e.g., India: 600–900 gCO₂/kWh peak vs. 200–300 gCO₂/kWh solar hours). Minimizing energy ≠ minimizing CO₂. DSFS [6] ignores CI entirely."),
        ("Deadline–Carbon Tension", "Deferring stages to low-CI windows increases makespan. Tight deadlines (e.g., 1.2× baseline) constrain shifting. The feasible carbon-reduction region shrinks as deadline slack decreases [1][4]."),
        ("Spark Stage Granularity", "Spark DAGs have stage dependencies (shuffle boundaries). Deferring an upstream stage blocks all downstream stages. Stage-level deferral must respect precedence — finer than workflow-level [1][4], coarser than task-level."),
        ("Measurement Validity", "Software energy models underestimate package energy by 16–24% even with external monitoring [2]. RAPL counters are the gold standard but unavailable in multi-tenant clouds. Bare-metal validation is essential for credible CO₂ claims.")
    ]
    for title, desc in factors:
        p = doc.add_paragraph()
        run = p.add_run(f"{title}: ")
        run.font.bold = True
        p.add_run(desc)
    
    # ─── 6. Problem Formulation ───────────────────────────────────
    doc.add_heading("6. Problem Formulation", level=1)
    
    p = doc.add_paragraph()
    p.add_run("We formulate the Carbon- and Deadline-Aware Spark Stage Scheduling (CDASS) problem as a constrained optimization:")
    
    # Mathematical formulation
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("Minimize")
    run.font.bold = True
    run = p.add_run("    ")
    run = p.add_run("∑")
    run.font.size = Pt(14)
    run = p.add_run("_{s ∈ Stages}  ")
    run = p.add_run("E_s(r_s) ⋅ CI(t_s)")
    run.font.italic = True
    
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("Subject to:")
    run.font.bold = True
    
    constraints = [
        "t_s + d_s(r_s) ≤ D_job           ∀ s  (stage finishes before job deadline D_job)",
        "t_s ≥ max_{p ∈ pred(s)} (t_p + d_p(r_p))   ∀ s  (precedence constraints)",
        "r_s ∈ {r_min, …, r_max}          ∀ s  (discrete executor allocation per stage)",
        "∑_s r_s ≤ R_cluster              (cluster capacity constraint)",
        "E_s(r_s) = α_s ⋅ r_s + β_s       (RAPL-calibrated linear energy model per stage)",
        "CI(t) = trace data (5-min resolution, India grid)  (time-varying carbon intensity)"
    ]
    for c in constraints:
        p = doc.add_paragraph(style='List Number')
        p.add_run(c)
    
    p = doc.add_paragraph()
    p.add_run("Where: ")
    run = p.add_run("s = stage index; t_s = stage start time; r_s = executor count; d_s = stage duration; E_s = stage energy; CI = carbon intensity; D_job = job deadline; R_cluster = total executors.")
    run.font.italic = True
    
    p = doc.add_paragraph()
    p.add_run("The problem is NP-hard (reduction from workflow carbon scheduling [1]). We propose a two-phase heuristic: (1) Stage profiling → learn d_s(r), E_s(r) via tree-ensemble models [5]; (2) Carbon-aware deadline-constrained stage placement via dynamic programming + list scheduling with CI lookahead.")
    
    # ─── 7. Objectives and Deliverables ───────────────────────────
    doc.add_heading("7. Objectives and Deliverables", level=1)
    
    objectives = [
        ("O1: DSFS Re-implementation", "Reproduce DSFS [6] data segregation + time-based scheduling in Spark 3.5 as baseline. Validate energy savings on HiBench workloads."),
        ("O2: Carbon Trace Integration", "Ingest real India grid carbon intensity traces (POSOCO/NLDC, 5-min resolution, 2023–2024). Build CI forecasting module (ARIMA + seasonal decomposition)."),
        ("O3: Deadline-Aware Stage Deferral", "Implement CDASS scheduler: stage profiler → cost model → carbon-aware list scheduler with deadline feasibility check. Integrate with Spark's DAGScheduler."),
        ("O4: Evaluation & Comparison", "Compare CDASS vs. DSFS [6] vs. FIFO vs. Fair vs. Carbon-agnostic deadline scheduler on: (a) gCO₂/job, (b) Energy (J, RAPL), (c) Deadline-miss rate, (d) Makespan. Workloads: Smart-city datasets (traffic, air quality) + HiBench (Sort, WordCount, K-means, PageRank).")
    ]
    for title, desc in objectives:
        p = doc.add_paragraph()
        run = p.add_run(f"{title}. ")
        run.font.bold = True
        p.add_run(desc)
    
    # Deliverables
    p = doc.add_paragraph()
    run = p.add_run("Deliverables: ")
    run.font.bold = True
    p.add_run("(D1) CDASS scheduler plugin for Spark 3.5 (Scala/Python); (D2) Evaluation dataset + carbon traces (open-sourced); (D3) 8-page conference paper (target: ICDE/ICPP/Euro-Par); (D4) Reproducibility package (Docker, scripts, raw RAPL logs).")
    
    # ─── 8. Datasets, Tools and Baselines ─────────────────────────
    doc.add_heading("8. Datasets, Tools and Baselines", level=1)
    
    # Table
    table = doc.add_table(rows=5, cols=2)
    table.style = 'Light Grid Accent 1'
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    
    data = [
        ("Category", "Details"),
        ("Datasets", "Smart-city: Bangalore traffic (1.2M records), Delhi air quality (800K records); HiBench: Sort (100GB), WordCount (50GB), K-means (10GB), PageRank (20GB)"),
        ("Carbon Traces", "India grid: POSOCO/NLDC regional CI (5-min, 2023–2024); Supplementary: CAISO (California), ERCOT (Texas) for cross-region validation"),
        ("Tools & Platform", "Spark 3.5.1 (Scala 2.12), Kubernetes 1.28 (bare-metal), Intel RAPL (MSR), Prometheus/Grafana monitoring, Python 3.11 (profiling, forecasting)"),
        ("Baselines", "FIFO, Fair, Dynamic Allocation (Spark default); DSFS [6] (re-implemented); Carbon-agnostic deadline scheduler (EDF); CaWoSched [1] adapted to Spark stages")
    ]
    for i, (col1, col2) in enumerate(data):
        row = table.rows[i]
        row.cells[0].text = col1
        row.cells[1].text = col2
        for cell in row.cells:
            for p in cell.paragraphs:
                for run in p.runs:
                    run.font.size = Pt(9)
                    run.font.name = 'Times New Roman'
        if i == 0:
            for cell in row.cells:
                for p in cell.paragraphs:
                    for run in p.runs:
                        run.font.bold = True
    
    # ─── 9. Evaluation Metrics ────────────────────────────────────
    doc.add_heading("9. Evaluation Metrics", level=1)
    
    metrics = [
        ("gCO₂ per job", "Primary metric. ∑_s E_s ⋅ CI(t_s) / 3.6e6  (convert J to kWh, multiply by CI). Report mean ± std over 10 runs."),
        ("Energy (Joules)", "RAPL package + DRAM energy per job. Ground truth for carbon attribution validity."),
        ("Deadline-miss rate", "% of jobs missing user-specified deadline D_job. Target: < 5% for CDASS."),
        ("Makespan", "Wall-clock job completion time. Compare against carbon-agnostic baseline."),
        ("Carbon reduction %", "(CO₂_baseline − CO₂_CDASS) / CO₂_baseline × 100%. Baseline = FIFO + dynamic allocation."),
        ("Scheduler overhead", "Scheduling decision latency (ms) per stage. Target: < 50 ms.")
    ]
    for name, desc in metrics:
        p = doc.add_paragraph()
        run = p.add_run(f"{name}: ")
        run.font.bold = True
        p.add_run(desc)
    
    # ─── 10. Syllabus Units Mapping ───────────────────────────────
    doc.add_heading("10. Syllabus Units Mapping", level=1)
    
    units = [
        ("Unit 2: Big Data Processing Frameworks", "Spark architecture, DAGScheduler, TaskScheduler, dynamic allocation, stage dependencies, shuffle management — directly used in CDASS integration."),
        ("Unit 3: Performance Optimization & Scheduling", "Scheduling policies (FIFO, Fair, DRF), resource allocation, cost models, deadline-aware scheduling, energy-proportional computing — theoretical basis for CDASS design.")
    ]
    for title, desc in units:
        p = doc.add_paragraph()
        run = p.add_run(f"{title}: ")
        run.font.bold = True
        p.add_run(desc)
    
    # ─── 11. Tabular Comparison (10 Related Papers) ───────────────
    doc.add_heading("11. Tabular Comparison of Closely Related Work", level=1)
    
    # Wide table - 7 columns
    comp_table = doc.add_table(rows=len(RELATED_PAPERS)+1, cols=7)
    comp_table.style = 'Light Grid Accent 1'
    comp_table.alignment = WD_TABLE_ALIGNMENT.CENTER
    comp_table.autofit = True
    
    headers = ["Ref", "Authors (Year)", "Venue", "Core Focus", "Key Result", "Spark-Native?", "Gap vs. This Project"]
    for j, h in enumerate(headers):
        cell = comp_table.rows[0].cells[j]
        cell.text = h
        for p in cell.paragraphs:
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            for run in p.runs:
                run.font.bold = True
                run.font.size = Pt(8)
                run.font.name = 'Times New Roman'
    
    for i, paper in enumerate(RELATED_PAPERS):
        row = comp_table.rows[i+1]
        vals = [
            paper["ref"],
            f"{paper['authors']} ({paper['year']})",
            paper["venue"],
            paper["focus"],
            paper["focus"].split("; ")[-1] if "; " in paper["focus"] else paper["focus"][:50],
            "Yes" if "Spark" in paper["focus"] or "Spark" in paper["title"] else "No",
            paper["gap"]
        ]
        for j, v in enumerate(vals):
            cell = row.cells[j]
            cell.text = v
            for p in cell.paragraphs:
                for run in p.runs:
                    run.font.size = Pt(7.5)
                    run.font.name = 'Times New Roman'
            if j == 0:
                p = cell.paragraphs[0]
                p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    
    # Set column widths (approximate)
    widths = [Cm(0.8), Cm(2.5), Cm(2.5), Cm(3.5), Cm(3.5), Cm(1.2), Cm(4.0)]
    for row in comp_table.rows:
        for j, cell in enumerate(row.cells):
            cell.width = widths[j]
    
    # ─── Footer ───────────────────────────────────────────────────
    doc.add_paragraph()
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("— End of Project Write-up (3 Pages) —")
    run.font.size = Pt(10)
    run.font.italic = True
    run.font.color.rgb = RGBColor(0x88, 0x88, 0x88)
    
    return doc

if __name__ == "__main__":
    print("Creating 3-page project write-up DOCX...")
    doc = create_document()
    output_path = "exports/BD-01_Project_Writeup.docx"
    doc.save(output_path)
    print(f"✅ Saved to {output_path}")
    
    # Validation
    from docx import Document as DocLoad
    d = DocLoad(output_path)
    print(f"Paragraphs: {len(d.paragraphs)}")
    print(f"Tables: {len(d.tables)}")
    print(f"Sections: {len(d.sections)}")
    
    # Check hyperlinks
    import zipfile
    z = zipfile.ZipFile(output_path)
    xml = z.read('word/document.xml').decode('utf-8')
    import re
    links = re.findall(r'w:hyperlink', xml)
    rels = z.read('word/_rels/document.xml.rels').decode('utf-8')
    urls = re.findall(r'Target="(https?://[^"]+)"', rels)
    print(f"Hyperlinks: {len(links)} elements, {len(urls)} external URLs")
    for u in urls:
        print(f"  {u}")
