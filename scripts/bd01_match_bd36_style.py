#!/usr/bin/env python3
"""Reformat BD-01 Project Write-up to match BD-36 Literature Survey's exact formatting/style.
BD-36 is the reference standard — BD-01 gets the same fonts, colors, spacing, margins, table style."""

from docx import Document
from docx.shared import Pt, Inches, Cm, RGBColor, Emu
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml.ns import qn, nsdecls
from docx.oxml import parse_xml
import re

# ─── BD-36 style constants ────────────────────────────────────────
# Font: Times New Roman (default), Aptos for title block
DEFAULT_FONT = 'Times New Roman'
TITLE_FONT = 'Aptos'
HEADING_COLOR = RGBColor(0x1F, 0x38, 0x64)  # Dark blue
HEADING1_SIZE = Pt(14)   # 28 half-points
HEADING2_SIZE = Pt(12)   # 24 half-points
TITLE_SIZE = Pt(20)      # 254000 EMU
INFO_SIZE = Pt(16)       # 203200 EMU
NORMAL_SIZE = Pt(12)     # Default from docDefaults

# Margins: 1 inch all around
MARGIN = Inches(1)

# Heading spacing (in twips)
H1_SPACE_BEFORE = Pt(12)   # 240 twips
H1_SPACE_AFTER = Pt(6)     # 120 twips
H2_SPACE_BEFORE = Pt(8)    # 160 twips
H2_SPACE_AFTER = Pt(4)     # 80 twips

# Reference paragraph
REF_SPACE_AFTER = Pt(6)    # 120 twips
REF_LINE = Pt(13.8)        # 276 twips (line spacing)

# Table
TABLE_WIDTH_DXA = 13680


def add_hyperlink(paragraph, text, url):
    """Add a clickable hyperlink to a paragraph."""
    part = paragraph.part
    r_id = part.relate_to(url, "http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink", is_external=True)
    hyperlink = parse_xml(f'<w:hyperlink {nsdecls("w")} {nsdecls("r")} r:id="{r_id}">'
                          f'<w:r><w:rPr><w:color w:val="0563C1"/><w:u w:val="single"/></w:rPr>'
                          f'<w:t>{text}</w:t></w:r>'
                          f'</w:hyperlink>')
    paragraph._p.append(hyperlink)


def setup_styles(doc):
    """Configure styles to match BD-36 exactly."""
    # Normal style - Times New Roman 12pt (BD-36 default)
    style = doc.styles['Normal']
    font = style.font
    font.name = DEFAULT_FONT
    font.size = NORMAL_SIZE
    font.color.rgb = RGBColor(0x00, 0x00, 0x00)
    style.paragraph_format.space_after = Pt(0)
    style.paragraph_format.line_spacing = 1.0
    style.paragraph_format.first_line_indent = Cm(0)

    # Heading 1 - Times New Roman 14pt bold, dark blue (1F3864)
    h1 = doc.styles['Heading 1']
    h1.font.name = DEFAULT_FONT
    h1.font.size = HEADING1_SIZE
    h1.font.bold = True
    h1.font.color.rgb = HEADING_COLOR
    h1.paragraph_format.space_before = H1_SPACE_BEFORE
    h1.paragraph_format.space_after = H1_SPACE_AFTER
    h1.paragraph_format.keep_with_next = True
    h1.paragraph_format.first_line_indent = Cm(0)

    # Heading 2 - Times New Roman 12pt bold, dark blue (1F3864)
    h2 = doc.styles['Heading 2']
    h2.font.name = DEFAULT_FONT
    h2.font.size = HEADING2_SIZE
    h2.font.bold = True
    h2.font.color.rgb = HEADING_COLOR
    h2.paragraph_format.space_before = H2_SPACE_BEFORE
    h2.paragraph_format.space_after = H2_SPACE_AFTER
    h2.paragraph_format.keep_with_next = True
    h2.paragraph_format.first_line_indent = Cm(0)

    # Heading 3
    h3 = doc.styles['Heading 3']
    h3.font.name = DEFAULT_FONT
    h3.font.size = Pt(11)
    h3.font.bold = True
    h3.font.italic = True
    h3.font.color.rgb = HEADING_COLOR
    h3.paragraph_format.space_before = Pt(8)
    h3.paragraph_format.space_after = Pt(4)


def add_title_block(doc):
    """Create title block matching BD-36 style exactly."""
    # Empty paragraph
    doc.add_paragraph()
    doc.add_paragraph()

    # Title 1: [Course Name] ([Course Code]) - Aptos 20pt bold centered
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("[Course Name] ([Course Code])")
    run.font.name = TITLE_FONT
    run.font.size = TITLE_SIZE
    run.font.bold = True
    run.font.color.rgb = RGBColor(0x00, 0x00, 0x00)

    doc.add_paragraph()
    doc.add_paragraph()

    # Title 2: BD-01 title - Aptos 20pt bold centered
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("BD-01: Carbon- and Deadline-Aware Task Scheduling for Apache Spark")
    run.font.name = TITLE_FONT
    run.font.size = TITLE_SIZE
    run.font.bold = True
    run.font.color.rgb = RGBColor(0x00, 0x00, 0x00)

    # Title 3: Theme - Aptos 20pt bold centered
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("Theme 1: Spark Performance & Optimization")
    run.font.name = TITLE_FONT
    run.font.size = TITLE_SIZE
    run.font.bold = True
    run.font.color.rgb = RGBColor(0x00, 0x00, 0x00)

    doc.add_paragraph()

    # Student info - Aptos 16pt bold, right-aligned (BD-36 style)
    info_lines = [
        "Name: [Student Name]",
        "Registration Number: [Reg Number]",
        "Course: [Course Name]",
        "Course Code: [Course Code]"
    ]
    for line in info_lines:
        p = doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.RIGHT
        run = p.add_run(line)
        run.font.name = TITLE_FONT
        run.font.size = INFO_SIZE
        run.font.bold = True
        run.font.color.rgb = RGBColor(0x00, 0x00, 0x00)

    doc.add_paragraph()


def add_content_paragraph(doc, text, style='Normal'):
    """Add a content paragraph with Times New Roman formatting."""
    p = doc.add_paragraph(style=style)
    run = p.add_run(text)
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    return p


def add_list_paragraph(doc, text):
    """Add a list paragraph."""
    p = doc.add_paragraph(style='List Paragraph')
    run = p.add_run(text)
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    return p


def add_math_paragraph(doc, text):
    """Add a centered math/formula paragraph."""
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run(text)
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    run.font.italic = True
    return p


def create_table(doc, headers, rows, col_widths=None):
    """Create a table matching BD-36 style (single line borders, Times New Roman)."""
    table = doc.add_table(rows=len(rows)+1, cols=len(headers))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER

    # Set table borders to single line (BD-36 style)
    tbl = table._tbl
    tblPr = tbl.tblPr
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        f'<w:top w:val="single" w:color="auto" w:sz="4"/>'
        f'<w:left w:val="single" w:color="auto" w:sz="4"/>'
        f'<w:bottom w:val="single" w:color="auto" w:sz="4"/>'
        f'<w:right w:val="single" w:color="auto" w:sz="4"/>'
        f'<w:insideH w:val="single" w:color="auto" w:sz="4"/>'
        f'<w:insideV w:val="single" w:color="auto" w:sz="4"/>'
        f'</w:tblBorders>'
    )
    tblPr.append(borders)

    # Header row
    for j, header in enumerate(headers):
        cell = table.rows[0].cells[j]
        cell.text = header
        for p in cell.paragraphs:
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            for run in p.runs:
                run.font.name = DEFAULT_FONT
                run.font.size = Pt(9)
                run.font.bold = True

    # Data rows
    for i, row_data in enumerate(rows):
        for j, cell_text in enumerate(row_data):
            cell = table.rows[i+1].cells[j]
            cell.text = str(cell_text)
            for p in cell.paragraphs:
                for run in p.runs:
                    run.font.name = DEFAULT_FONT
                    run.font.size = Pt(9)

    # Set column widths
    if col_widths:
        for row in table.rows:
            for j, cell in enumerate(row.cells):
                if j < len(col_widths):
                    cell.width = col_widths[j]

    return table


def create_document():
    doc = Document()

    # Page setup - 1 inch margins all around (BD-36 style)
    for section in doc.sections:
        section.top_margin = MARGIN
        section.bottom_margin = MARGIN
        section.left_margin = MARGIN
        section.right_margin = MARGIN

    setup_styles(doc)
    add_title_block(doc)

    # ══════════════════════════════════════════════════════════════
    # SECTION 1: Base Journal Paper
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("1. Base Journal Paper", level=1)

    p = doc.add_paragraph()
    run = p.add_run("Ishak, M., et al. (2024). ")
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    run.font.bold = True
    run = p.add_run("Enhancing Task Management in Apache Spark Through Energy-Efficient Data Segregation and Time-Based Scheduling (DSFS). ")
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    run.font.italic = True
    run = p.add_run("IEEE Access, Vol. 12, pp. 105080–105095. ")
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    add_hyperlink(p, "https://doi.org/10.1109/ACCESS.2024.3435705", "https://doi.org/10.1109/ACCESS.2024.3435705")

    # ══════════════════════════════════════════════════════════════
    # SECTION 2: Limitation in Base Paper
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("2. Limitation in Base Paper", level=1)

    add_content_paragraph(doc,
        "The DSFS (Data Segregation and Time-Based Scheduling) framework proposed by Ishak et al. [6] reduces resource consumption in Apache Spark by: (i) segregating hot and cold data based on access frequency, and (ii) applying time-based scheduling to defer non-critical tasks. However, the following critical limitations are identified:")

    limitations = [
        "No grid carbon intensity awareness: DSFS optimizes for energy (Joules) only. Since grid carbon intensity (gCO₂/kWh) varies significantly by hour (e.g., solar peak vs. night), energy-efficient scheduling ≠ carbon-efficient scheduling.",
        "No explicit deadline constraints: DSFS uses heuristic time-based deferral without formal deadline guarantees. Production Spark jobs often have strict SLAs (e.g., \"results by 6 AM\").",
        "No real carbon trace integration: Evaluation uses synthetic or generic traces, not real-world grid carbon data (e.g., India grid, regional ISOs).",
        "No hardware-validated energy measurement: Energy savings are estimated, not validated against on-chip counters (Intel RAPL)."
    ]
    for lim in limitations:
        add_list_paragraph(doc, lim)

    # ══════════════════════════════════════════════════════════════
    # SECTION 3: Novelty of This Project
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("3. Novelty of This Project", level=1)

    add_content_paragraph(doc,
        "This project designs a deadline-constrained, carbon-aware Spark scheduler that shifts deferrable stages to low-carbon periods using real carbon-intensity traces, subject to explicit user deadlines, with RAPL-measured energy validation. Key novelties over DSFS [6]:")

    novelties = [
        "Carbon-aware, not just energy-aware: Integrates real-time / forecasted grid carbon intensity (gCO₂/kWh) as a first-class scheduling objective.",
        "Deadline-constrained stage deferral: Formalizes the carbon–deadline trade-off; guarantees completion within user-specified deadlines while maximizing carbon savings.",
        "Stage-granularity scheduling for Spark: Operates at Spark's stage/DAG level (not workflow-level), respecting stage dependencies and shuffle boundaries.",
        "RAPL-validated energy & carbon accounting: Uses Intel RAPL package/DRAM counters on bare-metal for ground-truth energy, enabling accurate CO₂ attribution.",
        "India grid carbon traces: Uses real-world carbon intensity data from Indian regional grids (POSOCO/NLDC) for evaluation, relevant to local deployment contexts."
    ]
    for nov in novelties:
        add_list_paragraph(doc, nov)

    # ══════════════════════════════════════════════════════════════
    # SECTION 4: Problem Statement
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("4. Problem Statement", level=1)

    add_content_paragraph(doc,
        "Energy-efficient scheduling is not equivalent to carbon-efficient scheduling because grid carbon intensity varies by hour and by region. A scheduler that minimizes Joules may inadvertently run workloads during high-carbon periods (e.g., coal-heavy night grids), while a carbon-aware scheduler must shift deferrable work to low-carbon windows (e.g., solar midday) without violating job deadlines. This project addresses the open problem:")

    p = doc.add_paragraph()
    p.paragraph_format.first_line_indent = Cm(1.27)
    run = p.add_run("How to design a practical, Spark-native, deadline-constrained scheduler that minimizes operational CO₂ emissions using real carbon traces, with hardware-validated energy measurement?")
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    run.font.italic = True

    # ══════════════════════════════════════════════════════════════
    # SECTION 5: Problem Identification Factor
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("5. Problem Identification Factor", level=1)

    add_content_paragraph(doc, "The problem is characterized along four dimensions:")

    factors = [
        ("Carbon–Energy Decoupling", "Grid carbon intensity (CI) varies through the day (all-India weighted-average emission factor: 0.675 tCO₂/MWh, CEA CO₂ Baseline Database v22.0, FY 2025-26). Minimizing energy ≠ minimizing CO₂. DSFS [6] ignores CI entirely."),
        ("Deadline–Carbon Tension", "Deferring stages to low-CI windows increases makespan. Tight deadlines (e.g., 1.2× baseline) constrain shifting. The feasible carbon-reduction region shrinks as deadline slack decreases [1][4]."),
        ("Spark Stage Granularity", "Spark DAGs have stage dependencies (shuffle boundaries). Deferring an upstream stage blocks all downstream stages. Stage-level deferral must respect precedence — finer than workflow-level [1][4], coarser than task-level."),
        ("Measurement Validity", "Software energy models underestimate package energy by 16–24% even with external monitoring [2]. RAPL counters are the gold standard but unavailable in multi-tenant clouds. Bare-metal validation is essential for credible CO₂ claims.")
    ]
    for title, desc in factors:
        p = doc.add_paragraph()
        run = p.add_run(f"{title}: ")
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE
        run.font.bold = True
        run = p.add_run(desc)
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE

    # ══════════════════════════════════════════════════════════════
    # SECTION 6: Problem Formulation
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("6. Problem Formulation", level=1)

    add_content_paragraph(doc,
        "We formulate the Carbon- and Deadline-Aware Spark Stage Scheduling (CDASS) problem as a constrained optimization:")

    # Mathematical formulation
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("Minimize")
    run.font.bold = True
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    run = p.add_run("    ")
    run = p.add_run("∑")
    run.font.size = Pt(14)
    run.font.name = DEFAULT_FONT
    run = p.add_run("_{s ∈ Stages}  ")
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    run = p.add_run("E_s(r_s) ⋅ CI(t_s)")
    run.font.italic = True
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE

    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("Subject to:")
    run.font.bold = True
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE

    constraints = [
        "t_s + d_s(r_s) ≤ D_job           ∀ s  (stage finishes before job deadline D_job)",
        "t_s ≥ max_{p ∈ pred(s)} (t_p + d_p(r_p))   ∀ s  (precedence constraints)",
        "r_s ∈ {r_min, …, r_max}          ∀ s  (discrete executor allocation per stage)",
        "∑_s r_s ≤ R_cluster              (cluster capacity constraint)",
        "E_s(r_s) = α_s ⋅ r_s + β_s       (RAPL-calibrated linear energy model per stage)",
        "CI(t) = trace data (5-min resolution, India grid)  (time-varying carbon intensity)"
    ]
    for c in constraints:
        add_list_paragraph(doc, c)

    add_content_paragraph(doc,
        "Where: s = stage index; t_s = stage start time; r_s = executor count; d_s = stage duration; E_s = stage energy; CI = carbon intensity; D_job = job deadline; R_cluster = total executors.")

    add_content_paragraph(doc,
        "The problem is NP-hard (reduction from workflow carbon scheduling [1]). We propose a two-phase heuristic: (1) Stage profiling → learn d_s(r), E_s(r) via tree-ensemble models [5]; (2) Carbon-aware deadline-constrained stage placement via dynamic programming + list scheduling with CI lookahead.")

    # ══════════════════════════════════════════════════════════════
    # SECTION 7: Objectives and Deliverables
    # ══════════════════════════════════════════════════════════════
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
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE
        run = p.add_run(desc)
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE

    p = doc.add_paragraph()
    run = p.add_run("Deliverables: ")
    run.font.bold = True
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE
    run = p.add_run("(D1) CDASS scheduler plugin for Spark 3.5 (Scala/Python); (D2) Evaluation dataset + carbon traces (open-sourced); (D3) 8-page conference paper (target: ICDE/ICPP/Euro-Par); (D4) Reproducibility package (Docker, scripts, raw RAPL logs).")
    run.font.name = DEFAULT_FONT
    run.font.size = NORMAL_SIZE

    # ══════════════════════════════════════════════════════════════
    # SECTION 8: Datasets, Tools and Baselines
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("8. Datasets, Tools and Baselines", level=1)

    headers = ["Category", "Details"]
    rows = [
        ["Datasets", "Smart-city: Bangalore traffic (1.2M records), Delhi air quality (800K records); HiBench: Sort (100GB), WordCount (50GB), K-means (10GB), PageRank (20GB)"],
        ["Carbon Traces", "India grid: POSOCO/NLDC regional CI (5-min, 2023–2024); Supplementary: CAISO (California), ERCOT (Texas) for cross-region validation"],
        ["Tools & Platform", "Spark 3.5.1 (Scala 2.12), Kubernetes 1.28 (bare-metal), Intel RAPL (MSR), Prometheus/Grafana monitoring, Python 3.11 (profiling, forecasting)"],
        ["Baselines", "FIFO, Fair, Dynamic Allocation (Spark default); DSFS [6] (re-implemented); Carbon-agnostic deadline scheduler (EDF); CaWoSched [1] adapted to Spark stages"]
    ]
    create_table(doc, headers, rows, col_widths=[Cm(3.5), Cm(12.0)])

    # ══════════════════════════════════════════════════════════════
    # SECTION 9: Evaluation Metrics
    # ══════════════════════════════════════════════════════════════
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
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE
        run = p.add_run(desc)
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE

    # ══════════════════════════════════════════════════════════════
    # SECTION 10: Syllabus Units Mapping
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("10. Syllabus Units Mapping", level=1)

    units = [
        ("Unit 2: Big Data Processing Frameworks", "Spark architecture, DAGScheduler, TaskScheduler, dynamic allocation, stage dependencies, shuffle management — directly used in CDASS integration."),
        ("Unit 3: Performance Optimization & Scheduling", "Scheduling policies (FIFO, Fair, DRF), resource allocation, cost models, deadline-aware scheduling, energy-proportional computing — theoretical basis for CDASS design.")
    ]
    for title, desc in units:
        p = doc.add_paragraph()
        run = p.add_run(f"{title}: ")
        run.font.bold = True
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE
        run = p.add_run(desc)
        run.font.name = DEFAULT_FONT
        run.font.size = NORMAL_SIZE

    # ══════════════════════════════════════════════════════════════
    # SECTION 11: Tabular Comparison of Closely Related Work
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("11. Tabular Comparison of Closely Related Work", level=1)

    add_content_paragraph(doc,
        "Table 1 compares the ten references most closely related to the BD-01 problem statement, including the base paper [6]. The table is ordered chronologically within categories: carbon-aware workflow scheduling [1][4][7][8], Spark-native scheduling [2][3][5][9][10], and the base paper [6].")

    headers = ["Ref", "Author(s), Year", "Venue", "Core Focus", "Key Result", "Spark-Native?", "Gap vs. This Project"]
    rows = [
        ["[1]", "Schweisgut et al. (2026)", "arXiv:2605.27652 (Euro-Par'26)", "Workflow/DAG carbon-aware deadline scheduling; NP-hardness; CWM algorithm", "Median 42% carbon reduction over CaWoSched at deadline = 2× makespan; CaWoSched: 36%", "No", "Generic workflow model, not Spark-native; no energy measurement validation"],
        ["[2]", "Moawad et al. (2026)", "arXiv:2608.09359", "Spark energy estimation vs RAPL ground truth; model-based energy attribution", "Underestimation −29.58%→−24.41% (AWS); −24.00%→−16.22% (on-prem)", "Yes", "Estimation only; no scheduler; carbon not directly optimized"],
        ["[3]", "Chandrasekaran & Sudarshan (2026)", "arXiv:2605.08601", "Spark on EMR; deadline-aware elastic intermittent batching", "Significantly outperforms fixed-node and Spark streaming baselines", "Yes", "Optimizes cost, not carbon; streaming batch model, not general DAG stages"],
        ["[4]", "Bostandoost et al. (2025)", "arXiv:2512.07799 (SIGMETRICS'25)", "Job-shop model upper bounds for DAG carbon reduction", "Offline solver quantifies maximum carbon-reduction benefit", "No", "Theoretical upper bounds; offline solver; not a practical Spark scheduler"],
        ["[5]", "Rateike et al. (2026)", "arXiv:2607.11415", "Serverless Spark stage allocation; tree-ensemble cost models", "~50% cost savings at ~16% slowdown (TPC-DS); ~40.5% at ~29% slowdown (SQLStorm)", "Yes", "Cost/deadline optimization; carbon not in objective"],
        ["[6]", "Ishak et al. (2024) [Base]", "IEEE Access, Vol. 12", "DSFS: data segregation + time-based scheduling for energy efficiency", "Reduces resource consumption in Spark via hot/cold data segregation", "Yes", "Energy-only; no grid carbon intensity; no explicit deadline constraints"],
        ["[7]", "Lechowicz et al. (2025)", "arXiv:2502.09717 (MIT DSpace)", "PCAPS: precedence + carbon-aware scheduling; ML policy integration", "Simulation-based; cluster-level scheduling for data processing", "No", "Simulation-based; cluster-level, not Spark stage-level; no RAPL validation"],
        ["[8]", "Schweisgut et al. (2025)", "arXiv:2507.08725 (ICPP'25)", "Fixed-mapping carbon-aware workflow scheduling with deadlines", "Carbon minimization under fixed mapping and deadline constraints", "No", "Fixed mapping assumption; workflow-level; not Spark implementation"],
        ["[9]", "Yang et al. (2025)", "Concurrency and Computation", "DRL-based cost-aware Spark scheduling with latency objectives", "Cost/latency optimization via distributional deep reinforcement learning", "Yes", "Cost/latency focus; no carbon awareness; no deadline guarantees"],
        ["[10]", "Wang et al. (2025)", "Soft Computing, Vol. 29", "Deadline + privacy constraints in hybrid cloud Spark scheduling", "Deadline-aware scheduling with privacy preservation in hybrid clouds", "Yes", "Privacy-focused; no carbon awareness; hybrid cloud specific"]
    ]
    create_table(doc, headers, rows, col_widths=[Cm(0.8), Cm(2.8), Cm(2.5), Cm(3.2), Cm(3.5), Cm(1.2), Cm(3.5)])

    # ══════════════════════════════════════════════════════════════
    # SECTION 12: References
    # ══════════════════════════════════════════════════════════════
    doc.add_heading("12. References", level=1)

    references = [
        "[1]\tSchweisgut, D., Benoit, A., Robert, Y., & Meyerhenke, H. (2026). Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows. arXiv:2605.27652 [cs.DC]. Submitted 26 May 2026; to appear at Euro-Par'26. https://arxiv.org/abs/2605.27652",
        "[2]\tMoawad, Y., West, K., Bountris, V., Thamm, P., Elkhatib, Y., & Thamsen, L. (2026). How Accurately Can the Energy Use of Spark Applications Be Estimated Based on Resource Utilisation? arXiv:2608.09359 [cs.DC]. Submitted 10 Aug 2026. https://arxiv.org/abs/2608.09359",
        "[3]\tChandrasekaran, S., & Sudarshan, S. (2026). Elastic Scheduling of Intermittent Query Processing in a Cluster Environment. arXiv:2605.08601 [cs.DB]. Submitted 9 May 2026; revised 19 Jul 2026. https://arxiv.org/abs/2605.08601",
        "[4]\tBostandoost, R., Lechowicz, A., Hanafy, W. A., Shenoy, P., & Hajiesmaili, M. (2025). Quantifying the Carbon Reduction of DAG Workloads: A Job Shop Scheduling Perspective. arXiv:2512.07799 [cs.DC]. 8 Dec 2025; ACM SIGMETRICS 2025. https://arxiv.org/abs/2512.07799",
        "[5]\tRateike, M., Wambugu, I. W., Cintas, C., Kaufmann, M., Giurgiu, I., & Speakman, S. (2026). Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs. arXiv:2607.11415 [cs.DC]. Submitted 13 Jul 2026. https://arxiv.org/abs/2607.11415",
        "[6]\tIshak, M., et al. (2024). Enhancing Task Management in Apache Spark Through Energy-Efficient Data Segregation and Time-Based Scheduling (DSFS). IEEE Access, Vol. 12, pp. 105080–105095. https://doi.org/10.1109/ACCESS.2024.3435705",
        "[7]\tLechowicz, A., et al. (2025). Carbon- and Precedence-Aware Scheduling for Data Processing Clusters. arXiv:2502.09717 [cs.DC]. MIT DSpace. https://arxiv.org/abs/2502.09717",
        "[8]\tSchweisgut, D., Benoit, A., Robert, Y., & Meyerhenke, H. (2025). Carbon-Aware Workflow Scheduling with Fixed Mapping and Deadline Constraint. arXiv:2507.08725 [cs.DC]. ICPP 2025. https://arxiv.org/abs/2507.08725",
        "[9]\tYang, et al. (2025). A Cost-Aware and Latency-Benefit Evaluation-Based Task Scheduling Optimization Strategy in Apache Spark. Concurrency and Computation: Practice and Experience. https://doi.org/10.1002/cpe.8317",
        "[10]\tWang, et al. (2025). Spark Workflow Task Scheduling with Deadline and Privacy Constraints in Hybrid Cloud Networks. Soft Computing, Vol. 29, pp. 783–801. https://doi.org/10.1007/s00500-025-10486-2"
    ]

    for ref_text in references:
        p = doc.add_paragraph()
        p.paragraph_format.left_indent = Cm(1.27)
        p.paragraph_format.first_line_indent = Cm(-1.27)
        p.paragraph_format.space_after = REF_SPACE_AFTER
        p.paragraph_format.line_spacing = REF_LINE

        # Extract DOI/arXiv URL if present
        url_match = re.search(r'(https?://(?:doi\.org|arxiv\.org)/[^\s]+)', ref_text)
        if url_match:
            url = url_match.group(1)
            before = ref_text[:url_match.start()]
            after = ref_text[url_match.end():]

            run = p.add_run(before)
            run.font.name = DEFAULT_FONT
            run.font.size = NORMAL_SIZE

            add_hyperlink(p, url, url)

            if after:
                run2 = p.add_run(after)
                run2.font.name = DEFAULT_FONT
                run2.font.size = NORMAL_SIZE
        else:
            run = p.add_run(ref_text)
            run.font.name = DEFAULT_FONT
            run.font.size = NORMAL_SIZE

    # Footer
    doc.add_paragraph()
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("— End of Project Write-up (3 Pages) —")
    run.font.size = Pt(10)
    run.font.italic = True
    run.font.color.rgb = RGBColor(0x88, 0x88, 0x88)
    run.font.name = DEFAULT_FONT

    return doc


if __name__ == "__main__":
    print("Creating BD-01 with BD-36 exact formatting...")
    doc = create_document()
    from pathlib import Path
    output_path = str(Path(__file__).resolve().parent.parent / "docs" / "BD-01 Carbon- and Deadline-Aware Task Scheduling for Apache Spark_Formatted.docx")
    doc.save(output_path)
    print(f"✅ Saved to {output_path}")

    # Validation
    from docx import Document as DocLoad
    d = DocLoad(output_path)
    print(f"Paragraphs: {len(d.paragraphs)}")
    print(f"Tables: {len(d.tables)}")

    headings = [p.text for p in d.paragraphs if p.style.name.startswith('Heading')]
    print(f"\nHeadings ({len(headings)}):")
    for h in headings:
        print(f"  {h}")

    # Check hyperlinks
    import zipfile
    z = zipfile.ZipFile(output_path)
    xml = z.read('word/document.xml').decode('utf-8')
    import re
    links = re.findall(r'w:hyperlink', xml)
    rels = z.read('word/_rels/document.xml.rels').decode('utf-8')
    urls = re.findall(r'Target="(https?://[^"]+)"', rels)
    print(f"\nHyperlinks: {len(links)} elements, {len(urls)} external URLs")
    for u in urls[:3]:
        print(f"  {u}")
    print(f"DOCX valid: {z.testzip() is None}")
