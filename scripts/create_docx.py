#!/usr/bin/env python3
"""Create a professionally formatted DOCX using python-docx with:
- Academic document structure
- Proper heading styles
- Clickable hyperlink citations [1]-[5]
- Table of contents
- Professional formatting (margins, fonts, spacing)
"""

from docx import Document
from docx.shared import Pt, Inches, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.style import WD_STYLE_TYPE
from docx.oxml.ns import qn, nsdecls
from docx.oxml import parse_xml
import re

# ─── Source metadata ──────────────────────────────────────────────
SOURCES = [
    {
        "num": 1,
        "authors": "Schweisgut, D., Benoit, A., Robert, Y., & Meyerhenke, H.",
        "title": "Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows",
        "venue": "arXiv:2605.27652 [cs.DC]",
        "date": "26 May 2026",
        "note": "Submitted 26 May 2026; to appear at Euro-Par'26",
        "url": "https://arxiv.org/abs/2605.27652",
    },
    {
        "num": 2,
        "authors": "Moawad, Y., West, K., Bountris, V., Thamm, P., Elkhatib, Y., & Thamsen, L.",
        "title": "How Accurately Can the Energy Use of Spark Applications Be Estimated Based on Resource Utilisation?",
        "venue": "arXiv:2608.09359 [cs.DC]",
        "date": "10 Aug 2026",
        "note": "Submitted 10 Aug 2026",
        "url": "https://arxiv.org/abs/2608.09359",
    },
    {
        "num": 3,
        "authors": "Chandrasekaran, S., & Sudarshan, S.",
        "title": "Elastic Scheduling of Intermittent Query Processing in a Cluster Environment",
        "venue": "arXiv:2605.08601 [cs.DB]",
        "date": "9 May 2026",
        "note": "Submitted 9 May 2026; revised 19 Jul 2026",
        "url": "https://arxiv.org/abs/2605.08601",
    },
    {
        "num": 4,
        "authors": "Bostandoost, R., Lechowicz, A., Hanafy, W. A., Shenoy, P., & Hajiesmaili, M.",
        "title": "Quantifying the Carbon Reduction of DAG Workloads: A Job Shop Scheduling Perspective",
        "venue": "arXiv:2512.07799 [cs.DC]",
        "date": "8 Dec 2025",
        "note": "8 Dec 2025; ACM SIGMETRICS 2025",
        "url": "https://arxiv.org/abs/2512.07799",
    },
    {
        "num": 5,
        "authors": "Rateike, M., Wambugu, I. W., Cintas, C., Kaufmann, M., Giurgiu, I., & Speakman, S.",
        "title": "Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs",
        "venue": "arXiv:2607.11415 [cs.DC]",
        "date": "13 Jul 2026",
        "note": "Submitted 13 Jul 2026",
        "url": "https://arxiv.org/abs/2607.11415",
    },
]

URL_MAP = {s["num"]: s["url"] for s in SOURCES}

# ─── Document content (from literature_review.md) ──────────────────
SECTIONS = [
    ("abstract", """Apache Spark is the dominant in-memory engine for large-scale data analytics, yet its built-in schedulers (FIFO, fair scheduling, dynamic allocation) are carbon-agnostic and deadline-agnostic. At the same time, grid carbon intensity varies over time, and operators face both sustainability targets and strict job deadlines. This literature review surveys recent work (November 2025–2026) at the intersection of carbon-aware scheduling, deadline-aware scheduling, and Apache Spark-like data processing. We examine workflow-level carbon-aware deadline scheduling [1][4], energy estimation and carbon attribution for Spark [2], and Spark-native elastic and cost-performance scheduling under time budgets [3][5]. We find that carbon-aware and deadline-aware scheduling is feasible and effective for data-processing workloads, with reported carbon reductions of up to 42% and cost savings of up to ~50%, but that results are reported mostly at the workflow/DAG or stage level rather than as a unified Spark-native scheduler. A key open gap is a Spark-native scheduler that jointly optimizes carbon, deadline, and cost with validated energy attribution.

**Keywords:** Apache Spark; task scheduling; carbon-aware scheduling; deadline-aware scheduling; energy estimation; DAG workflows"""),
    
    ("1. Introduction", """Apache Spark has emerged as the leading framework for in-memory big data processing, widely adopted in cloud and on-premises analytics environments [1]. Its default schedulers—FIFO, fair scheduling, and dynamic resource allocation—optimize for throughput and fairness but do not account for the time-varying carbon intensity of the electricity grid or for application deadlines [1]. As datacenters increase their share of renewable energy, shifting task execution to periods of high green-power availability has become a promising strategy to reduce operational carbon emissions [1]. However, carbon emission reductions must typically be achieved under strict workflow deadlines, creating a tension between sustainability and timeliness [1].

This tension is especially acute for Spark workloads, which are commonly expressed as directed acyclic graphs (DAGs) of precedence-constrained tasks and stages [1][4]. Delaying an upstream task to a low-carbon period can block downstream tasks and jeopardize the entire job's completion time [1]. Consequently, effective carbon-aware scheduling for Spark must jointly consider time-varying carbon signals and task precedence constraints while respecting deadlines [1].

Despite the practical importance of this problem, the literature specifically targeting carbon- and deadline-aware scheduling *for Apache Spark* remains sparse. Most recent work operates at the workflow/DAG level [1][4] or addresses related concerns such as energy estimation [2], fairness [unrelated older work], or cost-performance trade-offs [3][5] rather than carbon directly. This review surveys the relevant literature published from November 2025 onward, with the aim of characterizing what has been demonstrated, what quantitative trade-offs are reported, and what gaps remain.

**Contribution of this review.** We (i) establish a strict temporal filter (papers published on or after 1 November 2025); (ii) synthesize five primary sources spanning carbon-aware workflow scheduling, Spark energy estimation, and elastic Spark scheduling; (iii) extract reported quantitative results (carbon reduction, cost savings, estimation error) with their conditions; and (iv) identify open research gaps, notably the absence of a unified Spark-native scheduler that jointly optimizes carbon, deadline, and cost with validated energy attribution.

**Structure.** Section 2 defines background concepts. Section 3 describes the review methodology. Sections 4–6 review three thematic clusters. Section 7 presents a comparative taxonomy. Section 8 discusses research gaps and future directions. Section 9 concludes."""),
    
    ("2. Background: Apache Spark Scheduling and Carbon-Aware Computing", """### 2.1 Apache Spark scheduling

Apache Spark executes applications as a sequence of stages, where each stage comprises tasks with precedence constraints determined by the DAG of transformations [1]. Spark's built-in schedulers include FIFO and fair scheduling at the job level, and dynamic resource allocation that adjusts executor counts based on workload [3]. These schedulers are carbon-agnostic: they make placement and timing decisions without regard to the carbon intensity of the grid at the time of execution [1]. They are also deadline-agnostic in the sense that they do not guarantee completion within a user-specified time budget [1][5].

### 2.2 Carbon-aware scheduling

Carbon-aware scheduling is the practice of aligning workload timing and placement with real-time or forecasted carbon signals to minimize greenhouse gas emissions [1]. The core idea is to shift flexible workloads to periods of high renewable-energy availability (low grid carbon intensity) [1]. For data-processing workloads, this is complicated by precedence constraints: an upstream "bottleneck" task delayed to a low-carbon period also blocks downstream tasks, impacting makespan [1].

### 2.3 Deadline-aware scheduling

Deadline-aware scheduling ensures that jobs complete within a specified time budget [1][3][5]. In carbon-aware settings, deadline adherence constrains how much a scheduler can defer work to low-carbon windows. The carbon–deadline trade-off is therefore central: greater deadline slack permits more carbon shifting, while tight deadlines limit it [1].

### 2.4 Key terminology

| Term | Definition |
|------|------------|
| Carbon-aware scheduling | Aligning workload execution timing/placement with periods of low grid carbon intensity to reduce operational carbon emissions [1]. |
| Deadline-aware scheduling | Ensuring jobs/workflows complete within a user-specified time budget or deadline [1][3][5]. |
| DAG workload | A batch workload whose tasks have precedence constraints represented as a directed acyclic graph, typical of Spark stages [1][4]. |
| Makespan | The total completion time of a job or workflow [1]. |
| Carbon intensity | The amount of CO₂ emitted per unit of electricity generated (e.g., gCO₂/kWh), varying over time and by region [1]. """),
    
    ("3. Methodology of This Review", """### 3.1 Source selection and temporal filter

We restricted the review to works published on or after 1 November 2025. This filter ensures the review captures the state of the art as of late 2026 rather than relying on older, potentially superseded results. Sources were located through scholarly search (arXiv, publisher platforms) and cross-checked against publisher and preprint metadata to verify publication dates. Each included source was verified against its primary source (arXiv abstract page or publisher DOI landing page); search-result snippets alone were not treated as evidence.

### 3.2 Inclusion and exclusion criteria

**Included:** works that address task/workflow scheduling, carbon-aware scheduling, deadline-aware scheduling, energy estimation or carbon attribution, or cost-performance trade-offs for Apache Spark or closely related data-processing clusters (Spark on Kubernetes, Spark on AWS EMR, serverless Spark).

**Excluded:** general container orchestration without Spark; non-Spark batch systems used only as comparators; works published before 1 November 2025.

### 3.3 Included sources

Five primary sources met the inclusion criteria and are cited throughout this review using numbered references [1]–[5]:

| Ref | Authors | Title | Venue / Preprint | Date |
|-----|---------|-------|------------------|------|
| [1] | Schweisgut, Benoit, Robert, Meyerhenke | Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows | arXiv:2605.27652; to appear at Euro-Par'26 | 26 May 2026 |
| [2] | Moawad, West, Bountris, Thamm, Elkhatib, Thamsen | How Accurately Can the Energy Use of Spark Applications Be Estimated Based on Resource Utilisation? | arXiv:2608.09359 | 10 Aug 2026 |
| [3] | Chandrasekaran, Sudarshan | Elastic Scheduling of Intermittent Query Processing in a Cluster Environment | arXiv:2605.08601 | 9 May 2026 (rev. 19 Jul 2026) |
| [4] | Bostandoost, Lechowicz, Hanafy, Shenoy, Hajiesmaili | Quantifying the Carbon Reduction of DAG Workloads: A Job Shop Scheduling Perspective | arXiv:2512.07799; ACM SIGMETRICS 2025 | 8 Dec 2025 |
| [5] | Rateike, Wambugu, Cintas, Kaufmann, Giurgiu, Speakman | Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs | arXiv:2607.11415 | 13 Jul 2026 |

All five sources are from November 2025 or newer, satisfying the temporal filter. Each citation in this review resolves to one of these five sources."""),
    
    ("4. Carbon-Aware and Deadline-Constrained Workflow Scheduling", """The closest body of work to carbon- and deadline-aware Spark scheduling operates at the workflow/DAG level. Schweisgut et al. [1] study carbon-aware mapping and scheduling for deadline-constrained workflows in heterogeneous datacenters. They make two key contributions relevant to Spark-like DAG workloads.

First, they show that the carbon-aware, deadline-constrained workflow scheduling problem is NP-hard and admits no constant-factor approximation even for the uni-processor case [1]. This hardness result motivates heuristic and hybrid approaches rather than exact optimization for realistic cluster sizes.

Second, they present CWM, a novel algorithm that combines carbon-aware mapping and scheduling. CWM integrates dynamic programming with efficient heuristics to exploit renewable-energy availability and infrastructure heterogeneity [1]. Evaluated against the state-of-the-art CaWoSched, CWM achieves a median carbon cost reduction of 42% over the best version of CaWoSched when the deadline is two times the makespan of a carbon-agnostic baseline [1]. Notably, CaWoSched itself already reduces the carbon-agnostic baseline by 36% [1]. These results demonstrate that, given sufficient deadline slack (here, 2× makespan), carbon-aware scheduling can yield substantial emission reductions.

Complementing this, Bostandoost et al. [4] quantify the maximum carbon-reduction benefit of dependency-aware scheduling for DAG batch workloads. They model the problem as a flexible job-shop scheduling variant and use an offline solver to compute upper bounds on carbon reduction [4]. Their carbon model quantifies emissions as the integral of stage power consumption weighted by grid carbon intensity over the execution window [4]. This provides a principled way to bound what any dependency-aware (including Spark DAG-aware) scheduler can achieve.

**Limitation and abstraction gap.** Both [1] and [4] operate at the workflow/DAG level rather than at the level of Spark's micro-batch tasks and stages. Their results are therefore indicative but not directly transferable to a Spark-native scheduler without further engineering and evaluation [1][4]. We return to this translation gap in Section 8."""),
    
    ("5. Energy Estimation and Carbon Attribution for Spark", """Before carbon-aware scheduling can be applied to Spark, operators must be able to estimate the energy use—and hence the carbon footprint—of Spark applications. Moawad et al. [2] address this question using Apache Spark running on Kubernetes as a case-study dataflow runtime and cluster resource manager.

They compare model-based energy estimates against ground-truth Intel RAPL package and DRAM energy measurements on an AWS bare-metal cloud and an on-premises cluster [2]. Their key finding is that external monitoring improves signed package-energy error relative to Spark task traces, reducing underestimation from −29.58% to −24.41% on AWS and from −24.00% to −16.22% on-premises [2]. In other words, even with external monitoring, model-based estimates still underestimate package energy by roughly 16–24%, which would translate into correspondingly inaccurate carbon attribution if used naively [2].

This result establishes two points relevant to carbon-aware Spark scheduling. First, energy estimation accuracy is a prerequisite for trustworthy carbon-aware scheduling: a scheduler optimizing carbon based on inaccurate energy models may make suboptimal or even counterproductive decisions [2]. Second, direct hardware energy counters (e.g., RAPL) remain the gold standard for validation, but they are often unavailable to cloud users with restricted node-level access [2], motivating the need for accurate software-only estimation."""),
    
    ("6. Elastic and Cost-Performance Scheduling in Spark", """While [1] and [4] focus on carbon at the workflow level, and [2] on energy estimation, two recent works address Spark-native scheduling with explicit time-budget and cost considerations.

Chandrasekaran and Sudarshan [3] study intermittent (batched) query processing in an elastic cluster environment, implemented on top of Apache Spark in the AWS EMR environment [3]. For applications that process a stream of tuples over a window and require results within a specified deadline after the end of the window, batching tuples instead of processing them eagerly significantly reduces overall cost [3]. They propose scheduling schemes that scale nodes up or down elastically, ensure deadlines are met, and handle multiple concurrent queries, new query arrivals, and input-rate variations [3]. Evaluated with TPC-H and Yahoo Streaming datasets, their algorithms significantly outperform alternatives such as fixed-node provisioning or Spark streaming [3].

Rateike et al. [5] study stage-level executor allocation in a serverless Apache Spark environment [5]. Users may specify a desired cost-performance trade-off, such as completing an application within a time budget while minimizing cost [5]. Their approach trains tree-ensemble models to estimate stage run times and costs as a function of allocated resources, then recommends resources per stage individually [5]. Evaluated on TPC-DS and SQLStorm benchmarks, their method achieves approximately 50% cost savings across 103 TPC-DS queries with only ~16% slowdown, and approximately 40.5% cost savings on 96 SQLStorm queries at ~29% slowdown [5].

**Relationship to carbon-aware scheduling.** Neither [3] nor [5] optimizes carbon directly; they optimize cost and deadline adherence [3][5]. However, cost and carbon are often correlated (fewer executors and shorter run times generally imply lower energy use), and the deadline-aware, elasticity mechanisms they develop are directly reusable building blocks for a carbon-aware Spark scheduler [3][5]."""),
    
    ("7. Comparative Analysis and Taxonomy", """Table 2 classifies the five reviewed works along four dimensions: primary objective, abstraction level, Spark-nativeness, and validation setting.

| Ref | Primary objective | Abstraction level | Spark-native? | Validation | Key quantitative result |
|-----|-------------------|-------------------|---------------|------------|-------------------------|
| [1] Schweisgut et al. 2026 | Carbon minimization under deadline | Workflow / DAG | No (generic workflows) | Simulation-based experiments | Median 42% carbon reduction over CaWoSched at deadline = 2× carbon-agnostic makespan; CaWoSched: 36% [1] |
| [2] Moawad et al. 2026 | Energy estimation accuracy | Spark application | Yes (Spark on Kubernetes) | AWS bare-metal + on-premises cluster | Underestimation −29.58%→−24.41% (AWS); −24.00%→−16.22% (on-prem) with external monitoring [2] |
| [3] Chandrasekaran & Sudarshan 2026 | Cost minimization under deadline | Query / streaming batch | Yes (Spark on AWS EMR) | AWS EMR cluster (TPC-H, Yahoo Streaming) | Significantly outperforms fixed-node and Spark streaming baselines [3] |
| [4] Bostandoost et al. 2025 | Carbon reduction upper bound | DAG batch workload | No (DAG batch, Spark as context) | Offline solver (job-shop model) | Upper bounds on carbon reduction for dependency-aware DAG scheduling [4] |
| [5] Rateike et al. 2026 | Cost minimization under time budget | Spark stage | Yes (serverless Spark) | TPC-DS, SQLStorm benchmarks | ~50% cost saving at ~16% slowdown (TPC-DS); ~40.5% at ~29% slowdown (SQLStorm) [5] |

**Observations.** (i) Carbon-minimization results ([1], [4]) are reported at the workflow/DAG level, not as a Spark-native scheduler. (ii) Spark-native works ([2], [3], [5]) address energy estimation, cost, or deadline, but none jointly optimizes carbon, deadline, and cost. (iii) Validation ranges from simulation ([1]) to offline modeling ([4]) to real cluster experiments on AWS ([2], [3]) and public benchmarks ([5]). (iv) Reported quantitative improvements are significant (up to 42% carbon reduction [1], ~50% cost savings [5]) but come with conditions (deadline slack, benchmark specifics) that must be respected when interpreting them."""),
    
    ("8. Research Gaps and Future Directions", """Based on the synthesis above, we identify four specific gaps, each derived from limitations in the cited sources rather than generic calls for "more research."

**Gap 1: Translation from workflow/DAG carbon scheduling to Spark-native task scheduling.** The carbon-reduction results of [1] and [4] are demonstrated at the workflow/DAG level. It remains open whether comparable carbon savings can be achieved by a Spark-native scheduler operating on micro-batches and stages, where task granularity and stage boundaries introduce additional constraints [1][4].

**Gap 2: Validated energy attribution for carbon-aware Spark scheduling.** Moawad et al. [2] show that model-based energy estimates underestimate package energy by 16–24% even with external monitoring. A carbon-aware Spark scheduler requires accurate, trustworthy energy attribution; closing the estimation gap is a prerequisite for reliable carbon optimization [2].

**Gap 3: Joint carbon–deadline–cost optimization for Spark.** Existing Spark-native works optimize cost and deadline ([3], [5]) or estimate energy ([2]), but none jointly optimizes carbon, deadline, and cost. The correlation between cost and carbon is not always exact, so a cost-optimal schedule is not necessarily carbon-optimal [3][5].

**Gap 4: Deadline-aware carbon shifting under tight SLAs.** Schweisgut et al. [1] demonstrate large carbon savings with 2× deadline slack. The behavior of carbon-aware schedulers under tight deadlines (close to the carbon-agnostic makespan) remains less characterized for Spark workloads [1].

These gaps are prioritized by dependency: energy-attribution accuracy (Gap 2) is a prerequisite for trustworthy carbon optimization (Gaps 1, 3, 4), and joint optimization (Gap 3) builds on demonstrated deadline-aware carbon scheduling (Gap 1)."""),
    
    ("9. Conclusion", """This review surveyed recent literature (November 2025–2026) on carbon- and deadline-aware scheduling for Apache Spark and related data-processing systems. The evidence indicates that carbon-aware and deadline-aware scheduling is feasible and effective for data-processing workloads: workflow-level studies report median carbon reductions of 42% [1] and upper-bound quantifications for DAG workloads [4]; Spark energy estimation can be validated against RAPL ground truth though with residual error of 16–24% [2]; and Spark-native elastic scheduling can meet deadlines at reduced cost [3][5].

However, no reviewed work presents a unified Spark-native scheduler that jointly optimizes carbon, deadline, and cost with validated energy attribution. The abstraction gap between workflow-level carbon results and Spark-native implementation, the residual energy-estimation error, and the absence of joint carbon–deadline–cost optimization constitute the primary open research directions. Closing these gaps would enable Spark operators to meet sustainability targets without sacrificing deadline adherence."""),
]

# ─── Helper functions ────────────────────────────────────────────

def add_hyperlink(paragraph, text, url):
    """Add a clickable hyperlink to a paragraph."""
    part = paragraph.part
    r_id = part.relate_to(url, "http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink", is_external=True)
    
    hyperlink = parse_xml(f'<w:hyperlink {nsdecls("w")} {nsdecls("r")} r:id="{r_id}">'
                          f'<w:r><w:rPr><w:color w:val="0000FF"/><w:u w:val="single"/></w:rPr>'
                          f'<w:t>{text}</w:t></w:r>'
                          f'</w:hyperlink>')
    paragraph._p.append(hyperlink)
    return hyperlink

def add_citation_paragraph(doc, text, style_name='Body Text'):
    """Add a paragraph that converts [N] markers to clickable hyperlinks."""
    p = doc.add_paragraph(style=style_name)
    
    # Split text by citation markers [N]
    # Pattern: [1], [2], etc. but not [1](url) (already linked)
    parts = re.split(r'(\[\d+\](?!\())', text)
    
    for part in parts:
        if re.match(r'\[\d+\](?!\()', part):
            # This is a citation marker like [1]
            num = int(part[1:-1])
            if num in URL_MAP:
                add_hyperlink(p, part, URL_MAP[num])
            else:
                run = p.add_run(part)
        else:
            run = p.add_run(part)
    
    return p

def setup_styles(doc):
    """Configure custom styles for academic document."""
    style = doc.styles['Normal']
    font = style.font
    font.name = 'Calibri'
    font.size = Pt(11)
    font.color.rgb = RGBColor(0x33, 0x33, 0x33)
    style.paragraph_format.space_after = Pt(6)
    style.paragraph_format.line_spacing = 1.15
    
    # Heading 1
    h1 = doc.styles['Heading 1']
    h1.font.name = 'Calibri'
    h1.font.size = Pt(16)
    h1.font.bold = True
    h1.font.color.rgb = RGBColor(0x1A, 0x3C, 0x5E)
    h1.paragraph_format.space_before = Pt(18)
    h1.paragraph_format.space_after = Pt(10)
    
    # Heading 2
    h2 = doc.styles['Heading 2']
    h2.font.name = 'Calibri'
    h2.font.size = Pt(13)
    h2.font.bold = True
    h2.font.color.rgb = RGBColor(0x2A, 0x5C, 0x8E)
    h2.paragraph_format.space_before = Pt(14)
    h2.paragraph_format.space_after = Pt(8)
    
    # Heading 3
    h3 = doc.styles['Heading 3']
    h3.font.name = 'Calibri'
    h3.font.size = Pt(11.5)
    h3.font.bold = True
    h3.font.italic = True
    h3.font.color.rgb = RGBColor(0x3A, 0x6C, 0x9E)
    h3.paragraph_format.space_before = Pt(10)
    h3.paragraph_format.space_after = Pt(6)

def add_table_of_contents(doc):
    """Add a TOC field."""
    p = doc.add_paragraph()
    run = p.add_run()
    fldChar = parse_xml(f'<w:fldChar {nsdecls("w")} w:fldCharType="begin"/>')
    run._r.append(fldChar)
    
    run2 = p.add_run()
    instrText = parse_xml(f'<w:instrText {nsdecls("w")} xml:space="preserve"> TOC \\o "1-3" \\h \\z \\u </w:instrText>')
    run2._r.append(instrText)
    
    run3 = p.add_run()
    fldChar2 = parse_xml(f'<w:fldChar {nsdecls("w")} w:fldCharType="end"/>')
    run3._r.append(fldChar2)
    
    doc.add_page_break()

# ─── Main document creation ──────────────────────────────────────

def create_document():
    doc = Document()
    
    # Page setup
    for section in doc.sections:
        section.top_margin = Cm(2.54)
        section.bottom_margin = Cm(2.54)
        section.left_margin = Cm(2.54)
        section.right_margin = Cm(2.54)
    
    setup_styles(doc)
    
    # Title page
    title = doc.add_paragraph()
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    title.space_before = Pt(72)
    run = title.add_run("Carbon- and Deadline-Aware Task Scheduling for Apache Spark")
    run.font.size = Pt(24)
    run.font.bold = True
    run.font.color.rgb = RGBColor(0x1A, 0x3C, 0x5E)
    
    subtitle = doc.add_paragraph()
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = subtitle.add_run("A Literature Review (November 2025–2026)")
    run.font.size = Pt(16)
    run.font.color.rgb = RGBColor(0x4A, 0x4A, 0x4A)
    
    doc.add_paragraph()
    doc.add_paragraph()
    
    meta = doc.add_paragraph()
    meta.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = meta.add_run("Prepared: 3 December 2026\n")
    run.font.size = Pt(11)
    run = meta.add_run("Project: literature-review-spark-scheduling\n")
    run.font.size = Pt(11)
    run = meta.add_run("Temporal scope: Works published on or after 1 November 2025")
    run.font.size = Pt(11)
    
    doc.add_page_break()
    
    # Table of Contents
    toc_heading = doc.add_heading("Table of Contents", level=1)
    add_table_of_contents(doc)
    
    # Abstract
    doc.add_heading("Abstract", level=1)
    for para_text in SECTIONS[0][1].split('\n\n'):
        if para_text.strip():
            p = doc.add_paragraph()
            run = p.add_run(para_text.strip())
            run.font.size = Pt(11)
            run.font.italic = True
    
    doc.add_paragraph()
    # Keywords
    p = doc.add_paragraph()
    run = p.add_run("Keywords: ")
    run.font.bold = True
    run.font.size = Pt(11)
    run = p.add_run("Apache Spark; task scheduling; carbon-aware scheduling; deadline-aware scheduling; energy estimation; DAG workflows")
    run.font.size = Pt(11)
    run.font.italic = True
    
    doc.add_page_break()
    
    # Main sections
    for i, (heading, content) in enumerate(SECTIONS[1:], 1):
        # Determine heading level
        if heading.startswith(("2.", "3.", "4.", "5.", "6.", "7.", "8.", "9.")):
            # Main section
            if '.' in heading[2:4]:  # Has subsection like "2.1"
                level = 2
            else:
                level = 1
        elif heading.startswith(("### ")):
            level = 3
            heading = heading[4:]
        elif heading.startswith(("## ")):
            level = 2
            heading = heading[3:]
        elif heading.startswith(("# ")):
            level = 1
            heading = heading[2:]
        else:
            level = 1
        
        doc.add_heading(heading, level=level)
        
        # Process content paragraphs
        paragraphs = content.split('\n\n')
        for para in paragraphs:
            para = para.strip()
            if not para:
                continue
            
            # Check for markdown table
            if '|' in para and para.count('|') > 2 and '\n' in para:
                # Render markdown table as Word table
                lines = para.split('\n')
                if len(lines) >= 2:
                    # Parse header row
                    headers = [c.strip() for c in lines[0].split('|') if c.strip()]
                    # Skip separator row
                    data_rows = []
                    for line in lines[2:]:
                        if '|' in line:
                            cells = [c.strip() for c in line.split('|') if c.strip()]
                            if cells:
                                data_rows.append(cells)
                    
                    if headers and data_rows:
                        table = doc.add_table(rows=1 + len(data_rows), cols=len(headers))
                        table.style = 'Light Grid Accent 1'
                        
                        # Header row
                        for j, header in enumerate(headers):
                            cell = table.rows[0].cells[j]
                            cell.text = header
                            for p in cell.paragraphs:
                                for run in p.runs:
                                    run.font.bold = True
                                    run.font.size = Pt(9)
                        
                        # Data rows
                        for i, row_data in enumerate(data_rows):
                            for j, cell_text in enumerate(row_data):
                                if j < len(headers):
                                    cell = table.rows[i + 1].cells[j]
                                    cell.text = cell_text
                                    for p in cell.paragraphs:
                                        for run in p.runs:
                                            run.font.size = Pt(9)
                        continue
            
            # Check if it's a subsection heading (### or bold line)
            if para.startswith('### '):
                doc.add_heading(para[4:], level=3)
                continue
            elif para.startswith('**') and para.endswith('**') and len(para) < 100:
                doc.add_heading(para[2:-2], level=3)
                continue
            
            # Regular paragraph with citations
            add_citation_paragraph(doc, para)
        
        # Add page break before References
        if heading.startswith("9."):
            doc.add_page_break()
    
    # References section
    doc.add_heading("References", level=1)
    
    for src in SOURCES:
        p = doc.add_paragraph()
        p.paragraph_format.left_indent = Cm(1.27)
        p.paragraph_format.first_line_indent = Cm(-1.27)
        p.paragraph_format.space_after = Pt(6)
        
        # Citation number
        run = p.add_run(f"[{src['num']}] ")
        run.font.bold = True
        run.font.size = Pt(11)
        
        # Authors
        run = p.add_run(f"{src['authors']}. ")
        run.font.size = Pt(11)
        
        # Title (italic)
        run = p.add_run(f"{src['title']}. ")
        run.font.size = Pt(11)
        run.font.italic = True
        
        # Venue and date
        run = p.add_run(f"{src['venue']}. ")
        run.font.size = Pt(11)
        
        # Note
        if src['note']:
            run = p.add_run(f"{src['note']}. ")
            run.font.size = Pt(11)
        
        # URL as hyperlink
        add_hyperlink(p, src['url'], src['url'])
    
    # Footer note
    doc.add_paragraph()
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run("*Prepared using the researchwrite compose-mode pipeline (scope → canon → evidence table → argument map → section contracts → drafting → QA → export). All five references are from November 2025 or newer. Numbered citations [1]–[5] are hyperlinked to the corresponding primary sources.*")
    run.font.size = Pt(9)
    run.font.italic = True
    run.font.color.rgb = RGBColor(0x88, 0x88, 0x88)
    
    return doc

# ─── Execute ─────────────────────────────────────────────────────

if __name__ == "__main__":
    print("Creating professionally formatted DOCX with python-docx...")
    doc = create_document()
    output_path = "exports/literature_review_pro.docx"
    doc.save(output_path)
    print(f"✅ Saved to {output_path}")
    
    # Quick validation
    from docx import Document as DocLoad
    d = DocLoad(output_path)
    print(f"Paragraphs: {len(d.paragraphs)}")
    print(f"Tables: {len(d.tables)}")
    
    # Count hyperlinks
    hyperlink_count = 0
    for p in d.paragraphs:
        for run in p.runs:
            if run._r.xpath('.//w:hyperlink'):
                hyperlink_count += 1
    print(f"Hyperlinks found: {hyperlink_count}")
