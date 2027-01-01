"""Update the team-supplied BD-01 report with the archived review results."""
import argparse
import json
import subprocess
from copy import deepcopy
from pathlib import Path

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor
from lxml import etree

from experiments.review_report import LABELS, live_tables, mean_sd, read_csv

BRANCH = "github.com/naveen07-c/big-data-project-carbon-deadline-spark/tree/review/experimental-validation"


def replace(paragraph, content):
    if paragraph.runs:
        paragraph.runs[0].text = content
        for run in paragraph.runs[1:]:
            run.text = ""
    else:
        paragraph.add_run(content)


def insert_table(document, before, caption, headers, rows):
    title = before.insert_paragraph_before(caption, "Report caption")
    title.paragraph_format.keep_with_next = True
    table = document.add_table(rows=1, cols=len(headers))
    table.style = "Normal Table"
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.rows[0]._tr.get_or_add_trPr().append(OxmlElement("w:tblHeader"))
    for i, row in enumerate([headers, *rows]):
        table_row = table.rows[0] if i == 0 else table.add_row()
        table_row._tr.get_or_add_trPr().append(OxmlElement("w:cantSplit"))
        for cell, value in zip(table_row.cells, row):
            paragraph = cell.paragraphs[0]
            paragraph.paragraph_format.space_after = Pt(4)
            paragraph.paragraph_format.space_before = Pt(4)
            paragraph.paragraph_format.keep_with_next = i == 0
            run = paragraph.add_run(value)
            run.font.size = Pt(9)
            run.bold = i == 0
            if i == 0:
                shading = OxmlElement("w:shd")
                shading.set(qn("w:fill"), "24435B")
                cell._tc.get_or_add_tcPr().append(shading)
                run.font.color.rgb = RGBColor.from_string("FFFFFF")
    before._p.addprevious(table._tbl)


def refresh_toc(document, source_pdf):
    text = subprocess.check_output(["pdftotext", "-layout", str(source_pdf), "-"], text=True)
    pages = [set(line.strip() for line in page.splitlines()) for page in text.split("\f")]
    def find(node, query):
        return etree.XPath(query, namespaces={"w": document._element.nsmap["w"]})(node)

    controls = find(document._element, ".//w:sdt/w:sdtContent")
    toc = next(control for control in controls if find(control, ".//w:instrText"))
    entries = {find(p, ".//w:t")[0].text: p for p in find(toc, "./w:p") if find(p, ".//w:hyperlink")}
    headings = [p for p in document.paragraphs if p.style.name in ("Heading 1", "Heading 2")]
    next_id = max(int(mark.get(qn("w:id"))) for mark in document._element.xpath(".//w:bookmarkStart")) + 1
    template = entries["6.4 Comparison with baselines (RQ4)"]
    previous = None
    for heading in headings:
        title = heading.text.strip()
        page = next((number for number, lines in enumerate(pages, 1) if number > 2 and title in lines), None)
        if page is None:
            raise ValueError(f"Heading absent from the rendered PDF: {title}")
        entry = entries.get(title)
        if entry is None:
            entry = deepcopy(template)
            previous.addnext(entry)
            bookmark = f"ReviewHeading{next_id}"
            anchor = OxmlElement("w:bookmarkStart")
            anchor.set(qn("w:id"), str(next_id))
            anchor.set(qn("w:name"), bookmark)
            heading._p.append(anchor)
            end = OxmlElement("w:bookmarkEnd")
            end.set(qn("w:id"), str(next_id))
            heading._p.append(end)
            find(entry, ".//w:hyperlink")[0].set(qn("w:anchor"), bookmark)
            next_id += 1
        name, number = find(entry, ".//w:hyperlink//w:t")
        name.text = title
        number.text = str(page)
        previous = entry


def update(source, results, destination, source_pdf=None):
    document = Document(source)
    paragraphs = document.paragraphs
    expected = {13: "Abstract", 88: "6. Results and Discussion", 103: "7. Limitations",
                116: "8. Conclusion", 124: "9. GitHub Repository"}
    if any(paragraphs[i].text != title for i, title in expected.items()):
        raise ValueError("Expected the supplied BD01_Report_Final_BD44.docx structure")
    heading, primary, hourly, pooled = live_tables(results / "live_repeats")
    bd, fifo = pooled["bd01"], pooled["fifo"]
    trials = int(bd["n"])
    deadline_misses = round(float(bd["deadline_misses_mean"]) * trials)
    flexible_misses = round(float(bd["flexible_misses_mean"]) * trials)
    studies = read_csv(results / "replay_summary.csv")
    forecast_replays = [
        row for row in studies
        if row["arm"] == "bd01" and row["forecast"] != "perfect"
        and row["slack_h"] == "4" and row["flexible_share"] == "0.5"
    ]
    gate = json.loads((results / "workflow.json").read_text())
    native_file = results / "native_stage/summary.json"
    native_study = json.loads(native_file.read_text()) if native_file.exists() else None
    delta = float(bd["gco2_mean"]) / float(fifo["gco2_mean"]) - 1
    outcome = f"{100 * abs(delta):.1f}% {'higher' if delta >= 0 else 'lower'}"
    changes = {
        14: ("BD-01 defers flexible Spark jobs into lower-carbon windows within their deadlines and submits urgent "
             "work to a high-priority FAIR pool. The review experiment ran TPC-DS q3 and q42 with six launch hours, "
             "five repetitions per hour and six scheduling policies. RAPL package energy was measured through "
             f"completion, including the wait. BD-01 averaged {float(bd['gco2_mean']):.5f} g estimated CO₂ per trial "
             f"versus {float(fifo['gco2_mean']):.5f} g for FIFO, {outcome} by the ratio of means. "
             "Replays on historical India and Great Britain traces distinguish active-window carbon savings from "
             "the carbon cost of keeping a machine powered while work is deferred."),
        19: ("This project evaluates when flexible Spark work can shift to cleaner hours while preserving deadlines. "
             "The follow-up compares FIFO, FAIR, BD-01, DSFS-style energy-only, carbon-only, and the "
             "non-interrupting adaptation of Let’s Wait Awhile [22]."),
        59: "Table 3. Scheduling arms in the archived peak-start experiment",
        60: "4. Dataset",
        71: ("The original peak-start run used two synthetic Spark jobs. The follow-up executes q3 and q42 on "
             "Parquet tables projected from dsdgen TPC-DS SF1 data. These decision-support queries join store sales "
             "to item and date dimensions and aggregate actual query results."),
        80: ("The archival arm ran two synthetic jobs once. The repeated study randomized six arms within each "
             "of 30 paired blocks, with four TPC-DS queries in each trial."),
        81: ("The repeated study used a 600× trace clock. The 23-hour live arrival pilot used a 3,600× trace clock. "
             "Job runtimes and queueing are reported in wall-clock seconds."),
        82: ("The archival measurement covers active job windows. The new measurements cover first arrival to "
             "last completion and include all package energy drawn during waiting."),
        86: "Table 7. Original live and simulated experiments",
        90: "Table 8A. Archived peak-start results",
        93: ("In the single peak-start demonstration, active-window estimated CO₂ was 0.117 g under BD-01 and "
             "0.147 g under FIFO. Starting at 830.87 g CO₂/kWh favored a move to the later 658.63 g CO₂/kWh period. "
             "The result describes that launch hour and accounting boundary."),
        97: ("Archived active-window package energy fell from 635.3 J to 611.2 J. Flexible-job attributed energy "
             "rose from 438.1 J to 504.1 J. The lower grid intensity explains the flexible job's lower attributed CO₂."),
        105: "Historical grid intensity is provider-estimated. The replay evaluates linked hourly and half-hourly records with complete coverage.",
        106: "TPC-DS SF1 exercises analytical SQL plans with joins and aggregation. Its individual queries complete in seconds on this host.",
        108: "Five repetitions per sampled hour estimate job and energy variation on one desktop.",
        109: "The follow-up includes energy from the whole trial while using compressed carbon time. A physical day of idling requires validation.",
        110: "RAPL covers the CPU package, including background OS activity. Per-query emissions allocate measured active intervals among concurrent queries.",
        111: "Forecast validation is confined to historical replay. The archived GB API does not identify forecast issue times.",
        114: "The live gate controls job submissions. An additional q3 experiment controls a materialized workflow boundary between two Spark actions.",
        117: ("Carbon-intensity shifts lowered active-period emissions in some cases. Once the trial includes waiting, "
              f"mean estimated package CO₂ under BD-01 was {outcome} than FIFO in the repeated local run. "
              "The net benefit depends on launch hour, slack, and whether a host incurs energy cost while waiting."),
        120: "Repeat the workload on dedicated hardware at physical-time or explicitly power-modelled waiting intervals.",
        121: "Validate forecast lead time with forecasts recorded at actual decision time.",
        122: "Run multi-minute TPC-DS jobs on three or more physical worker nodes with one synchronized package-energy stream per package.",
        123: "Extend and validate native stage deferral across retries, cancellation, shuffle stages, and physical workers.",
        127: f"Review revision and artifacts at {BRANCH}",
        131: "python -m experiments.live_sweep --help",
        132: ("The repository's review protocol gives the dataset preparation, Spark configuration, RAPL access, "
              "full command line, run manifest, and reporting method."),
    }
    for i, value in changes.items():
        replace(paragraphs[i], value)

    before = paragraphs[103]
    before.insert_paragraph_before("6.5 Repeated TPC-DS results", "Heading 2")
    insert_table(document, before, "Table 8B. Measured package energy and estimated emissions, mean ± sample SD",
                 heading[:8], [row[:8] for row in primary])
    before.insert_paragraph_before(
        "Each paired comparison uses FIFO from the same launch hour and repetition. Savings above zero "
        "indicate lower estimated package emissions. The package window begins at first arrival and ends "
        f"at last query completion. BD-01 missed {deadline_misses} query deadlines, "
        f"including {flexible_misses} flexible-query deadlines. The repository reports per-query outcomes "
        "and paired savings for all arms.",
        "Report body")
    insert_table(document, before, "Table 8C. BD-01 results by sampled launch hour",
                 ["Launch (IST)", "n", "g CO₂", "Savings (%)", "Min (%)", "Max (%)"], hourly)
    image = before.insert_paragraph_before()
    image.add_run().add_picture(str(results / "start_time_savings.png"), width=Inches(6.3))
    before.insert_paragraph_before(
        "Figure 5. Paired observations at sampled live starts and modelled outcomes over 24 hourly starts.",
        "Report caption")
    before.insert_paragraph_before("6.6 Mixed arrivals and forecast sensitivity", "Heading 2")
    before.insert_paragraph_before(
        "A separate live pilot ran twelve TPC-DS queries across a compressed 23-hour arrival span.",
        "Report body")

    day = read_csv(results / "live_day/summary.csv")
    day_rows = [
        [LABELS[row["arm"]], mean_sd(row, "energy_j"), mean_sd(row, "idle_j"),
         mean_sd(row, "gco2", 5), mean_sd(row, "turnaround_s"),
         mean_sd(row, "deadline_misses", 0)]
        for row in day if row["hour"] == "all"
    ]
    insert_table(document, before, "Table 8D. Compressed 23-hour Spark pilot, one run per arm",
                 ["Arm", "Package J", "Idle J", "g CO₂", "Turnaround s", "Misses / 12"], day_rows)

    before.insert_paragraph_before("6.7 Replay sensitivity and workflow-boundary test", "Heading 2")
    before.insert_paragraph_before(
        "The replay varied deadline slack across 0, 2, 4 and 8 hours and the flexible share across "
        "25%, 50% and 75%. Table 8E shows the case with 4 hours of slack and 50% flexible queries. "
        "Positive values favor BD-01 over FIFO. The complete sweep is in the review evidence.",
        "Report body")
    replay_rows = [[
        {"GB": "Great Britain", "IN": "India"}[row["zone"]],
        {"neso_archive": "NESO archive", "day_lag": "Previous day"}[row["forecast"]],
        row["n"], f"{float(row['active_saving_mean']):.2f}", f"{float(row['saving_mean']):.2f}",
    ] for row in forecast_replays]
    insert_table(document, before, "Table 8E. BD-01 replay with imperfect forecasts",
                 ["Region", "Forecast", "Launch windows", "Active-only saving (%)", "Saving at 8 W idle (%)"],
                 replay_rows)
    outcome_text = "missed the deadline" if gate["deadline_miss"] else "met the deadline"
    before.insert_paragraph_before(
        f"The q3 workflow returned the same {gate['rows']} rows as the unmodified query and {outcome_text}. "
        f"It held the second Spark action for {gate['gate_s']:.2f} seconds at a Parquet materialization boundary. "
        "This workflow uses the regular Spark driver.",
        "Report body")

    if native_study:
        control, native = native_study["arms"]
        stage = native["native_stage"]
        before.insert_paragraph_before("6.8 Native stage deferral and three Spark workers", "Heading 2")
        before.insert_paragraph_before(
            f"An opt-in Spark 3.5.10 driver overlay held native result stage {stage['stage_id']} for "
            f"{stage['hold_s']:.2f} seconds after its parent completed. Its first task started after the planned "
            "release. An urgent q42 query completed during the hold, and the two arms returned identical query results. "
            "Spark logs show three worker endpoints and three executor JVMs on a single physical host.",
            "Report body")
        native_rows = [
            [title, f"{arm['workload_seconds']:.2f}", str(arm["queries"]),
             f"{arm['max_query_seconds']:.2f}", f"{arm['package_workload_energy']['energy_j']:.2f}"]
            for title, arm in (("Gate disabled", control), ("Native gate", native))
        ]
        insert_table(document, before, "Table 8F. Sustained TPC-DS runs on three co-located Spark workers",
                     ["Arm", "Workload s", "Queries", "Longest query s", "Host-package J"], native_rows)
        before.insert_paragraph_before(
            "The workload repeatedly ran TPC-DS SF1 q3 and q42 for at least two minutes in each arm. "
            "Individual queries completed in seconds. The probe preceded the sustained workload. "
            "One shared RAPL counter measured the host package, so the energy totals do not identify separate "
            "worker consumption. Both sustained runs completed the same number of queries. One trial per arm limits the energy comparison. "
            f"The separate timing probe used {control['package_probe_energy']['energy_j']:.2f} package J with the gate "
            f"disabled and {native['package_probe_energy']['energy_j']:.2f} package J with the gate enabled. "
            "These are single observations that include waiting.",
            "Report body")
        replace(paragraphs[113], "The repeated study ran in local mode. A second test used three Spark worker "
                "endpoints and three executor JVMs on the same physical machine.")
        replace(paragraphs[114], "The unmodified Spark path gates jobs or a materialized workflow boundary. "
                "The experimental driver overlay also holds an eligible native result stage before task submission.")

    repository = document.tables[-1]
    replace(repository.rows[-2].cells[-1].paragraphs[0], "288 automated tests")
    direct = repository.add_row().cells
    direct[0].text = "results/review/, experiments/"
    direct[1].text = "Follow-up results, trace replay, and experiment runner"

    answers = document.tables[-2]
    result_texts = [
        "The peak-start pilot saved 20.4% within active windows. Repeated package-inclusive results are in Table 8B.",
        "The archival urgent job finished sooner under BD-01. The follow-up reports queue and deadline outcomes by arm.",
        "Waiting power changed the direction of the measured package-inclusive comparison. Grid placement alone favored deferral when execution moved to cleaner times.",
        "The archived simulation was effectively tied with energy-only. The follow-up compares six policies with live TPC-DS queries.",
    ]
    for row, content in zip(answers.rows[1:], result_texts):
        replace(row.cells[-1].paragraphs[0], content)

    before = paragraphs[133]
    before.insert_paragraph_before("9.1 Contributions and provenance", "Heading 2")
    disclosures = [
        "Naveen Shankar commissioned this experimental follow-up and it was published through his repository account. Codex assisted with implementation, experiment execution and analysis, and drafting the report revisions.",
        "Mohan Surendra is a co-author of the supplied team submission. His individual implementation and writing contributions require his confirmation. The same account appears in the repository history examined, so commit metadata alone cannot establish the authors’ division of work.",
        "The historical formatting script credits the BD-36 literature survey as the visual reference for fonts, margins, title block, and tables. This revision uses the BD-01 report supplied under the BD44 filename as its layout source. The experimental evidence and analysis are specific to BD-01.",
        "The team should confirm individual contributions and any earlier AI use before submission. The repository includes the follow-up disclosure and viva preparation notes.",
    ]
    for text in disclosures:
        before.insert_paragraph_before(text, "Report body")

    document.add_paragraph(
        "[22] Wiesner, P., Behnke, I., Scheinert, D., Gontarska, K., & Thamsen, L. (2021). "
        "Let’s Wait Awhile: How Temporal Workload Shifting Can Reduce Carbon Emissions in the Cloud. "
        "https://arxiv.org/abs/2110.13234", "Report reference")
    document.add_paragraph(
        "[23] National Energy System Operator. Carbon Intensity API, Great Britain. "
        "https://api.carbonintensity.org.uk/", "Report reference")
    document.add_paragraph(
        "[24] Apache Spark. TPC-DS query definitions for Spark 3.5. "
        "https://github.com/apache/spark/tree/v3.5.0/sql/core/src/test/resources/tpcds",
        "Report reference")

    if source_pdf:
        refresh_toc(document, source_pdf)
    document.save(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("results", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--preview-pdf", type=Path)
    args = parser.parse_args()
    update(args.source, args.results, args.destination, args.preview_pdf)
