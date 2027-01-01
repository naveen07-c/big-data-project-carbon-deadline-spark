# BD-01 review experiment

## Live Spark

The repeated qualification experiment uses TPC-DS generator v2.13.0 at SF1, with the Apache Spark q3 and q42 workload definitions. Four external queries arrive over the first 0.12 trace hours of each trial. Two are flexible and two are urgent, with one query of each type in each priority class. The six launch offsets were drawn without replacement by `sorted(random.Random(431).sample(range(24), 6))`. There are five repeats per offset, with randomized block and arm order. Every arm receives the same arrivals, query mix, and deadlines. The workload is the same across repeats. Each trial creates a fresh Spark context, prepares the views, and runs a short JVM warm-up outside the accounting window. The host is a shared desktop in local mode. OS activity is captured in the package measurement and initial and per-trial load averages are recorded. A separate 12-query experiment spreads arrivals across 23 trace hours.

Planned runtimes are 1.5 s for q3 and 1.0 s for q42 in the qualification run. These are fixed design inputs established after a separate pilot. The urgent due time is arrival plus the planned runtime. A flexible job has the configured additional slack. A replay deadline is a target in the experiment's clock. The trace clock runs at 600× wall time in the qualification run. Times in the live CSVs use wall seconds except fields explicitly marked as trace epochs or trace offsets.

| Arm | Admission and Spark policy |
| --- | --- |
| FIFO | Immediate submission, FIFO Spark scheduling |
| FAIR | Immediate submission, weighted urgent and flexible pools |
| BD-01 | FAIR pools, flexible jobs can move to the lowest start intensity within deadline headroom, with one deferred reservation per trace hour |
| DSFS-style energy-only | FIFO Spark scheduling, with descending predicted energy among dispatchable jobs when an admission slot is available. Predicted energy is proportional to the configured duration. |
| Carbon-only | FIFO Spark scheduling, flexible jobs choose the lowest start intensity inside the same slack budget |
| Let's Wait Awhile | FIFO Spark scheduling, flexible jobs choose the contiguous execution window with the minimum forecast mean intensity. This adapts the paper's non-interrupting policy to this harness and its hourly candidate grid. |

The immediate release time is always eligible for BD-01. A reserved future slot can prevent a shift. Actual completion may exceed a deadline if the job runs longer than forecast or waits for a dispatch slot. The two-slot admission limit applies to all arms. Urgent jobs bypass the carbon gate and can still queue at admission or inside Spark. The energy-only arm is a comparable job-level adaptation of the repository's energy-descending baseline. It uses neither carbon nor the DSFS platform's data-segregation machinery.

The sampler records package energy through the full interval from first arrival to final query completion. Package energy includes unrelated activity. Accounting splits intervals at RAPL samples, job boundaries, and carbon-trace points, then multiplies each energy delta by the mean intensity in the mapped interval. No-query periods are reported separately. Intervals between a query's first task and its result return are classed as active, including gaps between its stages. Concurrent active queries receive equal shares of measured package energy within each interval. Per-query joules and emissions are therefore attributed estimates. Emissions for a trial represent the observed package energy mapped onto historical grid carbon estimates. They are not a measurement of local electricity emissions.

`queue_s` measures eligible release to first Spark task. `gate_s` measures arrival to planned release. `turnaround_s` measures arrival to query completion. The primary carbon outcome is total package CO₂ through completion, including idle periods. Paired savings for every arm use FIFO at the same hour and repeat, calculated as (100(1-C_{arm}/C_{FIFO})). Report the sample standard deviation across trials and keep hour-level means separate from pooled means. Multiple runs on one host do not represent independent systems.

## Reproduction

Use Python 3.12, OpenJDK 17 and `pyspark==3.5.10`. Generate `date_dim.dat`, `item.dat`, and `store_sales.dat` with the [TPC-DS generator at commit 1b7fb75](https://github.com/databricks/tpcds-kit/tree/1b7fb7529edae091684201fab142d956d6afd881). Use the larger scale and the same fixed dataset in every arm when evaluating multi-minute queries.

```bash
# In tpcds-kit/tools, after compiling dsdgen and its index:
mkdir -p /absolute/path/to/tpcds-sf1
for table in date_dim item store_sales; do
    ./dsdgen -SCALE 1 -TABLE "$table" -DIR /absolute/path/to/tpcds-sf1
done

# In the BD-01 repository:
python -m experiments.tpcds_workload /absolute/path/to/tpcds-sf1 /absolute/path/to/parquet
# On Linux, with authorized RAPL read access, start the sampler before Spark.
sudo python scripts/rapl_logger.py /tmp/bd01-rapl.log /tmp/bd01-stop 1800
```

Run the sampler and the Spark experiment in separate shells. Use a fresh stop-file path and a sufficiently long sampler duration. The first and last samples must bracket each trial. Read the counter range from the host's package `max_energy_range_uj` file.

```bash
python -m experiments.live_sweep --data /absolute/path/to/parquet \
  --out experiments/results/review-repeated --trace results/review/traces/india-live.csv \
  --hours 0 1 5 9 13 22 --repeats 5 --jobs 4 --span-hours .12 \
  --slack-hours 1 --estimate-s 1.5 1 --rapl-log /tmp/bd01-rapl.log \
  --rapl-max-uj "$(cat /sys/class/powercap/intel-rapl:0/max_energy_range_uj)"

python -m experiments.archive_trials experiments/results/review-repeated /absolute/path/to/archive
```

For the 23-hour mixed-arrival run, use the same inputs and replace the design options with
`--hours 13 --repeats 1 --jobs 12 --span-hours 23 --warp 3600 --slack-hours 4`.
For the q3 boundary experiment, run
`python -m experiments.workflow_gate --data /absolute/path/to/parquet --trace results/review/traces/india-live.csv --out experiments/results/review-workflow --hour 13`.

Omit `--hours` to run all 24 offsets. Use `--resume` with identical experiment options to keep completed trials and isolate interrupted directories. With no package sampler configured, the harness reports timings and leaves energy and emissions blank. TPC-DS data and full raw Spark event logs remain in the local generated directories. The archive includes each trial record, the minimum Spark event fields needed to verify groups, pools and first-task timestamps, and raw package-counter readings.

On three or four physical Spark workers, use `--master spark://HOST:PORT` and place the Parquet inputs on a shared path that appears at the same absolute path on all workers. Synchronize the driver and host clocks, collect one sample stream per package throughout the experiment, and expose each stream to the driver. Pass `--rapl-node WORKER-PKG,LOG,MAX_UJ` for each measured package. Include the driver's counter if it belongs inside the measurement boundary. Package totals are exported separately. All workers must belong to the same carbon region for the current conversion. An executor on the same physical package must share that package's single sample stream. The workflow prototype gates a second Spark action after a Parquet materialization. The separate [Spark driver overlay experiment](NATIVE_SPARK.md) validates native result-stage deferral without changing the stock Spark protocol above.

## Multi-trace replay

The replay uses the original modelled India provider's archived all-India values and the NESO national Great Britain series. The Indian decision forecast is the same hour on the previous day. This is a practical forecast rule with observed errors against the next day. The NESO API supplies archived forecast and actual series without a forecast issue timestamp for this endpoint, so the evaluation does not assign a lead-time guarantee. Both alternatives are compared with perfect-foresight planning. Replay windows with missing samples anywhere in the required interval are excluded. Across all paired timestamps in the archived input, mean absolute error was 13.66 g CO₂/kWh for India’s previous-day forecast (552 hourly matches) and 14.58 g CO₂/kWh for the NESO archive (943 half-hourly matches). These figures characterize different forecasts and are not a common-lead-time comparison.

The replay places twelve jobs across a 23-hour arrival span, with fixed 2- or 3-minute durations and at most two running concurrently. The model treats active package power as 28 W and compares the cases of 8 W and 0 W idle power. Each arm's carbon cost is integrated from the first arrival to its last completion. The 0 W case represents zero incremental waiting energy under the chosen accounting boundary. The runs vary slack over 0, 2, 4 and 8 hours and the flexible share over 25%, 50% and 75%. Replay uses deterministic time and simplified power rather than actual Spark execution or measured scheduling interference. Replay runs for launch windows overlap and are descriptive. A replay-only idle-aware extension compares projected run carbon plus a conservative full waiting cost with immediate execution. It retains immediate execution when projected savings do not cover that wait.

```bash
python -m experiments.replay_sweep --india results/review/traces/india.csv \
  --gb-actual results/review/traces/gb-actual.csv \
  --gb-forecast results/review/traces/gb-forecast.csv --out results/review
```

## Data and policy sources

- India Energy Atlas, all-India modelled hourly estimates based on metered generation and CEA v22 direct factors. Raw captures cover 8–31 December 2026 and use date-bounded requests to the endpoint. India Energy Atlas attributes these estimates under CC BY 4.0. [Carbon data catalogue](https://www.energymap.in/carbon/data)
- National Energy System Operator, Great Britain national half-hourly actual and forecast carbon intensity from December 2026. The raw responses contain reporting gaps, retained for coverage checks. [NESO Carbon Intensity API](https://api.carbonintensity.org.uk/)
- Apache Spark q3 and q42, translated into equivalent DataFrame queries over a projection of the dsdgen data. [q3](https://github.com/apache/spark/blob/v3.5.0/sql/core/src/test/resources/tpcds/q3.sql) · [q42](https://github.com/apache/spark/blob/v3.5.0/sql/core/src/test/resources/tpcds/q42.sql)
- Wiesner et al., *Let's Wait Awhile: How Temporal Workload Shifting Can Reduce Carbon Emissions in the Cloud*, Middleware 2021, §5.2.1. [Paper](https://arxiv.org/abs/2110.13234)
