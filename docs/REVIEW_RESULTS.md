# BD-01 review results

## Repeated Spark trials

Six sampled launch times across the 24-hour trace window beginning at 10:30 IST on 24 December × five repeats × six arms produced **180 live trials** on TPC-DS SF1 (q3 and q42). Within a trial, the package measurement includes energy from first arrival through final completion. Values are mean ± sample SD, and positive paired savings favor the arm over FIFO. Query runtime is measured from submission to result return. Queue time is measured from eligibility to first Spark task.

| Arm | n | Package J | Idle J | g CO₂ | Query time s | Queue s | Misses / trial | Paired saving % |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| FIFO | 30 | 24.93 ± 5.45 | 4.06 ± 1.30 | 0.00483 ± 0.00134 | 0.30 ± 0.08 | 0.09 ± 0.05 | 0.00 ± 0.00 | 0.0 ± 0.0 |
| FAIR | 30 | 24.71 ± 4.67 | 3.84 ± 1.03 | 0.00480 ± 0.00123 | 0.30 ± 0.06 | 0.09 ± 0.04 | 0.00 ± 0.00 | -1.1 ± 18.3 |
| DSFS-style | 30 | 24.39 ± 5.79 | 3.83 ± 1.57 | 0.00470 ± 0.00124 | 0.29 ± 0.07 | 0.09 ± 0.05 | 0.00 ± 0.00 | 0.5 ± 19.3 |
| Carbon-only | 30 | 74.46 ± 39.57 | 56.14 ± 41.49 | 0.01381 ± 0.00751 | 0.28 ± 0.07 | 0.08 ± 0.03 | 0.00 ± 0.00 | -199.7 ± 159.9 |
| Let's Wait Awhile | 30 | 79.73 ± 44.79 | 59.94 ± 43.95 | 0.01482 ± 0.00858 | 0.29 ± 0.11 | 0.08 ± 0.06 | 0.03 ± 0.18 | -216.6 ± 170.6 |
| BD-01 | 30 | 72.66 ± 38.38 | 52.88 ± 38.70 | 0.01339 ± 0.00688 | 0.29 ± 0.17 | 0.10 ± 0.18 | 0.07 ± 0.37 | -186.9 ± 139.6 |

BD-01's mean paired savings were **-186.9%** against FIFO, with a median of -226.7% and observed values from -381.2% to 13.8%. Mean no-query energy, which includes waiting, was 52.88 J per trial. It missed 2 of 120 query deadlines, including 0 flexible-query deadlines.

| BD-01 start (IST) | n | g CO₂ | Mean ± SD saving % | Min % | Max % |
| --- | --- | --- | --- | --- | --- |
| 24 Dec 10:30 | 5 | 0.01672 ± 0.00360 | -308.2 ± 39.5 | -346.3 | -245.4 |
| 24 Dec 11:30 | 5 | 0.01486 ± 0.00387 | -296.0 ± 73.9 | -364.8 | -186.3 |
| 24 Dec 15:30 | 5 | 0.00608 ± 0.00411 | -18.3 ± 28.5 | -61.6 | 3.5 |
| 24 Dec 19:30 | 5 | 0.00565 ± 0.00082 | -1.1 ± 13.8 | -16.3 | 13.8 |
| 24 Dec 23:30 | 5 | 0.02114 ± 0.00597 | -271.7 ± 96.8 | -381.2 | -140.8 |
| 25 Dec 08:30 | 5 | 0.01591 ± 0.00456 | -226.3 ± 32.0 | -271.6 | -196.7 |

![Start-time savings in the live experiment and replay](../results/review/start_time_savings.png)

## Mixed arrivals over a full trace day

A second live run placed twelve q3 and q42 arrivals over 23 trace hours from the 13-hour offset, with one run per arm. At 3,600× this is a compressed pilot. The Spark queries are SF1 and complete in seconds.

| Arm | Package J | Idle J | g CO₂ | Turnaround s | Misses / 12 |
| --- | --- | --- | --- | --- | --- |
| BD-01 | 247.75 | 210.08 | 0.05194 | 0.80 | 0 |
| Carbon-only | 258.48 | 217.19 | 0.05412 | 0.81 | 0 |
| DSFS-style | 288.43 | 242.53 | 0.06060 | 0.28 | 0 |
| FAIR | 260.21 | 206.80 | 0.05487 | 0.32 | 0 |
| FIFO | 234.65 | 203.77 | 0.04894 | 0.24 | 0 |
| Let's Wait Awhile | 304.75 | 222.73 | 0.06479 | 1.28 | 0 |

The separate TPC-DS q3 workflow returned the same 89 rows after a 11.18 s gate at a persisted Parquet boundary. Forecast intensity at the boundary and planned release was 818.34 and 814.65 g CO₂/kWh. Deadline miss was false. It uses two Spark actions on one host.

## Multi-trace replay

Replay spans 8–31 December 2026 and includes all 24 start hours on the India review day. The previous-day India signal had a mean absolute error of 13.66 g CO₂/kWh across 552 matching hourly inputs. The archived NESO forecasts had a mean absolute error of 14.58 g CO₂/kWh over 943 paired half-hour observations. The table shows mean paired savings versus FIFO for 4 hours of slack and 50% flexible work. Column headings identify different energy accounting assumptions. The idle-aware policy estimates the carbon cost of the entire extra wait before deferring and was evaluated only in replay.

| Grid | Forecast | Start windows | BD-01 at 8 W idle % | BD-01 active only % | BD-01 at 0 W idle % | Idle-aware at 8 W idle % |
| --- | --- | --- | --- | --- | --- | --- |
| GB | neso_archive | 375 | -6.47 | 3.24 | 3.24 | 0.00 |
| GB | perfect | 375 | -6.86 | 7.22 | 7.22 | 0.00 |
| IN | day_lag | 520 | -7.21 | 3.39 | 3.39 | 0.00 |
| IN | perfect | 520 | -7.34 | 3.45 | 3.45 | 0.00 |

In the original peak-start test, active-window CO₂ was 0.117 g for BD-01 and 0.147 g for FIFO. The flexible job's apportioned energy increased from 438.1 J to 504.1 J. The 20.4% reduction is specific to one controlled comparison at the archived trace peak and omits idle periods. The recorded legacy simulation gave 353.53 g for BD-01 and 353.71 g for the energy-only baseline.

## Evidence and scope

- [Live trial, per-query, and paired CSVs](../results/review/live_repeats/)
- [Full-day arrival run](../results/review/live_day/)
- [Hourly review-day replay](../results/review/hourly_replay.csv)
- [Multi-trace slack and flexible-share sweep](../results/review/replay_summary.csv)
- [Zero idle-power sensitivity](../results/review/zero_idle/replay_summary.csv)
- [Experiment protocol, provenance, and reproduction](REVIEW_PROTOCOL.md)

The live study used a shared single host and short SF1 queries. Package readings include other processes, and individual query emissions are attributed from package readings. RAPL captures CPU packages rather than total system electricity. The [native-stage follow-up](NATIVE_SPARK.md) separately verifies a Spark result-stage hold and sustained TPC-DS workloads on three co-located workers. Multi-minute individual queries and physical per-node measurements remain open.
