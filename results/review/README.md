# Review evidence

[Results and interpretation](../../docs/REVIEW_RESULTS.md) · [Protocol and commands](../../docs/REVIEW_PROTOCOL.md)

- `live_repeats/` contains the six-hour, five-repeat TPC-DS Spark experiment with six arms.
- `live_day/` contains the 12-query Spark pilot with mixed arrivals across 23 trace hours.
- `native_stage/` contains the native stage timing, three-worker workload and shared package-counter evidence.
- `workflow.json` and `workflow-events.jsonl.gz` record the q3 workflow-boundary smoke test.
- `hourly_replay.csv` captures all 24 start times in the launch window beginning 24 December at 05:00 UTC. `replay_summary.csv` aggregates the wider historical replay. `zero_idle/` repeats the replay with zero incremental idle power.
- `traces/` contains the raw provider replies and their cleaned derivatives. Trace providers and query versions are documented in the protocol.

The live archives include the run manifest, arm totals, per-query results, paired savings, the complete derived trial records, minimum Spark event extracts, and sampled RAPL counter values. Aliases recorded in the manifest refer to local inputs and output directories from the original run. The pool, job-group, stage and launch fields come from Spark's event log. The Spark event extract omits environment and configuration payloads.

The live host reported an Intel Core 5 210H with 12 available logical CPUs. Spark used `local[4]`, PySpark 3.5.10, Python 3.12.8 and OpenJDK 17. A separate sampler read Linux `intel-rapl:0` (package-0) in an isolated container with a read-only powercap mount at approximately four samples per second. Package readings cover the desktop host's background activity. Package measurements omit whole-machine components outside the measured domain.
