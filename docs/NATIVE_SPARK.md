# Native Spark stage deferral and three-worker test

## Scope

The experimental driver overlay patches Spark 3.5.10's DAGScheduler. For a tagged job, the scheduler may hold a dependency-ready native result stage until a planned wall-clock release. The gate runs immediately before Spark submits its task set. Parent stages use the ordinary scheduler. When the release event fires, DAGScheduler runs its normal eligibility checks again. Untagged jobs bypass the gate. The original job-level experiment remains available with the stock Spark driver.

Spark's `local-cluster[3,1,640]` mode registered three standalone worker endpoints on one desktop and launched three separate executor JVMs. Spark's event logs identify which executors actually ran workload tasks. The timing probe compares the same driver overlay with the release property set or omitted. Both arms run a sustained workload of TPC-DS SF1 q3 and q42 after the probe. The two-minute floor applies to the application workload of repeated real queries. Individual query runtimes are recorded separately.

The host has one physical CPU package and one readable package-energy counter. The RAPL sampler records shared host-package joules. Per-executor task counts establish participation. Assigning shared package joules to individual workers would require a model. Physically separate measurements still require three or more hosts with synchronized counters.

## Verified results

Spark held native result stage 14 for 16.321 seconds after its parent stage 13 completed. The first task started 34 ms after the planned release. Urgent q42 completed 14.44 seconds before release. The q3 and q42 result hashes matched across both arms.

| Arm | Sustained workload (s) | Completed queries | Longest query (s) | Shared host-package J |
| --- | ---: | ---: | ---: | ---: |
| Gate disabled | 121.18 | 140 | 1.32 | 2590.94 |
| Native gate | 120.37 | 140 | 1.50 | 2525.60 |

The native arm launched 1677, 1693, 1670 workload tasks on its three executors. The single timing probe drew 90.00 package J with no gate and 211.66 package J with the gate enabled. The sustained workloads began after the probe. Both completed 140 queries. These runs establish functionality and resource usage on this host. The energy results do not establish a scheduler treatment effect.

## Reproduction

Build with Java 17 and the Spark 3.5.10 PySpark distribution. The build checks the SHA-256 of the two upstream Scala files, applies the small patch, and compiles a driver classpath overlay. Existing Spark binaries stay intact. [Apache Spark source](https://github.com/apache/spark/tree/v3.5.10/core/src/main/scala/org/apache/spark/scheduler)

```bash
bash spark_native/build-overlay.sh /absolute/path/to/pyspark /tmp/bd01-overlay.jar
mkdir -p /tmp/bd01-native-run
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_PYTHON=/absolute/path/to/python3.12
export SPARK_LOCAL_IP=127.0.0.1

# Start scripts/rapl_logger.py with authorized read access in a separate shell.
# Use a new log and provide enough time for the two applications.
for arm in native control; do
    /absolute/path/to/pyspark/bin/spark-submit \
      --master 'local-cluster[3,1,640]' --driver-class-path /tmp/bd01-overlay.jar \
      --driver-memory 768m --driver-java-options '-XX:ActiveProcessorCount=4' \
      --conf 'spark.executor.extraJavaOptions=-XX:ActiveProcessorCount=1' \
      --conf spark.executor.memory=512m --conf spark.executor.cores=1 --conf spark.cores.max=3 \
      experiments/native_stage_trial.py --data /absolute/path/to/parquet \
      --trace results/review/traces/india-live.csv --arm "$arm" --seconds 120 \
      --out "/tmp/bd01-native-run/$arm" --rapl-log /tmp/bd01-native-rapl.samples \
      --rapl-max-uj "$(cat /sys/class/powercap/intel-rapl:0/max_energy_range_uj)" \
      > "/tmp/bd01-native-run/$arm.log" 2>&1
done

python -m experiments.native_stage_evidence /tmp/bd01-native-run /tmp/bd01-evidence \
  --sampler /tmp/bd01-native-rapl.samples --patch spark_native/spark-3.5.10.patch
```

The verifier expects the Spark event log to confirm stage parent completion, an urgent query finishing during the hold, no stage tasks before release, and tasks on all three executors. The dedicated native probe is an experimental driver fork. Its evidence covers a successful native result-stage hold. Shuffle-map deferral, stage retries under worker loss, and deployment across physical machines require additional validation.

[Run evidence](../results/review/native_stage/) · [Original review checklist](REVIEW_CHECKLIST.md)
