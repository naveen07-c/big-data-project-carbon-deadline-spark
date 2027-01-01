"""Run a TPC-DS q3 workflow with an explicit materialization boundary."""
import argparse
import json
import time
from pathlib import Path

from experiments.live_sweep import Job, release_epoch, trace_with_coverage
from experiments.tpcds_workload import query, register


def run(spark, data, out, trace, start, warp, estimates, slack_h):
    from pyspark.sql import functions as F

    out.mkdir(parents=True, exist_ok=False)
    register(spark, data)
    partition = out / "q3-filtered-sales"
    dates = spark.table("date_dim").where(F.col("d_moy") == 11)
    items = spark.table("item").where(F.col("i_manufact_id") == 128)
    check = query(spark, "q3")
    origin = time.monotonic()

    spark.sparkContext.setJobGroup("filter", "Join and materialize TPC-DS inputs")
    (
        spark.table("store_sales")
        .join(dates, F.col("ss_sold_date_sk") == F.col("d_date_sk"))
        .join(items, F.col("ss_item_sk") == F.col("i_item_sk"))
        .select("d_year", "i_brand_id", "i_brand", "ss_ext_sales_price")
        .write.parquet(str(partition))
    )
    filter_s = time.monotonic() - origin
    # This remaining workflow has an absolute deadline and one gated action.
    # Deadline headroom is evaluated when its actual parent has completed.
    arrival = start + filter_s * warp
    deadline = start + sum(estimates) * warp + slack_h * 3600
    duration = estimates[1] * warp
    if slack_h:

        aggregate = Job("aggregate", "q3", 0.0, True, estimates[1])
        target = release_epoch("bd01", aggregate, arrival, trace,
                               max(0, deadline - arrival - duration), set(), warp)
    else:
        target = arrival
    time.sleep(max(0, origin + (target - start) / warp - time.monotonic()))
    spark.sparkContext.setJobGroup("aggregate", "Aggregate materialized TPC-DS inputs")
    aggregate_start_s = time.monotonic() - origin
    result = (
        spark.read.parquet(str(partition))
        .groupBy("d_year", "i_brand_id", "i_brand")
        .agg(F.sum("ss_ext_sales_price").alias("sales"))
        .orderBy("d_year", F.desc("sales"), "i_brand_id")
        .limit(100)
        .collect()
    )
    finish_s = time.monotonic() - origin
    if check != result:
        raise ValueError("Materialized workflow differs from the original q3 result")
    record = {
        "rows": len(result), "start_epoch": start, "filter_s": filter_s,
        "aggregate_start_s": aggregate_start_s, "gate_s": aggregate_start_s - filter_s,
        "target_epoch": target, "ci_after_filter": trace.ci_at(arrival),
        "ci_at_target": trace.ci_at(target), "finish_s": finish_s,
        "deadline_miss": start + finish_s * warp > deadline,
    }
    (out / "workflow.json").write_text(json.dumps(record, indent=2) + "\n")
    return record


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--hour", type=int, default=13)
    parser.add_argument("--warp", type=float, default=600)
    parser.add_argument("--estimate-s", type=float, nargs=2, default=(4, 2))
    parser.add_argument("--slack-hours", type=float, default=2)
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()
    if min(args.estimate_s) <= 0 or args.warp <= 0 or args.slack_hours < 0:
        parser.error("Estimated runtimes and warp must be positive, and slack nonnegative")
    trace, start = trace_with_coverage(args.trace, False, args.hour,
                                      sum(args.estimate_s) * args.warp + (args.slack_hours + 1) * 3600)
    events = args.out.resolve().with_name(args.out.name + "-events")
    events.mkdir(parents=True, exist_ok=False)
    spark = (SparkSession.builder.master(args.master).appName("bd01-workflow-gate")
             .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", events.as_uri())
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", 8)
             .getOrCreate())
    try:
        result = run(spark, args.data.resolve(), args.out.resolve(), trace, start, args.warp,
                     args.estimate_s, args.slack_hours)
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
