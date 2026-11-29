#!/usr/bin/env python3
"""Serving layer: Member 3's daily dyad tone index, built on the cluster and loaded into HBase (Andrew Lin's task,
completed by Nick Kunde-Lenny).

Run inside the namenode container. run_serving.sh passes the executor sizes:
    spark-submit --num-executors 3 --executor-cores 2 --executor-memory 640m ... /opt/cp422/serving/build_and_load.py

Steps (logs to /opt/cp422/output/serving, CSVs to /opt/cp422/output/benchmark):
  1. Build the index with Spark on YARN from the October files in HDFS, with Member 3's own functions from
     notebooks/dyad_common.py (mounted read-only at /opt/repo/notebooks). These are the steps of notebook 03's
     bronze_fallback path: typed_events -> flag_events -> recency N from the lag distribution (choose_recency_days) ->
     eligible_events on the complete days -> build_dyad_day -> rolling_daily_index. Then write Parquet to HDFS.
  2. Load the index into HBase through the Thrift server (happybase): row key dyad#yyyyMMdd, column family d,
     one qualifier per column, values as UTF-8 text.
  3. Check the load: the HBase row count equals the Parquet row count, and 200 random rows read back from HBase
     equal their Parquet values.
  4. Baseline for the lookup benchmark: the same kind of lookups answered by Spark from the Parquet files.
The last line printed is a machine-readable RESULT line.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script (index build from Member 3's functions,
HBase schema and bulk put, load checks, Spark lookup baseline). Reviewed and tested by Nick Kunde-Lenny.
"""
import argparse
import datetime as dt
import os
import random
import sys
import time

sys.path.insert(0, "/opt/repo/notebooks")
import bench_common as bc  # noqa: E402
import dyad_common as dc  # noqa: E402
import gdelt_common as gc  # noqa: E402
import happybase  # noqa: E402
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402

COLUMNS = ["dyad", "country_a", "country_b", "event_date", "n_events", "material_conflict_events", "tone_wmean_day",
           "tone_rolling7_wmean", "events_rolling7", "mentions_rolling7", "material_conflict_rolling7",
           "active_days_rolling7"]
FAMILY = "d"


def encode(v):
    """HBase stores bytes. Values are written as text, so the HBase shell shows them readably. Floats use repr(),
    which round-trips exactly."""
    if v is None:
        return None
    if isinstance(v, float):
        return repr(v).encode()
    if isinstance(v, dt.date):
        return v.isoformat().encode()
    return str(v).encode()


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--input", default="/gdelt/raw/events/year=2026/month=10",
                    help="HDFS folder of GDELT 1.0 daily files. Use the month folder itself: partition discovery "
                         "on a parent folder would add a 'year' column that clashes with GDELT's 'Year'")
    ap.add_argument("--range-start", default="2026-10-01")
    ap.add_argument("--range-end", default="2026-10-31")
    ap.add_argument("--recency-days", type=int, default=None, help="force N instead of Member 3's rule")
    ap.add_argument("--parquet", default="/gdelt/serving/dyad_daily_index")
    ap.add_argument("--table", default="dyad_tone")
    ap.add_argument("--thrift-host", default="hbase")
    ap.add_argument("--thrift-port", type=int, default=9090)
    ap.add_argument("--partitions", type=int, default=24, help="shuffle and window partitions (6 cores x 4)")
    ap.add_argument("--spark-lookups", type=int, default=30)
    ap.add_argument("--out-dir", default="/opt/cp422/output/serving")
    ap.add_argument("--bench-dir", default="/opt/cp422/output/benchmark")
    ap.add_argument("--seed", type=int, default=422)
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    rnd = random.Random(args.seed)

    spark = (SparkSession.builder.appName("cp422-serving-build-load")
             .config("spark.sql.shuffle.partitions", str(args.partitions)).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.ansi.enabled", "true")       # same setting as Databricks serverless

    # 1. Build the index with Member 3's functions.
    t0 = time.time()
    lk = dc.load_lookups("/opt/repo/lookups")
    flagged = dc.flag_events(dc.typed_events(gc.read_daily_csvs(spark, args.input)), lk, spark)
    flagged = flagged.persist(StorageLevel.MEMORY_AND_DISK)   # read twice: lag counts, then the eligible events
    lag_or_null = F.when(F.col("reason") == "eligible", dc.lag_bucket_col())
    by_reason, lag_counts = {r: 0 for r in dc.REASONS}, {}
    for r in flagged.groupBy("reason", lag_or_null.alias("lag_bucket")).count().collect():
        by_reason[r["reason"]] += r["count"]
        if r["reason"] == "eligible":
            lag_counts[r["lag_bucket"]] = lag_counts.get(r["lag_bucket"], 0) + r["count"]
    rule_n = dc.choose_recency_days(lag_counts, by_reason["eligible"])
    n_days = args.recency_days if args.recency_days is not None else rule_n
    first_day, last_day = dc.complete_days(args.range_start, args.range_end, n_days)
    first_full = first_day + dt.timedelta(days=6)
    eventcodes = spark.createDataFrame(sorted(lk["eventcodes"].items()), "code STRING, description STRING")
    events = dc.eligible_events(flagged, eventcodes, n_days, first_day, last_day)
    daily = dc.rolling_daily_index(spark, dc.build_dyad_day(events), args.partitions, first_full)
    daily.write.mode("overwrite").parquet(args.parquet)
    flagged.unpersist()
    idx = spark.read.parquet(args.parquet)
    n_rows = idx.count()
    n_dyads = idx.select("dyad").distinct().count()
    build_s = time.time() - t0
    print(f"[1] input rows {sum(by_reason.values()):,}, eligible {by_reason['eligible']:,}; recency N = {n_days} "
          f"(Member 3's rule: {rule_n}); complete days {first_day}..{last_day}; index from {first_full}")
    print(f"    {n_rows:,} dyad-days for {n_dyads:,} dyads written to {args.parquet} in {build_s:.0f}s")

    # 2. Load into HBase over Thrift.
    conn = happybase.Connection(args.thrift_host, args.thrift_port, timeout=120_000)
    name = args.table.encode()
    if name in conn.tables():
        conn.delete_table(args.table, disable=True)
    conn.create_table(args.table, {FAMILY: dict(max_versions=1)})
    table = conn.table(args.table)
    t0 = time.perf_counter()
    put = 0
    with table.batch(batch_size=2000) as b:
        for row in idx.select("row_key", *COLUMNS).toLocalIterator():
            b.put(row["row_key"].encode(),
                  {f"{FAMILY}:{c}".encode(): encode(row[c]) for c in COLUMNS if row[c] is not None})
            put += 1
    load_s = time.perf_counter() - t0
    print(f"[2] put {put:,} rows into HBase table '{args.table}' in {load_s:.1f}s ({put / load_s:,.0f} rows/s)")

    # 3. Check the load.
    hbase_rows = sum(1 for _ in table.scan(filter=b"FirstKeyOnlyFilter() AND KeyOnlyFilter()", batch_size=5000))
    sample = idx.orderBy(F.rand(args.seed)).limit(200).collect()
    bad = 0
    for row in sample:
        got = table.row(row["row_key"].encode())
        want = {f"{FAMILY}:{c}".encode(): encode(row[c]) for c in COLUMNS if row[c] is not None}
        bad += got != want
    print(f"[3] HBase rows {hbase_rows:,} (Parquet {n_rows:,}); {len(sample) - bad}/{len(sample)} sampled rows "
          f"read back identical")

    # 4. Spark baseline: the same lookups answered from Parquet by Spark (the session and executors are already up).
    keys = [r["row_key"] for r in sample]
    dyads = sorted({k.split("#")[0] for k in keys})
    samples = []
    for k in keys[:3]:                                         # warm-up, untimed
        idx.where(F.col("row_key") == k).collect()
    for i, k in enumerate(rnd.sample(keys, min(args.spark_lookups, len(keys)))):
        t1 = time.perf_counter()
        got = idx.where(F.col("row_key") == k).collect()
        samples.append({"engine": "spark_parquet", "op": "get_row", "i": i,
                        "ms": (time.perf_counter() - t1) * 1000, "rows": len(got)})
    for i, d in enumerate(rnd.sample(dyads, min(args.spark_lookups // 3, len(dyads)))):
        t1 = time.perf_counter()
        got = idx.where(F.col("dyad") == d).collect()
        samples.append({"engine": "spark_parquet", "op": "scan_dyad_month", "i": i,
                        "ms": (time.perf_counter() - t1) * 1000, "rows": len(got)})
    summary = []
    for op in ("get_row", "scan_dyad_month"):
        ms = [s["ms"] for s in samples if s["op"] == op]
        rows = [s["rows"] for s in samples if s["op"] == op]
        summary.append({"engine": "spark_parquet", "op": op, **bc.latency_summary(ms),
                        "rows_per_op_median": bc.percentile(rows, 50)})
    bc.write_csv(f"{args.bench_dir}/spark_lookup_samples.csv", samples, ["engine", "op", "i", "ms", "rows"])
    bc.write_csv(f"{args.bench_dir}/spark_lookup_latency.csv", summary,
                 ["engine", "op", "n", "p50_ms", "p95_ms", "p99_ms", "mean_ms", "max_ms", "rows_per_op_median"])
    for s in summary:
        print(f"[4] Spark from Parquet, {s['op']}: p50 {s['p50_ms']:.0f} ms, p95 {s['p95_ms']:.0f} ms over {s['n']}")

    ok = hbase_rows == n_rows == put and bad == 0
    with open(f"{args.out_dir}/load_summary.txt", "w") as fh:
        fh.write(f"Serving layer load ({dt.datetime.now(dt.timezone.utc):%Y-%m-%dT%H:%M:%SZ})\n"
                 f"input             : {args.input} ({sum(by_reason.values()):,} rows)\n"
                 f"recency N         : {n_days} days (Member 3's rule on this data: {rule_n})\n"
                 f"complete days     : {first_day} .. {last_day}; index rows from {first_full}\n"
                 f"index             : {n_rows:,} dyad-days, {n_dyads:,} dyads -> {args.parquet}\n"
                 f"build seconds     : {build_s:.1f} (Spark on YARN, {args.partitions} partitions)\n"
                 f"HBase table       : {args.table}, family '{FAMILY}', row key dyad#yyyyMMdd, "
                 f"{len(COLUMNS)} qualifiers\n"
                 f"HBase load        : {put:,} rows in {load_s:.1f}s ({put / load_s:,.0f} rows/s, Thrift batch 2000)\n"
                 f"load check        : HBase rows {hbase_rows:,}; {len(sample) - bad}/{len(sample)} sampled rows "
                 f"identical -> {'OK' if ok else 'MISMATCH'}\n")
    print(f"RESULT ok={ok} rows={n_rows} dyads={n_dyads} recency_days={n_days} build_seconds={build_s:.1f} "
          f"load_seconds={load_s:.1f} hbase_rows={hbase_rows} sample_mismatches={bad}")
    conn.close()
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
