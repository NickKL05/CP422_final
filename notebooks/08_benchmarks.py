# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Benchmarks and performance charts (Andrew Lin's task, completed by Nick Kunde-Lenny)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (benchmark design, timing harness, charts). Reviewed and tested by Nick Kunde-Lenny.
# MAGIC
# MAGIC Part 1 runs on Databricks:
# MAGIC 1. **Runtime vs data size:** 1, 2, 4, 8 and 16 days of the October sample.
# MAGIC 2. **File format:** the same rows read from the raw CSVs and from a Parquet copy.
# MAGIC 3. **Shuffle partitions:** the main shuffle of the dyad pipeline, from 8 to 512 partitions.
# MAGIC
# MAGIC Part 2 charts the results captured on the local Hadoop cluster, which the repo holds as CSV files in
# MAGIC `hadoop/output/benchmark/`:
# MAGIC - the strong and weak **scaling study** over 1, 2, 4 and 8 executor cores, with its Amdahl's-law fit;
# MAGIC - **HBase lookup times** against the same lookups in Spark;
# MAGIC - Member 2's **MapReduce vs Spark** benchmark, if it has been run.
# MAGIC
# MAGIC **Workloads.** Both are the project's own code, not synthetic queries:
# MAGIC - `dyad_day` is Member 3's pipeline: typing, cleaning rules, a window de-duplication on `event_id` (a full
# MAGIC   shuffle), three broadcast joins (the state lookup for each actor, and the CAMEO root codes), the recency
# MAGIC   filter and the dyad-day aggregation;
# MAGIC - `country_day` is a light scan and aggregate that reads only 4 of the 58 columns: events, mentions and tone
# MAGIC   per country per day. It shows how much of the cost is just reading the input.
# MAGIC
# MAGIC **Method.** Each measurement runs the whole plan into Spark's `noop` sink. Nothing is collected or stored, and
# MAGIC no caching is involved. There is one untimed warm-up per variant. Variants then run in alternating order (A, B,
# MAGIC A, B, ...), so drift on shared serverless compute hits all of them, and the median of `bench_runs` runs is
# MAGIC reported. Every timed run is warm (the warm-up absorbs the first read from cloud storage). Serverless also
# MAGIC decides the cluster size, so these are **wall-clock seconds on Free Edition serverless**, not a controlled
# MAGIC cluster; the controlled scaling study is the local cluster's (part 2).
# MAGIC
# MAGIC **Sample mode only on Nov 28, Nov 29 and recording day** (team rule). Sample mode uses at most 16 days of
# MAGIC October. Full mode goes up to all 31 days.
# MAGIC
# MAGIC | Table (suffix `_sample` / `_full`) | What |
# MAGIC | --- | --- |
# MAGIC | `m5_bench_runs_*` | every timed run: experiment, workload, format, days, rows, partitions, seconds |
# MAGIC | `m5_bench_summary_*` | the median per measurement point, which is what the charts plot |
# MAGIC | `m5_bench_storage_*` | bytes on disk for the CSV files and for the Parquet copy |

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (the repo's standard widget cell). Reviewed and tested by Nick Kunde-Lenny.
# Declared here, not only in 00_config: a widget created inside a %run notebook does not appear in this notebook's
# parameter bar. Every top-level notebook in the repo starts with this cell.
dbutils.widgets.dropdown("sample_mode", "true", ["true", "false"], "SAMPLE_MODE")

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (settings, names, paths). Reviewed and tested by Nick Kunde-Lenny.
import datetime as dt
import os
import time

import pandas as pd
from pyspark.sql import functions as F

import bench_common as bc
import dyad_common as dc
import gdelt_common as gc
import perf_charts as pc

dbutils.widgets.dropdown("bench_runs", "3", ["1", "3", "5"], "Timed runs per point")
dbutils.widgets.dropdown("keep_bench_files", "false", ["true", "false"], "Keep the benchmark files afterwards")
RUNS = int(dbutils.widgets.get("bench_runs"))
KEEP_FILES = dbutils.widgets.get("keep_bench_files") == "true"

SIZES = [1, 2, 4, 8, 16] if SAMPLE_MODE else [1, 2, 4, 8, 16, 31]   # days of October 2026
SCAN_SIZES = [1, 4, SIZES[-1]]                                       # the light workload needs fewer points
PARTITIONS = [8, 32, 128, 512]
RECENCY_DAYS = 1          # fixed, so every size does the same work per row (Member 3's rule gives N = 1 on October)
BENCH_START = dt.date(2026, 10, 1)

SUFFIX = "_sample" if SAMPLE_MODE else "_full"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}{SUFFIX}"
T_RUNS, T_SUMMARY, T_STORAGE = T("m5_bench_runs"), T("m5_bench_summary"), T("m5_bench_storage")
BENCH_ROOT = f"{VOLUME_ROOT}/bench"
CSV_DIR = f"{BENCH_ROOT}/csv"
PARQUET_DIR = f"{BENCH_ROOT}/parquet"
EXPORT_DIR = f"{VOLUME_ROOT}/exports/member5"
CHART_DIR = f"{EXPORT_DIR}/charts"
print(f"SAMPLE_MODE={SAMPLE_MODE}  sizes {SIZES} days  partitions {PARTITIONS}  runs {RUNS} (+1 warm-up)  "
      f"tables end in '{SUFFIX}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Benchmark data: the October CSVs, and a Parquet copy of the same rows
# MAGIC
# MAGIC Notebook 01 deletes its landing CSVs after loading, so the benchmark downloads its own copy of the first
# MAGIC `max(SIZES)` days. The Parquet copy holds the same 58 string columns, partitioned by file date, so each size
# MAGIC reads only its own days in both formats.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (download, Parquet copy, storage sizes). Reviewed and tested by Nick Kunde-Lenny.
from concurrent.futures import ThreadPoolExecutor

days = [BENCH_START + dt.timedelta(days=i) for i in range(max(SIZES))]
files = gc.list_daily_files(days[0], days[-1])
assert len(files) == len(days), f"expected {len(days)} daily files, GDELT lists {len(files)}"
t0 = time.time()
with ThreadPoolExecutor(8) as pool:
    got = list(pool.map(lambda f: gc.download_and_extract(f, CSV_DIR), files))
csv_paths = {f["date"]: g["csv_path"] for f, g in zip(files, got)}
csv_bytes = sum(g["csv_bytes"] for g in got)
print(f"{len(got)} CSV files, {csv_bytes / 1e6:,.0f} MB, {time.time() - t0:.0f}s")


def dir_bytes(path):
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(path) for f in fs)


# Reuse a Parquet copy kept from an earlier run (keep_bench_files=true) only if it has every day needed here.
want = [f"file_date={d:%Y%m%d}" for d in days]
have = set(os.listdir(PARQUET_DIR)) if os.path.isdir(PARQUET_DIR) else set()
if not set(want) <= have:
    t0 = time.time()
    (gc.read_daily_csvs(spark, [csv_paths[d] for d in days]).drop("ingest_ts")
       .withColumn("file_date", F.regexp_extract("source_file", r"^(\d{8})", 1))
       .write.mode("overwrite").partitionBy("file_date").parquet(PARQUET_DIR))
    print(f"Parquet copy written in {time.time() - t0:.0f}s")
parquet_bytes = sum(dir_bytes(f"{PARQUET_DIR}/{p}") for p in want)
storage_pd = pd.DataFrame([{"format": "csv", "bytes": csv_bytes, "files": len(got)},
                           {"format": "parquet", "bytes": parquet_bytes,
                            "files": sum(len(os.listdir(f"{PARQUET_DIR}/{p}")) for p in want)}])
storage_pd["ratio_vs_csv"] = storage_pd["bytes"] / csv_bytes
display(storage_pd)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Sources and workloads
# MAGIC
# MAGIC `source(fmt, k)` gives the first *k* days in either format, with the same columns and rows, which the cell
# MAGIC checks for the smallest and the largest size. Each workload takes a source and returns the DataFrame that the
# MAGIC timer runs into the `noop` sink.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (sources, workloads, equivalence check). Reviewed and tested by Nick Kunde-Lenny.
lk = dc.load_lookups()
eventcodes_df = spark.createDataFrame(sorted(lk["eventcodes"].items()), "code STRING, description STRING")


def source(fmt, k):
    picked = days[:k]
    if fmt == "csv":
        return gc.read_daily_csvs(spark, [csv_paths[d] for d in picked]).drop("ingest_ts")
    keys = [d.strftime("%Y%m%d") for d in picked]
    # Spark infers the partition values 20261001, ... as integers, so compare them as strings. A predicate on the
    # partition column alone is still a partition filter: only the k days' folders are read.
    return (spark.read.parquet(PARQUET_DIR).where(F.col("file_date").cast("string").isin(keys))
                 .drop("file_date"))


def dyad_day(df, k, partitions=None):
    """Member 3's pipeline up to the dyad-day sums (03 steps 4-7) over k days."""
    typed = dc.typed_events(df)
    if partitions:
        # A hash partitioning on event_id satisfies the de-duplication window, so this IS the pipeline's main
        # shuffle; an explicit count is never coalesced by adaptive execution.
        typed = typed.repartition(partitions, "event_id")
    flagged = dc.flag_events(typed, lk, spark)
    events = dc.eligible_events(flagged, eventcodes_df, RECENCY_DAYS, days[0], days[k - 1])
    return dc.build_dyad_day(events)


def country_day(df, k, partitions=None):
    """Events, mentions and tone per country per day: reads 4 of the 58 columns."""
    return (df.select("SQLDATE", "Actor1CountryCode", "NumMentions", "AvgTone")
              .groupBy("SQLDATE", "Actor1CountryCode")
              .agg(F.count(F.lit(1)).alias("events"), F.sum(F.expr("try_cast(NumMentions AS BIGINT)")).alias("m"),
                   F.avg(F.expr("try_cast(AvgTone AS DOUBLE)")).alias("tone")))


WORKLOADS = {"dyad_day": dyad_day, "country_day": country_day}
rows_by_size = {}
for k in sorted({SIZES[0], SIZES[-1]}):
    n_csv, n_pq = source("csv", k).count(), source("parquet", k).count()
    assert n_csv == n_pq, f"{k} days: CSV {n_csv:,} rows, Parquet {n_pq:,}"
    rows_by_size[k] = n_csv
    print(f"{k:2d} day(s): {n_csv:,} rows in both formats")
sink = dc.run_noop(country_day(source("parquet", SIZES[0]), SIZES[0]))
print(f"timed runs execute into the '{sink}' sink")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Runtime vs data size, CSV vs Parquet

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (timing loop). Reviewed and tested by Nick Kunde-Lenny.
runs = []


def record(experiment, workload, fmt, k, partitions, times, shuffle_status=""):
    for i, s in enumerate(times):
        runs.append({"experiment": experiment, "workload": workload, "format": fmt, "days": k,
                     "input_rows": rows_by_size.get(k), "partitions": partitions, "run": i + 1, "seconds": s,
                     "shuffle_conf": shuffle_status, "sink": sink,
                     "measured_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")})


t_all = time.time()
for k in SIZES:
    if k not in rows_by_size:
        rows_by_size[k] = source("parquet", k).count()
    for wname, wf in WORKLOADS.items():
        if wname == "country_day" and k not in SCAN_SIZES:
            continue
        times = dc.time_alternating({fmt: (lambda fmt=fmt: dc.run_noop(wf(source(fmt, k), k)))
                                     for fmt in ("csv", "parquet")}, runs=RUNS, warmup=1)
        for fmt, ts in times.items():
            record("size", wname, fmt, k, 0, ts)      # partitions 0 = not set (the platform's default)
        print(f"{k:2d} day(s) {rows_by_size[k]:>10,} rows  {wname:11s}  csv {dc.median(times['csv']):6.1f}s  "
              f"parquet {dc.median(times['parquet']):6.1f}s")
print(f"size experiment: {time.time() - t_all:.0f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Shuffle partitions
# MAGIC
# MAGIC `dyad_day` on the largest Parquet size, with the `event_id` shuffle at 8 to 512 partitions. If the platform
# MAGIC allows `spark.sql.shuffle.partitions`, it is set to the same number for the later aggregation, and the
# MAGIC `shuffle_conf` column records whether it was. Too few partitions leave cores idle and make each task large;
# MAGIC too many add per-task scheduling and small-file overhead.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
def set_shuffle(n):
    try:
        spark.conf.set("spark.sql.shuffle.partitions", str(n))
        return "set"
    except Exception as exc:
        return f"blocked ({type(exc).__name__})"


try:
    shuffle_before = spark.conf.get("spark.sql.shuffle.partitions")
except Exception:
    shuffle_before = None
k = SIZES[-1]
status = {}


def with_partitions(n):
    status[n] = set_shuffle(n)
    return dc.run_noop(dyad_day(source("parquet", k), k, partitions=n))


t0 = time.time()
times = dc.time_alternating({n: (lambda n=n: with_partitions(n)) for n in PARTITIONS}, runs=RUNS, warmup=1)
for n, ts in times.items():
    record("partitions", "dyad_day", "parquet", k, n, ts, status.get(n, ""))
    print(f"{n:4d} partitions: median {dc.median(ts):6.1f}s   (spark.sql.shuffle.partitions {status.get(n)})")
if shuffle_before is not None:
    set_shuffle(shuffle_before)          # put back what the session had, so later cells are not affected
print(f"partition experiment: {time.time() - t0:.0f}s   (spark.sql.shuffle.partitions restored to {shuffle_before})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Results: every run, and the medians the charts plot

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (result tables and export). Reviewed and tested by Nick Kunde-Lenny.
runs_pd = pd.DataFrame(runs)
summary_pd = (runs_pd
              .groupby(["experiment", "workload", "format", "days", "input_rows", "partitions"], as_index=False)
              .agg(runs=("seconds", "size"), median_seconds=("seconds", "median"), min_seconds=("seconds", "min"),
                   max_seconds=("seconds", "max")))
summary_pd["rows_per_second"] = summary_pd["input_rows"] / summary_pd["median_seconds"]
for frame, table in ((runs_pd, T_RUNS), (summary_pd, T_SUMMARY), (storage_pd, T_STORAGE)):
    spark.createDataFrame(frame).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
os.makedirs(EXPORT_DIR, exist_ok=True)
for frame, name in ((runs_pd, "m5_bench_runs"), (summary_pd, "m5_bench_summary"), (storage_pd, "m5_bench_storage")):
    frame.to_csv(f"{EXPORT_DIR}/{name}{SUFFIX}.csv", index=False)
display(summary_pd)

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (chart calls). Reviewed and tested by Nick Kunde-Lenny.
charts = {"runtime_vs_size": pc.size_chart(summary_pd), "csv_vs_parquet": pc.format_chart(summary_pd, storage_pd),
          "shuffle_partitions": pc.partitions_chart(summary_pd)}
for name, fig in charts.items():
    pc.save(fig, f"{CHART_DIR}/{name}{SUFFIX}.png")
    display(fig)
print(f"charts saved to {CHART_DIR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Local Hadoop cluster results (from the repo)
# MAGIC
# MAGIC These numbers were measured on the 3-worker Docker cluster (`hadoop/`), with the commands in
# MAGIC `hadoop/scaling/run_scaling.sh`, `hadoop/serving/run_serving.sh` and `hadoop/summary/bench_mr_vs_spark.sh`,
# MAGIC and committed as CSV. This notebook only reads and charts them.
# MAGIC - **Scaling.** Member 2's summary job on 1, 2, 4 and 8 executor cores. Strong scaling keeps all of October
# MAGIC   and 8 shuffle partitions; weak scaling uses 3 files and 1 shuffle partition per core. The Amdahl serial
# MAGIC   fraction *f* is fitted to the strong-scaling speedups (`bench_common.fit_amdahl`). The Karp-Flatt column is
# MAGIC   the serial fraction implied by each point on its own. The settings are listed in `hadoop/scaling/run_scaling.sh`.
# MAGIC - **Lookups.** HBase gets and scans over Thrift, against the same lookups answered by Spark from Parquet.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
BENCH_DIR = gc.repo_path("hadoop", "output", "benchmark")
print(f"cluster results from {BENCH_DIR}")


def repo_csv(name):
    path = os.path.join(BENCH_DIR, name) if BENCH_DIR else None
    return bc.read_csv(path) if path and os.path.isfile(path) else None


scaling_runs = repo_csv("scaling_runs.csv")
if scaling_runs:
    scaling_rows, fits = bc.scaling_table(scaling_runs)
    display(pd.DataFrame(scaling_rows))
    f_strong, f_weak = fits.get("strong"), fits.get("weak")
    if f_strong:
        print(f"Amdahl serial fraction (strong scaling) f = {f_strong:.3f}  ->  speedup limit 1/f = {1 / f_strong:.1f}x")
    if f_weak is not None:
        print(f"Gustafson serial fraction (weak scaling) f = {f_weak:.3f}")
    fig = pc.scaling_chart(scaling_rows, fits)
    pc.save(fig, f"{CHART_DIR}/scaling.png")
    display(fig)
else:
    print("scaling_runs.csv not in the repo yet: run hadoop/scaling/run_scaling.sh on the cluster")

lookups = (repo_csv("hbase_lookup_latency.csv") or []) + (repo_csv("spark_lookup_latency.csv") or [])
if lookups:
    display(pd.DataFrame(lookups))
    fig = pc.lookup_latency_chart(lookups)
    pc.save(fig, f"{CHART_DIR}/lookup_latency.png")
    display(fig)
else:
    print("lookup latency CSVs not in the repo yet: run hadoop/serving/run_serving.sh on the cluster")

mr = repo_csv("mr_vs_spark.csv")
if mr:
    display(pd.DataFrame(mr))
    fig = pc.mr_vs_spark_chart(mr)
    pc.save(fig, f"{CHART_DIR}/mr_vs_spark.png")
    display(fig)
else:
    print("mr_vs_spark.csv not in the repo yet: Member 2's hadoop/summary/bench_mr_vs_spark.sh has not been run")

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
if not KEEP_FILES:
    dbutils.fs.rm(BENCH_ROOT, recurse=True)
    print(f"deleted {BENCH_ROOT} (set keep_bench_files=true to keep it for a re-run)")
