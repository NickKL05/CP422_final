# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Streaming tone alerts (Andrew Lin's task, completed by Nick Kunde-Lenny)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (replay design, tick loop, checks, charts). Reviewed and tested by Nick Kunde-Lenny.
# MAGIC
# MAGIC A Structured Streaming job replays GDELT 2.0 **15-minute files** through a landing folder, as if they were
# MAGIC arriving live. Each micro-batch updates the **dyad tone index** and raises an **alert** when a dyad's tone
# MAGIC drops sharply. The index updates and the alerts are written to Delta tables.
# MAGIC
# MAGIC ```
# MAGIC GDELT 2.0 (15-min ZIPs) --download--> staging/ --copy one tick--> landing/ --readStream--> foreachBatch
# MAGIC                                                                                          |
# MAGIC   1 Member 2's cleaning  ->  2 Member 3's dyad rules  ->  3 MERGE stream_events (insert-only, on event_id)
# MAGIC   4 recompute touched dyad-days + 7-day rolling tone  ->  MERGE stream_dyad_index (key dyad#yyyyMMdd)
# MAGIC   5 alert rule on today's tone vs the dyad's own baseline  ->  MERGE stream_alerts
# MAGIC   6 one row per micro-batch  ->  MERGE stream_batches
# MAGIC ```
# MAGIC
# MAGIC **Why a replay.** Free Edition serverless only runs streams with `trigger(availableNow=True)`: each run processes
# MAGIC whatever is in the folder and stops. The notebook copies a few files into the landing folder ("a tick"), runs
# MAGIC the stream once, and repeats. Every run restarts from the same checkpoint, so the stream picks up only files it
# MAGIC hasn't seen. First the stream catches up on a **backlog** of several days, one day per micro-batch through
# MAGIC `maxFilesPerTrigger`, which builds each dyad's baseline. Then it runs **live ticks** of 2 hours of files each.
# MAGIC
# MAGIC **Reuse, not copies.** The cleaning is Member 2's (`gdelt_common`). The dyad key, sub-state remap, recency filter,
# MAGIC dyad-day sums and the rolling 7-day mentions-weighted tone are Member 3's (`dyad_common`), so the streamed index
# MAGIC has exactly notebook 03's definition and key, and the same key as the HBase table on the local cluster.
# MAGIC The pipeline itself is in `stream_common.py`, which `tests/test_stream_local.py` runs on a local Spark with Delta.
# MAGIC
# MAGIC | Table (suffix `_sample` / `_full`) | Grain | What |
# MAGIC | --- | --- | --- |
# MAGIC | `stream_events_*` | event | clean dyadic events the stream has accepted, with the micro-batch that inserted them |
# MAGIC | `stream_dyad_index_*` | dyad × day | the tone index: daily sums, daily tone, rolling 7-day tone, last update |
# MAGIC | `stream_alerts_*` | dyad × day | sharp tone drops: today's tone, baseline, change, z-score, first and last batch |
# MAGIC | `stream_batches_*` | micro-batch | files, rows, per-rule drops, new events, index rows written, alerts, seconds |
# MAGIC | `stream_progress_*` | micro-batch | Spark's own progress metrics (rows per second, trigger duration) |
# MAGIC
# MAGIC **Run order:** `01_load_gdelt` → `02_clean_events` → `03_dyad_tone_index` → this notebook. It needs no table from
# MAGIC 01 or 02. From 03 it only reads the recency window N (`m3_run_params_*`), and uses a default if 03 hasn't run.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (the repo's standard widget cell). Reviewed and tested by Nick Kunde-Lenny.
# Declared here, not only in 00_config: a widget created inside a %run notebook does not appear in this notebook's
# parameter bar. Every top-level notebook in the repo starts with this cell.
dbutils.widgets.dropdown("sample_mode", "true", ["true", "false"], "SAMPLE_MODE")

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup: replay window, alert rule, names
# MAGIC
# MAGIC - **Replay window.** GDELT 2.0 files from the days just after the batch data (October 2026), in UTC. In sample mode
# MAGIC   that is 4 days (384 files, about 60 MB zipped): a 3-day backlog, then 1 live day in 12 ticks of 2 hours. The full
# MAGIC   setting replays 10 days (a 7-day backlog, then 3 live days). That is still small, but leave it for a day with quota to spare.
# MAGIC - **`reset_stream`** (default `true`) drops the stream tables, the landing folder and the checkpoint first. Every
# MAGIC   Run All then replays from scratch and gives the same tables. The downloaded files in `staging/` are kept.
# MAGIC   With `false`, a re-run continues from the checkpoint and finds nothing new to process.
# MAGIC - **Alert rule** (`ALERT`, defaults in `stream_common.DEFAULT_ALERT`). A dyad's mentions-weighted tone today is
# MAGIC   compared with its tone over the previous 7 days. An alert needs at least 5 events and 30 mentions today, at least
# MAGIC   2 baseline days with 50 mentions, a drop of at least 2 tone points, and a z-score of -2 or less, where
# MAGIC   z = drop / max(std of the baseline days' tones, 1.0).

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (replay settings, table and folder names). Reviewed and tested by Nick Kunde-Lenny.
import time

from pyspark.sql import functions as F

import dyad_common as dc
import gdelt_common as gc
import perf_charts as pc
import stream_common as sc

dbutils.widgets.dropdown("reset_stream", "true", ["true", "false"], "Reset stream (fresh replay)")
RESET = dbutils.widgets.get("reset_stream") == "true"

if SAMPLE_MODE:
    REPLAY_START, REPLAY_END, BACKLOG_DAYS = "2026-11-01T00:00:00", "2026-11-04T23:45:00", 3
else:
    REPLAY_START, REPLAY_END, BACKLOG_DAYS = "2026-11-01T00:00:00", "2026-11-10T23:45:00", 7
TICK_FILES = 8                               # one live tick = 8 files = 2 hours of GDELT
MAX_FILES_PER_TRIGGER = sc.FILES_PER_DAY     # the backlog becomes one micro-batch per day
ALERT = dict(sc.DEFAULT_ALERT)

SUFFIX = "_sample" if SAMPLE_MODE else "_full"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}{SUFFIX}"
TABLES = {"events": T("stream_events"), "index": T("stream_dyad_index"), "alerts": T("stream_alerts"),
          "batches": T("stream_batches")}
T_PROGRESS = T("stream_progress")
STREAM_ROOT = f"{VOLUME_ROOT}/stream"
STAGING = f"{STREAM_ROOT}/staging"                       # downloads, kept between runs (shared by both modes)
LANDING = f"{STREAM_ROOT}/landing{SUFFIX}"               # the folder the stream watches
CHECKPOINT = f"{STREAM_ROOT}/checkpoints/m5_stream{SUFFIX}"
EXPORT_DIR = f"{VOLUME_ROOT}/exports/member5"
print(f"SAMPLE_MODE={SAMPLE_MODE}  replay {REPLAY_START} .. {REPLAY_END} UTC  backlog {BACKLOG_DAYS} days  "
      f"reset={RESET}  tables end in '{SUFFIX}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Recency window N from Member 3
# MAGIC
# MAGIC The stream keeps only reports with `0 <= DATEADDED - SQLDATE <= N`, the same rule as the batch index. N comes
# MAGIC from Member 3's run parameters in this workspace, so the streamed index matches notebook 03's definition.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
T_M3_PARAMS = T("m3_run_params")
if spark.catalog.tableExists(T_M3_PARAMS):
    RECENCY_DAYS = int(spark.table(T_M3_PARAMS).select("recency_days").first()[0])
    n_source = f"from {T_M3_PARAMS}"
else:
    RECENCY_DAYS = sc.DEFAULT_RECENCY_DAYS
    n_source = f"DEFAULT: {T_M3_PARAMS} does not exist (run 03_dyad_tone_index first to use Member 3's N)"
print(f"recency window N = {RECENCY_DAYS} days ({n_source})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Download the 15-minute files into staging
# MAGIC
# MAGIC The download uses the same helper as notebook 01 (parallel, retried, skips files already there). GDELT sometimes
# MAGIC has no file for a 15-minute slot, so missing slots are listed rather than treated as an error.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
files = sc.v2_files(REPLAY_START, REPLAY_END)
t0 = time.time()
staged, missing = sc.stage_files(files, STAGING)
print(f"{len(files)} slots: {len(staged)} files staged "
      f"({sum(r['zip_bytes'] for r in staged) / 1e6:.0f} MB downloaded now, "
      f"{sum(r['csv_bytes'] for r in staged) / 1e6:.0f} MB unzipped), {len(missing)} missing, {time.time() - t0:.0f}s")
if missing:
    print("missing slots:", ", ".join(missing))
assert len(staged) >= 0.95 * len(files), "more than 5% of the slots are missing; check the network or the GDELT site"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Tables, and the stream definition
# MAGIC
# MAGIC **Exactly-once results from an at-least-once sink.** `foreachBatch` can run the same micro-batch twice after a
# MAGIC failure. Every write is therefore a `MERGE` that gives the same result when repeated:
# MAGIC - events are inserted only if their `event_id` is new;
# MAGIC - the index rows the batch touched are **recomputed** from the events table, not incremented;
# MAGIC - alerts and the batch log are keyed by dyad-day and by `batch_id`.
# MAGIC
# MAGIC `tests/test_stream_local.py` runs a batch twice and checks that no table changes.
# MAGIC
# MAGIC **Serverless detail.** On Spark Connect the batch function is pickled and run in a separate Python process. It
# MAGIC captures no `spark` and no DataFrame (it uses `batch_df.sparkSession`). The repo modules are pickled into the
# MAGIC function by value, so that process doesn't need the Git folder on its path.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (reset, table creation, stream definition). Reviewed and tested by Nick Kunde-Lenny.
if RESET:
    sc.drop_tables(spark, TABLES)
    spark.sql(f"DROP TABLE IF EXISTS {T_PROGRESS}")
    for path in (LANDING, CHECKPOINT):
        dbutils.fs.rm(path, recurse=True)
sc.create_tables(spark, TABLES)

cfg = sc.stream_config(TABLES, gc.load_cameo_lookups(), dc.load_lookups(), RECENCY_DAYS,
                       REPLAY_START[:10], REPLAY_END[:10], ALERT)
batch_fn = sc.make_batch_function(cfg)
print("pickled by value:", sc.ship_modules_by_value([gc, dc, sc]))


def run_stream():
    """One availableNow run: process every file in the landing folder that the checkpoint hasn't seen, then stop."""
    raw = (spark.readStream.options(**gc.V2_CSV_OPTIONS).option("maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
                .schema(gc.v2_raw_schema()).csv(LANDING))
    query = (gc.v2_to_shared(raw).writeStream.foreachBatch(batch_fn)
               .option("checkpointLocation", CHECKPOINT)
               .queryName(f"m5_stream{SUFFIX}")
               .trigger(availableNow=True).start())
    query.awaitTermination()
    return query

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Replay: backlog, then live ticks
# MAGIC
# MAGIC Each line is one run of the stream. The stream clock is the newest 15-minute slot it has processed, in GDELT
# MAGIC time (UTC). New alerts are printed as they are raised.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (tick loop and per-tick report). Reviewed and tested by Nick Kunde-Lenny.
ticks = sc.replay_ticks([r["name"] for r in staged], BACKLOG_DAYS * sc.FILES_PER_DAY, TICK_FILES)
progress, seen_alerts, backlog_batches = [], set(), 0
replay_t0 = time.time()
for i, tick in enumerate(ticks):
    sc.land_files(tick, STAGING, LANDING)
    t0 = time.time()
    q = run_stream()
    progress += sc.progress_rows(q, i)
    batches_now = spark.table(TABLES["batches"]).agg(F.max("batch_id"), F.max("stream_ts"), F.count("*")).first()
    if i == 0 and BACKLOG_DAYS:
        backlog_batches = batches_now[2]        # the chart colours these first batches as backlog
    new = [r for r in spark.table(TABLES["alerts"]).orderBy("z_score").collect() if r["alert_key"] not in seen_alerts]
    seen_alerts |= {r["alert_key"] for r in new}
    print(f"tick {i:2d} ({'backlog' if i == 0 and BACKLOG_DAYS else 'live'}): {len(tick):3d} files -> "
          f"{batches_now[2]} batches so far, stream clock {batches_now[1]}, run {time.time() - t0:5.1f}s, "
          f"{len(new)} new alert(s)")
    for r in new:
        print(f"    ALERT {r['dyad']} {r['event_date']}: tone {r['tone_day']:.2f} vs baseline {r['base_tone']:.2f} "
              f"({r['tone_change']:+.2f}, z {r['z_score']:.1f}), {r['n_events']} events today")
print(f"replay finished in {time.time() - replay_t0:.0f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · What the stream did
# MAGIC
# MAGIC The batch log is written by the stream itself, one row per micro-batch. `stream_progress` is Spark's own view of
# MAGIC the same batches, from `query.recentProgress`. The checks below must all be 0:
# MAGIC - no `event_id` twice;
# MAGIC - every index row equals a fresh recomputation from the events table;
# MAGIC - every rolling value equals a fresh run of Member 3's rolling SQL over the whole index;
# MAGIC - every alert points at an index row.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
progress_df = sc.progress_frame(spark, [p for p in progress if p["num_input_rows"]])
progress_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_PROGRESS)
progress_pd = progress_df.toPandas()
batches_pd = spark.table(TABLES["batches"]).orderBy("batch_id").toPandas()
display(batches_pd)

checks = sc.stream_checks(spark, TABLES)
print(checks)
assert all(v == 0 for v in checks.values()), f"consistency checks failed: {checks}"
assert batches_pd["files"].sum() == len(staged), "every staged file must be processed exactly once"
print(f"{len(batches_pd)} micro-batches, {batches_pd['input_rows'].sum():,} rows in, "
      f"{batches_pd['new_events'].sum():,} clean dyadic events kept, "
      f"median {batches_pd['seconds'].median():.1f}s per micro-batch")

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (chart call). Reviewed and tested by Nick Kunde-Lenny.
fig = pc.stream_batches_chart(batches_pd, backlog_batches=backlog_batches)
display(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Alerts
# MAGIC
# MAGIC One row per dyad and day. `first_stream_ts` is when the stream first raised it. The other values are as of the
# MAGIC last micro-batch that still found the drop. Country names come from the CAMEO lookup.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
names = spark.createDataFrame(sorted(dc.load_lookups()["countries"].items()), "code STRING, name STRING")
alerts_df = (spark.table(TABLES["alerts"])
             .join(F.broadcast(names.select(F.col("code").alias("country_a"), F.col("name").alias("name_a"))),
                   "country_a", "left")
             .join(F.broadcast(names.select(F.col("code").alias("country_b"), F.col("name").alias("name_b"))),
                   "country_b", "left")
             .select("dyad", "name_a", "name_b", "event_date", "tone_day", "base_tone", "tone_change", "z_score",
                     "n_events", "sum_mentions", "material_conflict_events", "base_days", "first_stream_ts",
                     "last_stream_ts")
             .orderBy("z_score"))
alerts_pd = alerts_df.toPandas()
display(alerts_pd)
print(f"{len(alerts_pd)} alerts")

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (chart call). Reviewed and tested by Nick Kunde-Lenny.
index_pd = spark.table(TABLES["index"]).select("dyad", "event_date", "tone_wmean_day", "n_events").toPandas()
if len(alerts_pd):
    display(pc.alert_curves_chart(index_pd, alerts_pd, top=3, baseline_days=ALERT["baseline_days"]))
else:
    print("no alerts in this replay: no chart")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Export for the report
# MAGIC
# MAGIC The alerts, the batch log and the progress metrics are written as CSV to **Catalog → workspace → gdelt → raw →
# MAGIC exports/member5**.

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
import os
os.makedirs(EXPORT_DIR, exist_ok=True)
for name, frame in {"stream_alerts": alerts_pd, "stream_batches": batches_pd, "stream_progress": progress_pd}.items():
    path = f"{EXPORT_DIR}/{name}{SUFFIX}.csv"
    frame.to_csv(path, index=False)
    print(f"exported {path} ({len(frame)} rows)")
