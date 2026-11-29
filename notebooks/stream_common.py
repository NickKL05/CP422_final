"""Helpers for the streaming alerts job (notebooks/07_streaming_alerts).

Owner: Andrew Lin. The job replays GDELT 2.0 15-minute files through a landing folder with
Structured Streaming, keeps the dyad tone index up to date, and raises an alert when a dyad's tone drops sharply.

This module has no Databricks-only APIs (dbutils, display), like gdelt_common.py and dyad_common.py, so
tests/test_stream_local.py can run the same functions on a local Spark with Delta.

One micro-batch (process_micro_batch). Every write is an idempotent MERGE:
  1. Dhairya Patel's cleaning: gdelt_common.to_typed -> tag_drop_rule -> clean_rows, keeping the per-rule drop counts.
  2. Neel Patel's dyad rules: dyad_common.typed_events -> flag_events -> eligible_events. These give the sorted dyad
     key, the sub-state remap and the recency filter 0 <= DATEADDED - SQLDATE <= N.
  3. The batch's events are MERGEd into the events table on event_id, insert only. A GLOBALEVENTID that an earlier
     file already reported is never counted twice, and a retried batch inserts nothing.
  4. The dyad-days the batch touched are recomputed from the events table (dyad_common.build_dyad_day). The 7-day
     rolling tone is then recomputed for those dyads with dyad_common.ROLLING_SQL, the same definition as notebook 03.
     The rows are MERGEd into the index on row_key = dyad#yyyyMMdd, the same key as the HBase table.
  5. The alert rule (ALERT_SQL) runs on the stream's current day, and its rows are MERGEd into the alerts table.
  6. One row per batch goes into the batch log.
foreachBatch is at-least-once: after a failure, Spark can run the same batch_id again. That is why the index is
recomputed from the events table rather than adding the batch's sums onto it.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this module (15-minute file listing and staging, replay
ticks, the micro-batch pipeline with idempotent MERGEs, the alert rule and its Python reference version, consistency
checks). Reviewed and tested by Andrew Lin.
"""
import datetime as dt
import json
import os
import shutil
import time

# Module-level imports on purpose: see ship_modules_by_value().
import dyad_common as dc
import gdelt_common as gc

V2_BASE = "https://data.gdeltproject.org/gdeltv2/"
SLOT = dt.timedelta(minutes=15)
FILES_PER_DAY = 96

# Used only when Neel Patel's m3_run_params table is missing in this workspace (notebook 07 says so in its output).
DEFAULT_RECENCY_DAYS = 2

# Alert rule (ALERT_SQL). A dyad's tone on the stream's current day is compared with its own baseline, the
# mentions-weighted tone of the previous baseline_days days. An alert needs all of the following:
#   * enough news today: n_events >= min_events and mentions >= min_mentions. A tone measured on two articles is noise;
#   * enough baseline: >= min_base_days active days and >= min_base_mentions mentions in the baseline window;
#   * a large drop: today minus baseline <= -min_drop tone points;
#   * a drop that is unusual for this dyad: z = drop / max(std of its daily tones, std_floor) <= -min_z. The floor
#     keeps a dyad with 2 or 3 near-identical baseline days from alerting on a small change.
DEFAULT_ALERT = {"baseline_days": 7, "min_events": 5, "min_mentions": 30, "min_base_days": 2,
                 "min_base_mentions": 50, "min_drop": 2.0, "min_z": 2.0, "std_floor": 1.0}

EVENT_COLUMNS = ["event_id", "dyad", "country_a", "country_b", "actor1_state", "actor2_state", "event_date",
                 "added_date", "lag_days", "event_root_code", "quad_class", "goldstein", "num_mentions", "avg_tone",
                 "is_root"]
DAY_COLUMNS = ["dyad", "country_a", "country_b", "event_date", "n_events", "sum_mentions", "sum_tone_x_mentions",
               "material_conflict_events", "day_num"]
INDEX_COLUMNS = ["row_key", "dyad", "country_a", "country_b", "event_date", "n_events", "sum_mentions",
                 "sum_tone_x_mentions", "material_conflict_events", "tone_wmean_day", "tone_rolling7_wmean",
                 "events_rolling7", "mentions_rolling7", "material_conflict_rolling7", "active_days_rolling7",
                 "last_batch_id", "last_stream_ts", "updated_at"]
LOG_FIELDS = ["batch_id", "stream_ts", "files", "input_rows", "clean_rows", "dropped_json", "new_events",
              "dyad_days_touched", "index_rows_written", "alerts", "seconds"]
LOG_SCHEMA = ("batch_id BIGINT, stream_ts TIMESTAMP, files BIGINT, input_rows BIGINT, clean_rows BIGINT, "
              "dropped_json STRING, new_events BIGINT, dyad_days_touched BIGINT, index_rows_written BIGINT, "
              "alerts BIGINT, seconds DOUBLE")

TABLE_DDL = {
    "events": """event_id STRING, dyad STRING, country_a STRING, country_b STRING, actor1_state STRING,
        actor2_state STRING, event_date DATE, added_date DATE, lag_days INT, event_root_code STRING, quad_class INT,
        goldstein DOUBLE, num_mentions INT, avg_tone DOUBLE, is_root INT, batch_id BIGINT, stream_ts TIMESTAMP""",
    "index": """row_key STRING, dyad STRING, country_a STRING, country_b STRING, event_date DATE, n_events BIGINT,
        sum_mentions DOUBLE, sum_tone_x_mentions DOUBLE, material_conflict_events BIGINT, tone_wmean_day DOUBLE,
        tone_rolling7_wmean DOUBLE, events_rolling7 BIGINT, mentions_rolling7 DOUBLE, material_conflict_rolling7 BIGINT,
        active_days_rolling7 BIGINT, last_batch_id BIGINT, last_stream_ts TIMESTAMP, updated_at TIMESTAMP""",
    "alerts": """alert_key STRING, dyad STRING, country_a STRING, country_b STRING, event_date DATE, tone_day DOUBLE,
        base_tone DOUBLE, tone_change DOUBLE, z_score DOUBLE, base_std DOUBLE, base_days BIGINT, base_mentions DOUBLE,
        n_events BIGINT, sum_mentions DOUBLE, material_conflict_events BIGINT, tone_rolling7_wmean DOUBLE,
        first_batch_id BIGINT, first_stream_ts TIMESTAMP, last_batch_id BIGINT, last_stream_ts TIMESTAMP,
        raised_at TIMESTAMP""",
    "batches": """batch_id BIGINT, stream_ts TIMESTAMP, files BIGINT, input_rows BIGINT, clean_rows BIGINT,
        dropped_json STRING, new_events BIGINT, dyad_days_touched BIGINT, index_rows_written BIGINT, alerts BIGINT,
        seconds DOUBLE, processed_at TIMESTAMP""",
}


# --- files: list, stage, replay ---------------------------------------------------------------------------------
def _ts(x):
    return x if isinstance(x, dt.datetime) else dt.datetime.fromisoformat(str(x))


def v2_files(start, end):
    """Every GDELT 2.0 15-minute export file from start to end inclusive (UTC, on the 15-minute grid).

    Returns dicts {ts, name, url} in the shape gdelt_common.download_and_extract takes. There is no MD5:
    GDELT 2.0 only publishes MD5s in its master file list, which is over 100 MB. The ZIP's own CRC is still
    checked when the file is unpacked.
    """
    s, e = _ts(start), _ts(end)
    for t in (s, e):
        if t.minute % 15 or t.second or t.microsecond:
            raise ValueError(f"{t} is not on the 15-minute grid")
    if s > e:
        raise ValueError(f"start {s} is after end {e}")
    out, t = [], s
    while t <= e:
        name = f"{t:%Y%m%d%H%M%S}.export.CSV.zip"
        out.append({"ts": t, "name": name, "url": V2_BASE + name})
        t += SLOT
    return out


class VolumeAccessLost(RuntimeError):
    """Raised by stage_files when so many volume writes fail that the session has likely lost volume access."""


def stage_files(files, staging_dir, threads=4, download=None):
    """Download and unzip the 15-minute files into staging_dir, in parallel.

    Uses gdelt_common.download_and_extract, which skips files that are already there. GDELT sometimes has no file
    for a slot (HTTP 404). Those names go into `missing` instead of failing the run.
    Returns (results sorted by CSV name, missing ZIP names).
    """
    import time
    import urllib.error
    from concurrent.futures import ThreadPoolExecutor
    download = download or gc.download_and_extract

    # Writes to a Unity Catalog volume sometimes fail on serverless (for example "OSError: [Errno 126] Required key
    # not available"), and a failed write can leave a broken file behind that fails every later attempt. So the
    # broken file is removed before each retry, and a file that still can't be written is listed as missing (like a
    # slot GDELT never published) instead of stopping the run; the notebook allows up to 5% missing slots.
    # AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this retry. Reviewed and tested by Nick Kunde-Lenny.
    def remove_broken(f):
        csv_path = os.path.join(staging_dir, f["name"][:-4])
        for path in (csv_path, csv_path + ".part"):
            try:
                os.remove(path)
            except OSError:
                pass

    # If the session loses its volume credentials, every write fails. Retrying can't fix that, so once more than
    # 5% of the files have failed (the notebook's limit anyway) the run stops with what to do.
    lost = VolumeAccessLost(
        f"writes to {staging_dir} keep failing, so this session has probably lost access to the volume. Detach and "
        f"reattach the compute (or Restart Python), then run this cell again: files already staged are skipped.")
    failed = []
    max_failed = max(1, int(0.05 * len(files)))

    def one(f, attempts=4):
        for attempt in range(1, attempts + 1):
            if len(failed) > max_failed:
                raise lost
            try:
                return download(f, staging_dir), None
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    return None, f["name"]
                raise
            except OSError as exc:
                remove_broken(f)
                if attempt == attempts:
                    failed.append(f["name"])
                    print(f"could not write {f['name']} to the volume after {attempts} tries ({exc}); "
                          f"counted as missing")
                    return None, f["name"]
                time.sleep(3 * attempt)

    with ThreadPoolExecutor(threads) as pool:
        pairs = list(pool.map(one, files))
    return (sorted((r for r, _ in pairs if r), key=lambda r: r["name"]),
            sorted(m for _, m in pairs if m))


def replay_ticks(csv_names, backlog_files, tick_files):
    """Split the staged file names, oldest first, into ticks.

    Tick 0 is the backlog the stream catches up on; maxFilesPerTrigger turns it into several micro-batches.
    Every later tick holds tick_files files, the data that arrives between two runs of the stream.
    """
    names = sorted(csv_names)
    ticks = [names[:backlog_files]] if backlog_files > 0 else []
    ticks += [names[i:i + tick_files] for i in range(max(backlog_files, 0), len(names), tick_files)]
    return [t for t in ticks if t]


def land_files(names, staging_dir, landing_dir):
    """Copy one tick's files into the landing folder, oldest first and one at a time, and return the bytes copied.

    Copying in order makes the modification times follow the file order, and the file source picks the oldest
    files first. No query runs while files are copied (each tick is one availableNow run), so the stream never
    reads a half-copied file.
    """
    import time
    os.makedirs(landing_dir, exist_ok=True)
    total = 0
    for n in sorted(names):
        src = os.path.join(staging_dir, n)
        for attempt in range(1, 5):        # volume writes can fail for a moment on serverless (see stage_files)
            try:
                shutil.copyfile(src, os.path.join(landing_dir, n))
                break
            except OSError:
                if attempt == 4:
                    raise
                time.sleep(3 * attempt)
        try:
            total += os.stat(src).st_size  # only reported, so a stat glitch must not stop the run
        except OSError:
            pass
    return total


# --- tables -----------------------------------------------------------------------------------------------------
def create_tables(spark, tables):
    """CREATE TABLE IF NOT EXISTS for the events, index, alerts and batch-log tables. tables: {key: table name}."""
    for key, ddl in TABLE_DDL.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {tables[key]} ({ddl}) USING DELTA")


def drop_tables(spark, tables):
    for name in tables.values():
        spark.sql(f"DROP TABLE IF EXISTS {name}")


# --- the micro-batch --------------------------------------------------------------------------------------------
def stream_config(tables, lookups_m2, lookups_m3, recency_days, first_day, last_day, alert=None, view_prefix="m5"):
    """Everything process_micro_batch needs, as plain picklable values: no SparkSession and no DataFrames.

    The batch function is pickled and run where the stream runs. On serverless (Spark Connect) that is a separate
    Python process, so it must not capture the notebook's `spark`.
    lookups_m2 = gdelt_common.load_cameo_lookups(); lookups_m3 = dyad_common.load_lookups().
    first_day/last_day bound SQLDATE. Days before the replay starts only have late reports, so they are left out.
    """
    a = dict(DEFAULT_ALERT)
    a.update(alert or {})
    return {"tables": dict(tables), "lookups_m2": lookups_m2, "lookups_m3": lookups_m3,
            "recency_days": int(recency_days), "first_day": str(first_day), "last_day": str(last_day),
            "alert": a, "view_prefix": view_prefix}


def make_batch_function(cfg):
    """The function to pass to writeStream.foreachBatch."""
    def process(batch_df, batch_id):
        process_micro_batch(batch_df, batch_id, cfg)
    return process


def ship_modules_by_value(modules):
    """Pickle these modules' code into the foreachBatch function instead of referencing them by name.

    By default cloudpickle stores a function from an importable module as "module.name", so the process that runs
    the batch has to import the module itself. On serverless that process may not have the Git folder on its path.
    Pickling by value removes that dependency. Locally (classic PySpark), the function runs in the driver process
    and this makes no difference. Returns the names of the modules it registered.
    """
    done = []
    for mod_name in ("pyspark.cloudpickle", "cloudpickle"):
        try:
            cp = __import__(mod_name, fromlist=["register_pickle_by_value"])
        except ImportError:
            continue
        for m in modules:
            try:
                cp.register_pickle_by_value(m)
                done.append(f"{mod_name}:{m.__name__}")
            except Exception:
                pass
    return done


def _merge_metric(result_df, name):
    """A row count from the one-row DataFrame that MERGE returns (num_inserted_rows, num_affected_rows, ...)."""
    try:
        row = result_df.first()
        d = row.asDict() if row is not None else {}
        return int(d[name]) if d.get(name) is not None else None
    except Exception:
        return None


ALERT_SQL = """
WITH cur AS (
  SELECT * FROM {view} WHERE event_date = DATE'{day}'
),
base AS (
  SELECT dyad,
         SUM(sum_tone_x_mentions) / NULLIF(SUM(sum_mentions), 0) AS base_tone,
         STDDEV_POP(tone_wmean_day)                              AS base_std,
         COUNT(*)                                                AS base_days,
         SUM(sum_mentions)                                       AS base_mentions
  FROM {view}
  WHERE event_date BETWEEN date_sub(DATE'{day}', {baseline_days}) AND date_sub(DATE'{day}', 1)
  GROUP BY dyad
)
SELECT c.row_key AS alert_key, c.dyad, c.country_a, c.country_b, c.event_date,
       c.tone_wmean_day                                                                   AS tone_day,
       b.base_tone,
       c.tone_wmean_day - b.base_tone                                                     AS tone_change,
       (c.tone_wmean_day - b.base_tone) / GREATEST(COALESCE(b.base_std, 0.0), {std_floor}) AS z_score,
       b.base_std, b.base_days, b.base_mentions,
       c.n_events, c.sum_mentions, c.material_conflict_events, c.tone_rolling7_wmean
FROM cur c JOIN base b ON c.dyad = b.dyad
WHERE c.n_events >= {min_events}
  AND c.sum_mentions >= {min_mentions}
  AND b.base_days >= {min_base_days}
  AND b.base_mentions >= {min_base_mentions}
  AND c.tone_wmean_day - b.base_tone <= -{min_drop}
  AND (c.tone_wmean_day - b.base_tone) / GREATEST(COALESCE(b.base_std, 0.0), {std_floor}) <= -{min_z}
"""

ALERT_MERGE_SQL = """
MERGE INTO {target} t USING {source} s ON t.alert_key = s.alert_key
WHEN MATCHED AND s.last_batch_id > t.last_batch_id THEN UPDATE SET
  t.tone_day = s.tone_day, t.base_tone = s.base_tone, t.tone_change = s.tone_change, t.z_score = s.z_score,
  t.base_std = s.base_std, t.base_days = s.base_days, t.base_mentions = s.base_mentions, t.n_events = s.n_events,
  t.sum_mentions = s.sum_mentions, t.material_conflict_events = s.material_conflict_events,
  t.tone_rolling7_wmean = s.tone_rolling7_wmean, t.last_batch_id = s.last_batch_id, t.last_stream_ts = s.last_stream_ts
WHEN NOT MATCHED THEN INSERT *
"""


def alert_reference(day_rows, day, alert=None):
    """Plain-Python version of ALERT_SQL, used by the local test to check the SQL.

    day_rows holds dicts with dyad, event_date (date), n_events, sum_mentions, sum_tone_x_mentions, and
    tone_wmean_day. Returns {dyad: (tone_change, z_score)} for the dyads that would alert on `day`.
    """
    a = dict(DEFAULT_ALERT)
    a.update(alert or {})
    day = day if isinstance(day, dt.date) else dt.date.fromisoformat(str(day))
    lo = day - dt.timedelta(days=a["baseline_days"])
    out = {}
    for dyad in {r["dyad"] for r in day_rows}:
        cur = [r for r in day_rows if r["dyad"] == dyad and r["event_date"] == day]
        base = [r for r in day_rows if r["dyad"] == dyad and lo <= r["event_date"] < day]
        if not cur or not base:
            continue
        c = cur[0]
        base_m = sum(r["sum_mentions"] for r in base)
        if base_m == 0:
            continue
        base_tone = sum(r["sum_tone_x_mentions"] for r in base) / base_m
        tones = [r["tone_wmean_day"] for r in base]
        mean = sum(tones) / len(tones)
        std = (sum((t - mean) ** 2 for t in tones) / len(tones)) ** 0.5
        change = c["tone_wmean_day"] - base_tone
        z = change / max(std, a["std_floor"])
        if (c["n_events"] >= a["min_events"] and c["sum_mentions"] >= a["min_mentions"]
                and len(base) >= a["min_base_days"] and base_m >= a["min_base_mentions"]
                and change <= -a["min_drop"] and z <= -a["min_z"]):
            out[dyad] = (change, z)
    return out


def process_micro_batch(batch_df, batch_id, cfg):
    """Clean one micro-batch, update the index and the alerts, and log the batch. Safe to run twice for one batch_id.

    batch_df is the gdelt_common.v2_to_shared() shape: the 58 shared columns as strings plus dateadded_ts,
    source_file, ingest_ts, file_year and file_month. Returns the batch-log values as a dict.
    """
    from pyspark.sql import functions as F

    t0 = time.time()
    spark = batch_df.sparkSession            # never the notebook's session: see stream_config()
    T, v, a = cfg["tables"], cfg["view_prefix"], cfg["alert"]

    # 1. Dhairya Patel's cleaning. One aggregation gives the batch size, the per-rule drops, its files and its clock.
    tagged = gc.tag_drop_rule(gc.to_typed(batch_df), cfg["lookups_m2"])
    groups = (tagged.groupBy(F.col(gc.DROP_RULE_COL).alias("rule"))
                    .agg(F.count(F.lit(1)).alias("rows"), F.max("dateadded_ts").alias("max_ts"),
                         F.collect_set("source_file").alias("files"))
                    .collect())
    input_rows = sum(r["rows"] for r in groups)
    clean_n = sum(r["rows"] for r in groups if r["rule"] is None)
    dropped = {r["rule"]: int(r["rows"]) for r in groups if r["rule"] is not None}
    files = sorted({f for r in groups for f in (r["files"] or [])})
    stamps = [r["max_ts"] for r in groups if r["max_ts"] is not None]
    stream_ts = max(stamps) if stamps else None   # the stream's clock: newest 15-minute slot in this batch

    new_events = touched_n = index_rows = alerts_n = 0
    if clean_n and stream_ts is not None:
        # 2. Neel Patel's dyad rules on the clean rows, then 3. insert-only MERGE on event_id.
        lk3 = cfg["lookups_m3"]
        eventcodes = spark.createDataFrame(sorted(lk3["eventcodes"].items()), "code STRING, description STRING")
        flagged = dc.flag_events(dc.typed_events(gc.clean_rows(tagged)), lk3, spark)
        events = (dc.eligible_events(flagged, eventcodes, cfg["recency_days"], cfg["first_day"], cfg["last_day"])
                    .select(*EVENT_COLUMNS)
                    .withColumn("batch_id", F.lit(batch_id).cast("bigint"))
                    .withColumn("stream_ts", F.lit(stream_ts).cast("timestamp")))
        events.createOrReplaceTempView(f"{v}_batch_events")
        spark.sql(f"MERGE INTO {T['events']} t USING {v}_batch_events s ON t.event_id = s.event_id "
                  f"WHEN NOT MATCHED THEN INSERT *")

        # 4. Recompute the touched dyad-days from the events table, and the rolling window of the touched dyads.
        # "This batch's events" are the rows it inserted (batch_id = this batch), counted from the table rather
        # than from the MERGE metrics, so a retried batch reports the same numbers as its first run.
        ev = spark.table(T["events"])
        mine = ev.where(F.col("batch_id") == batch_id)
        counts = mine.agg(F.count(F.lit(1)).alias("n"), F.countDistinct("dyad", "event_date").alias("k")).first()
        new_events, touched_n = int(counts["n"]), int(counts["k"])
        touched = mine.select("dyad", "event_date").distinct()
        if touched_n:
            day_new = dc.build_dyad_day(ev.join(touched, ["dyad", "event_date"], "left_semi")).select(*DAY_COLUMNS)
            day_old = (spark.table(T["index"])
                       .join(touched.select("dyad").distinct(), "dyad", "left_semi")
                       .join(touched, ["dyad", "event_date"], "left_anti")
                       .withColumn("day_num", F.datediff("event_date", F.lit("1970-01-01")))
                       .select(*DAY_COLUMNS))
            days = day_new.unionByName(day_old)
            days.createOrReplaceTempView(f"{v}_days")
            first_touched = touched.groupBy("dyad").agg(F.min("event_date").alias("first_touched"))
            updates = (spark.sql(dc.ROLLING_SQL.format(view=f"{v}_days"))
                       .join(days.select("dyad", "event_date", "sum_mentions", "sum_tone_x_mentions"),
                             ["dyad", "event_date"])
                       .join(first_touched, "dyad")
                       # Earlier days keep their rolling values; only the touched days and the days after them change.
                       .where(F.col("event_date") >= F.col("first_touched"))
                       .withColumn("last_batch_id", F.lit(batch_id).cast("bigint"))
                       .withColumn("last_stream_ts", F.lit(stream_ts).cast("timestamp"))
                       .withColumn("updated_at", F.current_timestamp())
                       .select(*INDEX_COLUMNS))
            updates.createOrReplaceTempView(f"{v}_index_updates")
            merged = spark.sql(f"MERGE INTO {T['index']} t USING {v}_index_updates s ON t.row_key = s.row_key "
                               f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
            index_rows = _merge_metric(merged, "num_affected_rows")

            # 5. Alerts on the stream's current day, for the dyads this batch touched.
            (spark.table(T["index"]).join(touched.select("dyad").distinct(), "dyad", "left_semi")
                  .createOrReplaceTempView(f"{v}_index_touched"))
            alerts = (spark.sql(ALERT_SQL.format(view=f"{v}_index_touched", day=stream_ts.date().isoformat(), **a))
                      .withColumn("first_batch_id", F.lit(batch_id).cast("bigint"))
                      .withColumn("first_stream_ts", F.lit(stream_ts).cast("timestamp"))
                      .withColumn("last_batch_id", F.lit(batch_id).cast("bigint"))
                      .withColumn("last_stream_ts", F.lit(stream_ts).cast("timestamp"))
                      .withColumn("raised_at", F.current_timestamp()))
            alerts.createOrReplaceTempView(f"{v}_new_alerts")
            alerts_n = alerts.count()
            if alerts_n:
                spark.sql(ALERT_MERGE_SQL.format(target=T["alerts"], source=f"{v}_new_alerts"))

    # 6. Batch log, MERGEd on batch_id so a retried batch overwrites its own row.
    log = {"batch_id": int(batch_id), "stream_ts": stream_ts, "files": len(files), "input_rows": int(input_rows),
           "clean_rows": int(clean_n), "dropped_json": json.dumps(dropped, sort_keys=True),
           "new_events": new_events, "dyad_days_touched": int(touched_n), "index_rows_written": index_rows,
           "alerts": int(alerts_n), "seconds": round(time.time() - t0, 2)}
    (spark.createDataFrame([tuple(log[k] for k in LOG_FIELDS)], LOG_SCHEMA)
          .withColumn("processed_at", F.current_timestamp())
          .createOrReplaceTempView(f"{v}_batch_log"))
    spark.sql(f"MERGE INTO {T['batches']} t USING {v}_batch_log s ON t.batch_id = s.batch_id "
              f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    return log


# --- after the replay -------------------------------------------------------------------------------------------
PROGRESS_FIELDS = ["tick", "batch_id", "timestamp", "num_input_rows", "input_rows_per_second",
                   "processed_rows_per_second", "trigger_ms", "add_batch_ms", "latest_offset_ms", "query_planning_ms",
                   "wal_commit_ms"]
# Explicit types: Spark leaves a rate out of the progress JSON when it is not a number (the first batch of every
# availableNow run has no input rate), so a column can be all None, and a pandas round trip could not type it.
PROGRESS_SCHEMA = ("tick INT, batch_id BIGINT, timestamp STRING, num_input_rows BIGINT, input_rows_per_second DOUBLE, "
                   "processed_rows_per_second DOUBLE, trigger_ms BIGINT, add_batch_ms BIGINT, latest_offset_ms BIGINT, "
                   "query_planning_ms BIGINT, wal_commit_ms BIGINT")


def progress_frame(spark, rows):
    """The progress rows as a typed DataFrame (PROGRESS_SCHEMA)."""
    return spark.createDataFrame([tuple(r[k] for k in PROGRESS_FIELDS) for r in rows], PROGRESS_SCHEMA)


def progress_rows(query, tick):
    """One dict per micro-batch from query.recentProgress, with PROGRESS_FIELDS typed as in PROGRESS_SCHEMA. Handles
    both the classic PySpark dicts and the progress objects that newer Spark Connect clients return."""
    def as_int(x):
        return None if x is None else int(x)

    def as_float(x):
        return None if x is None else float(x)

    out = []
    for p in query.recentProgress:
        if isinstance(p, dict):
            d = p
        elif hasattr(p, "json"):
            d = json.loads(p.json)
        else:
            d = dict(p)
        dur = d.get("durationMs") or {}
        out.append({"tick": int(tick), "batch_id": as_int(d.get("batchId")), "timestamp": d.get("timestamp"),
                    "num_input_rows": as_int(d.get("numInputRows")),
                    "input_rows_per_second": as_float(d.get("inputRowsPerSecond")),
                    "processed_rows_per_second": as_float(d.get("processedRowsPerSecond")),
                    "trigger_ms": as_int(dur.get("triggerExecution")), "add_batch_ms": as_int(dur.get("addBatch")),
                    "latest_offset_ms": as_int(dur.get("latestOffset")),
                    "query_planning_ms": as_int(dur.get("queryPlanning")),
                    "wal_commit_ms": as_int(dur.get("walCommit"))})
    return out


def stream_checks(spark, tables, tol=1e-6):
    """Consistency checks after a replay. Every value should be 0.

    duplicate_event_ids  event_ids that appear more than once in the events table
    index_sum_mismatch   index rows whose daily sums differ from a fresh build_dyad_day over the events table,
                         plus dyad-days that exist in only one of the two
    rolling_mismatch     index rows whose 7-day values differ from a fresh ROLLING_SQL over the whole index
    alerts_without_index alert keys with no index row
    """
    from pyspark.sql import functions as F
    ev, idx = spark.table(tables["events"]), spark.table(tables["index"])
    dup = ev.groupBy("event_id").count().where("count > 1").count()

    fresh = (dc.build_dyad_day(ev).select("dyad", "event_date", "n_events", "sum_mentions", "sum_tone_x_mentions",
                                          "material_conflict_events"))
    j = fresh.alias("f").join(idx.alias("i"), ["dyad", "event_date"], "full_outer")
    sum_bad = j.where(
        F.col("f.n_events").isNull() | F.col("i.n_events").isNull()
        | (F.col("f.n_events") != F.col("i.n_events"))
        | (F.col("f.material_conflict_events") != F.col("i.material_conflict_events"))
        | (F.abs(F.col("f.sum_mentions") - F.col("i.sum_mentions")) > tol)
        | (F.abs(F.col("f.sum_tone_x_mentions") - F.col("i.sum_tone_x_mentions")) > tol)).count()

    idx.withColumn("day_num", F.datediff("event_date", F.lit("1970-01-01"))).createOrReplaceTempView("m5_check_days")
    rolled = spark.sql(dc.ROLLING_SQL.format(view="m5_check_days")).select(
        "row_key", F.col("tone_rolling7_wmean").alias("r_tone"), F.col("events_rolling7").alias("r_events"),
        F.col("active_days_rolling7").alias("r_days"))
    roll_bad = (idx.join(rolled, "row_key", "full_outer")
                   .where((F.col("r_tone").isNull() != F.col("tone_rolling7_wmean").isNull())
                          | (F.abs(F.col("r_tone") - F.col("tone_rolling7_wmean")) > tol)
                          | (F.col("r_events") != F.col("events_rolling7"))
                          | (F.col("r_days") != F.col("active_days_rolling7"))).count())

    orphan = spark.table(tables["alerts"]).join(idx, F.col("alert_key") == F.col("row_key"), "left_anti").count()
    return {"duplicate_event_ids": dup, "index_sum_mismatch": sum_bad, "rolling_mismatch": roll_bad,
            "alerts_without_index": orphan}
