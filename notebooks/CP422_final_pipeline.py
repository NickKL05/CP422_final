# Databricks notebook source
# MAGIC %md
# MAGIC # CP422 final project: conflict and tone between countries in GDELT (one-notebook pipeline)
# MAGIC
# MAGIC **Team:** Nick Kunde-Lenny (platform, Hadoop cluster, ingestion), Dhairya Patel (schema, cleaning, Pig, MapReduce),
# MAGIC Neel Patel (dyad tone index, actor network, skew), Romin Gandhi (escalation model), Andrew Lin (streaming, HBase
# MAGIC serving, benchmarks, maps).
# MAGIC
# MAGIC This notebook runs the whole pipeline with **Run All** on Databricks (Free Edition, serverless compute). Each part
# MAGIC starts with a heading naming its owner; the same parts also exist as separate notebooks `00`-`09` in `notebooks/`.
# MAGIC
# MAGIC | Part | What it does | Main outputs (`workspace.gdelt`, suffix `_sample` / `_full`) |
# MAGIC | --- | --- | --- |
# MAGIC | 00 | Settings: catalog, schema, volume, date ranges, `SAMPLE_MODE` | none |
# MAGIC | 01 | Download GDELT 1.0 daily files into a Delta bronze table | `events_bronze`, `load_log` |
# MAGIC | 02 | Typed schema, cleaning rules, data-quality audit; shows the Hadoop (Pig, MapReduce) results | `events_clean`, `clean_audit` |
# MAGIC | 03 | Dyads, daily and rolling 7-day tone index, weekly features | `m3_dyad_events`, `dyad_daily_index`, `dyad_weekly_features` |
# MAGIC | 04 | Actor network: degree, strength, PageRank | `actor_edges`, `actor_centrality` |
# MAGIC | 05 | Data skew and salting, before and after | `m3_skew_results` |
# MAGIC | 06 | Escalation model (Spark ML, cross-validated), lead-lag, backtest, learning curve | `m4_*` |
# MAGIC | 07 | Structured Streaming replay of GDELT 2.0 15-minute files, tone alerts | `stream_*` |
# MAGIC | 08 | Benchmarks (data size, partitions, CSV vs Parquet) and the cluster's performance charts | `m5_bench_*` |
# MAGIC | 09 | World maps of tone and conflict by country | `m5_country_map` |
# MAGIC
# MAGIC **How to run.** Open this notebook from the repo's Databricks Git folder (it imports the modules in `notebooks/`
# MAGIC and reads `lookups/` and `hadoop/output/`), attach serverless compute, keep `sample_mode = true` and press Run All.
# MAGIC The Hadoop parts (HDFS, MapReduce, Pig, HBase, scaling study) ran on the team's local Docker cluster; their
# MAGIC scripts are in `hadoop/` and their captured results in `hadoop/output/`, displayed by parts 02 and 08.
# MAGIC
# MAGIC **Generative AI.** Claude Code (Claude Opus 5.5, Anthropic) helped write the code. Every code cell and source file
# MAGIC carries an "AI citation" comment saying what it drafted and who reviewed and tested it
# MAGIC (`python tools/check_ai_citations.py` lists any block without one).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# One sample_mode widget for the whole pipeline. Every part's own widgets are declared with _dropdown(), which keeps a
# widget that already exists, so Run All works the same the first time and on every re-run.
dbutils.widgets.dropdown("sample_mode", "true", ["true", "false"], "SAMPLE_MODE")


def _dropdown(name, default, choices, label):
    """dbutils.widgets.dropdown, unless a widget with this name already exists."""
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.dropdown(name, default, choices, label)
# COMMAND ----------
# MAGIC %md
# MAGIC # 00 · Shared configuration (Nick Kunde-Lenny)
# MAGIC Every other notebook starts with two cells: one that declares the `sample_mode` widget, then `%run ./00_config`
# MAGIC (copy the first two code cells of `01_load_gdelt`). This notebook holds the names, date ranges and the `SAMPLE_MODE` flag,
# MAGIC so that Run All on fresh compute only touches the small sample.
# MAGIC
# MAGIC | Mode | Date range (file dates) | Used for |
# MAGIC | --- | --- | --- |
# MAGIC | `SAMPLE_MODE = true` (default) | 2026-10-01 to 2026-10-31 | Development, the end-to-end Run All check, and the same month as the local Hadoop sample |
# MAGIC | `SAMPLE_MODE = false` | `FULL_START` to `FULL_END` | Full-data runs (finish by Nov 27, spread across accounts) |
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this config cell (widget, names, date ranges).
# Reviewed and tested by Nick Kunde-Lenny.
import os, sys

# Databricks Git folders put the notebook's folder on sys.path, so gdelt_common.py imports directly.
# The fallback covers the case where the notebooks were imported without the repo.
try:
    _nb_dir = os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
    _ws_dir = "/Workspace" + _nb_dir
    if os.path.isdir(_ws_dir) and _ws_dir not in sys.path:
        sys.path.insert(0, _ws_dir)
except Exception:
    pass

# The calling notebook declares the "sample_mode" widget in a cell before its %run, because a widget
# created here doesn't show in the caller's parameter bar. If the caller forgot, default to sample mode.
try:
    SAMPLE_MODE = dbutils.widgets.get("sample_mode") == "true"
except Exception:
    SAMPLE_MODE = True
    print("note: no 'sample_mode' widget in the calling notebook; defaulting to SAMPLE_MODE=True")

# Unity Catalog locations (Free Edition gives every account the "workspace" catalog).
CATALOG = "workspace"
SCHEMA = "gdelt"
VOLUME = "raw"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# Tables
EVENTS_BRONZE = f"{CATALOG}.{SCHEMA}.events_bronze"   # raw GDELT rows as strings, partitioned by file_year/file_month (Nick Kunde-Lenny)
EVENTS_CLEAN = f"{CATALOG}.{SCHEMA}.events_clean"     # typed and cleaned events from the cleaning step (Dhairya Patel)
LOAD_LOG = f"{CATALOG}.{SCHEMA}.load_log"             # one row per loaded month: files, rows, seconds (Nick Kunde-Lenny)

# Date ranges (GDELT file dates = DATEADDED)
SAMPLE_START, SAMPLE_END = "2026-10-01", "2026-10-31"
FULL_START, FULL_END = "2025-11-01", "2026-10-31"     # one year first, then move FULL_START back as quota allows

RANGE_START, RANGE_END = (SAMPLE_START, SAMPLE_END) if SAMPLE_MODE else (FULL_START, FULL_END)

# Row count of the same month on the local Hadoop cluster (hadoop/output/ingest_summary_*.txt), used as a cross-check.
HADOOP_SAMPLE_ROWS = 3_195_940

print(f"SAMPLE_MODE={SAMPLE_MODE}  range={RANGE_START}..{RANGE_END}  bronze={EVENTS_BRONZE}")
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Remember the starting shuffle setting: part 03 changes it, and each part should start from the same value it had
# as a separate notebook. On serverless the setting may be read-only, which is fine.
try:
    _SHUFFLE_DEFAULT = spark.conf.get("spark.sql.shuffle.partitions")
except Exception:
    _SHUFFLE_DEFAULT = None
print(f"spark.sql.shuffle.partitions at start: {_SHUFFLE_DEFAULT}")
# COMMAND ----------
# MAGIC %md
# MAGIC # 01 · Load GDELT into Delta (Nick Kunde-Lenny)
# MAGIC
# MAGIC Loads GDELT 1.0 daily event files into **`workspace.gdelt.events_bronze`**, a Delta table **partitioned by year and month**
# MAGIC of the file date (`DATEADDED`), stored as `file_year` and `file_month`. They can't be called `year` and `month`, because GDELT already has
# MAGIC a `Year` column and Spark column names are case-insensitive. Every GDELT column is kept as a string, and typing and cleaning happen in the next step.
# MAGIC
# MAGIC The load works one month at a time, and every step can be re-run safely:
# MAGIC 1. List the month's files from GDELT's `md5sums` index.
# MAGIC 2. Download and unzip them in parallel into the landing folder of the Unity Catalog volume (MD5-checked, retried).
# MAGIC 3. Read them with an explicit schema and overwrite just that month's partition (`replaceWhere`), so a re-run never duplicates rows.
# MAGIC 4. Log the month in `load_log`, then delete the landing CSVs to stay inside the Free Edition storage quota.
# MAGIC
# MAGIC **Run All only loads the sample month.** `run_full_load = true` is the only setting that starts a full-history download.
# MAGIC `SAMPLE_MODE` does not change what gets loaded; it only controls which range the analysis notebooks read.
# MAGIC If the workspace blocks outbound downloads, use the fallback `tools/gdelt_to_parquet.py` (see the last section).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 01 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (widgets, UC objects, load-log DDL).
# Reviewed and tested by Nick Kunde-Lenny.
import time, datetime as dt
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql import functions as F
import gdelt_common as gc

_dropdown("run_full_load", "false", ["false", "true"], "Run full-history load")
_dropdown("source", "download", ["download", "parquet_upload"], "Source")
_dropdown("force_reload", "false", ["false", "true"], "Reload months already loaded")
RUN_FULL_LOAD = dbutils.widgets.get("run_full_load") == "true"
SOURCE = dbutils.widgets.get("source")
FORCE_RELOAD = dbutils.widgets.get("force_reload") == "true"
DOWNLOAD_THREADS = 8

LANDING_CSV = f"{VOLUME_ROOT}/landing/events"            # temporary: unzipped CSVs for the month being loaded
LANDING_PARQUET = f"{VOLUME_ROOT}/landing_parquet/events" # fallback: Parquet uploaded from a laptop

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

cols_ddl = ",\n  ".join(f"`{c}` STRING" for c in gc.GDELT_V1_COLUMNS)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {EVENTS_BRONZE} (
  {cols_ddl},
  source_file STRING,
  ingest_ts TIMESTAMP,
  {gc.PART_YEAR} INT,
  {gc.PART_MONTH} INT
) USING DELTA
PARTITIONED BY ({gc.PART_YEAR}, {gc.PART_MONTH})
COMMENT 'GDELT 1.0 daily events, raw strings. Partitioned by file date (DATEADDED). Loaded by 01_load_gdelt.'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {LOAD_LOG} (
  year INT, month INT, files INT, rows BIGINT, zip_bytes BIGINT, csv_bytes BIGINT,
  download_seconds DOUBLE, write_seconds DOUBLE, source STRING, loaded_at TIMESTAMP
) USING DELTA
""")
# Only run_full_load can start a full-history download. SAMPLE_MODE=false must not, because a
# member switching to full analysis should never trigger a year of downloads by accident.
range_start, range_end = (FULL_START, FULL_END) if RUN_FULL_LOAD else (SAMPLE_START, SAMPLE_END)
print(f"source={SOURCE}  range={range_start}..{range_end}  force_reload={FORCE_RELOAD}")
# COMMAND ----------
# MAGIC %md
# MAGIC ### Connectivity check (open decision: can Free Edition compute download GDELT directly?)
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
files = []
if SOURCE == "download":
    try:
        files = gc.list_daily_files(range_start, range_end)
        print(f"OK: direct download works. {len(files)} daily files listed "
              f"({sum(f['zip_bytes'] for f in files) / 1e6:.0f} MB zipped) for {range_start}..{range_end}")
    except Exception as exc:
        raise RuntimeError(
            "This compute cannot reach data.gdeltproject.org (" + repr(exc)[:200] + "). "
            "Use the fallback: run tools/gdelt_to_parquet.py on a laptop, upload its output folder to "
            f"{LANDING_PARQUET}, then set the 'source' widget to parquet_upload."
        ) from exc
# COMMAND ----------
# MAGIC %md
# MAGIC ### Load one month at a time
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted these load functions (parallel download,
# replaceWhere partition overwrite, load log). Reviewed and tested by Nick Kunde-Lenny.

def loaded_months():
    return {(r.year, r.month): r.files for r in
            spark.sql(f"SELECT year, month, max_by(files, loaded_at) AS files FROM {LOAD_LOG} GROUP BY year, month").collect()}


def month_filter(year, month):
    return f"{gc.PART_YEAR} = {year} AND {gc.PART_MONTH} = {month}"


def write_month(df, year, month):
    """Overwrite exactly one month partition, so re-running a month replaces it rather than appending."""
    t0 = time.time()
    (df.select(spark.table(EVENTS_BRONZE).columns)
       .write.format("delta").mode("overwrite")
       .option("replaceWhere", month_filter(year, month))
       .saveAsTable(EVENTS_BRONZE))
    return time.time() - t0


def log_month(year, month, files, rows, zip_bytes, csv_bytes, dl_s, wr_s, source):
    spark.createDataFrame(
        [(year, month, files, rows, zip_bytes, csv_bytes, float(dl_s), float(wr_s), source, dt.datetime.utcnow())],
        spark.table(LOAD_LOG).schema).write.mode("append").saveAsTable(LOAD_LOG)


def load_month_download(year, month, month_files):
    landing = f"{LANDING_CSV}/year={year}/month={month:02d}"
    t0 = time.time()
    results = []
    with ThreadPoolExecutor(DOWNLOAD_THREADS) as pool:
        futures = [pool.submit(gc.download_and_extract, f, landing) for f in month_files]
        for fut in as_completed(futures):
            results.append(fut.result())  # re-raises a download that failed after its retries
    dl_s = time.time() - t0

    df = gc.read_daily_csvs(spark, landing)
    wr_s = write_month(df, year, month)
    rows = spark.table(EVENTS_BRONZE).where(month_filter(year, month)).count()
    log_month(year, month, len(month_files), rows, sum(r["zip_bytes"] for r in results),
              sum(r["csv_bytes"] for r in results), dl_s, wr_s, "download")
    dbutils.fs.rm(landing, recurse=True)  # free volume storage; the Delta copy is about 5x smaller
    return rows, dl_s, wr_s


def load_month_parquet(year, month):
    path = f"{LANDING_PARQUET}/year={year}/month={month:02d}"
    df = (spark.read.parquet(path)
          .withColumn("ingest_ts", F.current_timestamp())
          .withColumn(gc.PART_YEAR, F.lit(year)).withColumn(gc.PART_MONTH, F.lit(month)))
    n_files = df.select("source_file").distinct().count()
    wr_s = write_month(df, year, month)
    rows = spark.table(EVENTS_BRONZE).where(month_filter(year, month)).count()
    log_month(year, month, n_files, rows, 0, 0, 0.0, wr_s, "parquet_upload")
    return rows, 0.0, wr_s
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this driver loop. Reviewed and tested by Nick Kunde-Lenny.
done = loaded_months()
summary = []

if SOURCE == "download":
    plan = gc.group_by_month(files)
else:
    # Months present in the uploaded Parquet folder that fall inside the selected range
    lo, hi = dt.date.fromisoformat(range_start), dt.date.fromisoformat(range_end)
    plan = {}
    for y_dir in dbutils.fs.ls(LANDING_PARQUET):
        for m_dir in dbutils.fs.ls(y_dir.path):
            y, m = int(y_dir.name.strip("/").split("=")[1]), int(m_dir.name.strip("/").split("=")[1])
            if lo.replace(day=1) <= dt.date(y, m, 1) <= hi:
                plan[(y, m)] = None

for (year, month), month_files in sorted(plan.items()):
    expected = len(month_files) if month_files is not None else None
    if not FORCE_RELOAD and (year, month) in done and (expected is None or done[(year, month)] >= expected):
        print(f"{year}-{month:02d}: already loaded ({done[(year, month)]} files), skipping")
        continue
    if SOURCE == "download":
        rows, dl_s, wr_s = load_month_download(year, month, month_files)
    else:
        rows, dl_s, wr_s = load_month_parquet(year, month)
    summary.append((year, month, rows, round(dl_s, 1), round(wr_s, 1)))
    print(f"{year}-{month:02d}: {rows:,} rows  download {dl_s:.0f}s  write {wr_s:.0f}s")

print(f"loaded {len(summary)} month(s) this run")
# COMMAND ----------
# MAGIC %md
# MAGIC ### Verify the table
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted these checks. Reviewed and tested by Nick Kunde-Lenny.
per_month = spark.sql(f"""
  SELECT {gc.PART_YEAR}, {gc.PART_MONTH}, COUNT(*) AS rows, COUNT(DISTINCT source_file) AS files,
         MIN(SQLDATE) AS min_sqldate, MAX(SQLDATE) AS max_sqldate
  FROM {EVENTS_BRONZE} GROUP BY ALL ORDER BY 1, 2""")
display(per_month)

detail = spark.sql(f"DESCRIBE DETAIL {EVENTS_BRONZE}").select("partitionColumns", "numFiles", "sizeInBytes").first()
total_rows = spark.table(EVENTS_BRONZE).count()
print(f"events_bronze: {total_rows:,} rows, {detail.numFiles} files, {detail.sizeInBytes / 2**30:.2f} GiB, "
      f"partitioned by {detail.partitionColumns}")

# Cross-check against the local Hadoop cluster's MapReduce ingestion of the same month.
oct_rows = spark.table(EVENTS_BRONZE).where(month_filter(2026, 10)).count()
print(f"2026-10 rows: Databricks {oct_rows:,} vs Hadoop {HADOOP_SAMPLE_ROWS:,} -> "
      f"{'MATCH' if oct_rows == HADOOP_SAMPLE_ROWS else 'MISMATCH'}")
assert oct_rows == HADOOP_SAMPLE_ROWS, "sample month row count differs from the Hadoop ingestion"

# Every row must have exactly 58 fields: a short row means a parsing problem (e.g. a quote character).
bad = spark.table(EVENTS_BRONZE).where("SOURCEURL IS NULL AND DATEADDED IS NULL").count()
print(f"rows with missing trailing columns: {bad:,}")
# COMMAND ----------
# MAGIC %md
# MAGIC ### Local Hadoop cluster output (captured, not executed here)
# MAGIC The MapReduce ingestion, `hdfs fsck` block placement and the fault-tolerance demo run on the local Docker cluster
# MAGIC (`hadoop/`). This cell only displays the output files those runs saved into the repo.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
import glob

repo_hadoop_out = None
for p in sys.path:
    cand = os.path.normpath(os.path.join(p, "..", "hadoop", "output"))
    if os.path.isdir(cand):
        repo_hadoop_out = cand
        break

if repo_hadoop_out is None:
    print("hadoop/output not found next to this notebook (open the notebooks from the Git folder to see it).")
else:
    wanted = (sorted(glob.glob(f"{repo_hadoop_out}/ingest_summary_*.txt"))[-1:]
              + [f"{repo_hadoop_out}/block_placement_summary.txt", f"{repo_hadoop_out}/locality_counters.txt",
                 f"{repo_hadoop_out}/fault_tolerance/ft_02_timeline.txt", f"{repo_hadoop_out}/fault_tolerance/ft_03_after.txt"])
    for path in wanted:
        if os.path.exists(path):
            print(f"===== {os.path.relpath(path, repo_hadoop_out)} =====")
            print(open(path).read())
# COMMAND ----------
# MAGIC %md
# MAGIC # 02 · Typed schema and cleaning (Dhairya Patel)
# MAGIC
# MAGIC Reads **`workspace.gdelt.events_bronze`** (58 STRING columns, loaded by `01_load_gdelt`) for the selected file-date range,
# MAGIC casts every column to its proper type, applies the cleaning rules and writes:
# MAGIC
# MAGIC | Table | What it is |
# MAGIC | --- | --- |
# MAGIC | `workspace.gdelt.events_clean` (`EVENTS_CLEAN` in `00_config`) | Typed, cleaned events with the **original GDELT column names**. Delta, partitioned by `file_year`, `file_month` (file date = `DATEADDED`, same as bronze) |
# MAGIC | `workspace.gdelt.clean_audit` | Data-quality audit: rows in and rows affected by each rule, per file month |
# MAGIC
# MAGIC **Contract with Neel Patel.** `03_dyad_tone_index`, `04_actor_network` and `05_skew_salting_ab` read `EVENTS_CLEAN` when it exists
# MAGIC (`dyad_common.resolve_events_source`). They look columns up by their original GDELT names and re-apply their own typing and rules,
# MAGIC so this table uses the same types as `dyad_common.typed_events()` and the same rules, in the same order, with the same lookups
# MAGIC (`lookups/`). Neel Patel's notebooks then switch over with no code change and give the same results. Section 7 checks this live.
# MAGIC
# MAGIC Both tables are written with `replaceWhere` on the processed months only, so a sample-mode run (October 2026)
# MAGIC replaces October and never wipes full-year data written by an earlier full run. All the logic lives in
# MAGIC `gdelt_common.py` (`to_typed`, `tag_drop_rule`, `clean_rows`, `cleaning_audit`) and is tested locally by `tests/test_clean_local.py`
# MAGIC with ANSI mode on, the same setting as serverless compute. `tests/test_clean_notebook_local.py` runs this notebook itself, twice, on local Delta tables.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 02 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
import time
from pyspark.sql import functions as F
import gdelt_common as gc

# EVENTS_CLEAN comes from 00_config (Neel Patel's notebooks read the same name). The audit table is only ours.
CLEAN_AUDIT = f"{CATALOG}.{SCHEMA}.clean_audit"     # rows affected by each cleaning rule per file month (Dhairya Patel)

# CAMEO lookups from the repo's lookups/ folder: the same files Neel Patel's dyad_common.load_lookups() reads.
LK = gc.load_cameo_lookups()

# Months touched by RANGE_START..RANGE_END, written on the PARTITION columns so Delta prunes partitions
# when reading bronze, and replaceWhere replaces exactly these months.
MONTHS_PRED = gc.month_range_predicate(RANGE_START, RANGE_END)
print(f"range {RANGE_START}..{RANGE_END}\nmonths predicate: {MONTHS_PRED}")
print(f"rules (in order): {gc.CLEANING_RULES}, then {gc.COORDS_RULE} (set to NULL, row kept)")
print(f"lookups from {LK['dir']}: {len(LK['countries'])} CAMEO country codes, {len(LK['states'])} states, "
      f"{len(LK['nonstate'])} region codes, remap {LK['remap']}")

if not spark.catalog.tableExists(EVENTS_BRONZE):
    raise RuntimeError(f"{EVENTS_BRONZE} does not exist yet: Run All of 01_load_gdelt first (it loads the sample month).")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Explicit schemas
# MAGIC
# MAGIC * **GDELT 1.0 daily files** (`YYYYMMDD.export.CSV`): 58 tab-separated columns, no header. Bronze keeps them as STRING (`gc.raw_string_schema()`).
# MAGIC * **GDELT 2.0 15-minute files** (`YYYYMMDDHHMMSS.export.CSV`): 61 columns (`gc.v2_raw_schema()`). The 3 extra columns are
# MAGIC   `Actor1Geo_ADM2Code`, `Actor2Geo_ADM2Code`, `ActionGeo_ADM2Code`, each right after the matching `*_ADM1Code`, and `DATEADDED` is
# MAGIC   `YYYYMMDDHHMMSS` instead of `YYYYMMDD`. `gc.read_15min_csvs()` selects the 58 shared columns **by name**, so the extra columns can't shift values.
# MAGIC * **Typed schema** (`gc.typed_schema()`): dates as DATE, counts as INT, scores and coordinates as DOUBLE. CAMEO codes stay STRING because
# MAGIC   they have leading zeros (`061`). Every cast is a `try_cast`, so a bad value becomes NULL instead of failing the job under ANSI mode.
# MAGIC   The cleaning rules then decide what to drop.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
typed_types = dict(gc.TYPED_COLUMN_TYPES)
v1_pos = {c: i + 1 for i, c in enumerate(gc.GDELT_V1_COLUMNS)}
schema_rows = [(i + 1, c, v1_pos.get(c), typed_types.get(c, "STRING (2.0 only, not kept)"))
               for i, c in enumerate(gc.GDELT_V2_COLUMNS)]
display(spark.createDataFrame(schema_rows, "v2_position INT, column STRING, v1_position INT, typed_type STRING"))
print(f"GDELT 1.0: {len(gc.GDELT_V1_COLUMNS)} columns, GDELT 2.0: {len(gc.GDELT_V2_COLUMNS)} columns, shared by name: {len(gc.SHARED_COLUMNS)}")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Cleaning rules
# MAGIC
# MAGIC The same rules, order and names as Neel Patel's fallback (`dyad_common.flag_events`). Each row is tagged with the **first** rule
# MAGIC it fails, so a dropped row is counted once and the audit adds up (`rows_in = clean + rows dropped`).
# MAGIC
# MAGIC | # | Rule | Drops a row when | Why |
# MAGIC | --- | --- | --- | --- |
# MAGIC | 1 | `missing_event_id` | no `GLOBALEVENTID` | An event without an ID can't be de-duplicated or joined |
# MAGIC | 2 | `duplicate_event_id` | a later copy of an ID already kept | The same event must not be counted twice. The **earliest** report is kept (smallest `DATEADDED`, then most `NumMentions`, as Neel Patel does), then smallest `source_file`, `SOURCEURL` and a row hash, so re-runs give identical tables |
# MAGIC | 3 | `invalid_date` | `SQLDATE` or `DATEADDED` missing or not a real date | Weekly windows need a real event date |
# MAGIC | 4 | `missing_country` | `Actor1CountryCode` or `Actor2CountryCode` missing | The question is about conflict *between states*: no second country, no dyad. `Actor*Geo_CountryCode` is not a fallback (FIPS codes, not CAMEO) |
# MAGIC | 5 | `region_code` | either actor is one of the 25 regions in `lookups/cameo_nonstate_codes.txt` (`EUR`, `MEA`, ...) | A region is not a state |
# MAGIC | 6 | `unknown_code` | an actor code is not in `lookups/CAMEO.country.txt` | Reported, not guessed |
# MAGIC | 7 | `same_country` | both actors are the same state **after** the remap `WSB`, `GZS` → `PSE` and `BAG` → `IRQ` (`lookups/cameo_code_remap.txt`) | Domestic events are not dyads. A `WSB`–`PSE` event becomes `PSE`–`PSE` and is dropped |
# MAGIC | 8 | `invalid_measure` | `AvgTone` or `QuadClass` missing, or `NumMentions` missing or below 1 | Tone and the mentions weight are the inputs of the index |
# MAGIC
# MAGIC **Invalid coordinates are set to NULL, not dropped** (`invalid_coordinates`, counted in the audit with action `set_null`). For each of the
# MAGIC three geographies, a latitude/longitude pair is kept only if both parse, latitude is in [-90, 90], longitude in [-180, 180], and it
# MAGIC isn't exactly (0, 0), a placeholder in the Gulf of Guinea. Otherwise both values become NULL. Dropping the row would remove valid tone
# MAGIC and conflict data that Neel Patel uses, and the dyad analysis doesn't use coordinates.
# MAGIC
# MAGIC **No recency rule here.** Articles mention events from up to ~10 years earlier. Neel Patel keeps reports with `0 <= DATEADDED - SQLDATE <= N`
# MAGIC and chooses N from the lag distribution of these clean rows, so the old events stay in this table. The table also keeps the
# MAGIC **original** actor codes (`WSB`, not `PSE`); Neel Patel's remap is idempotent.
# MAGIC
# MAGIC Duplicates are found within the processed range (one month in sample mode, the whole range in a full run).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
bronze = spark.table(EVENTS_BRONZE).where(MONTHS_PRED)
tagged = gc.tag_drop_rule(gc.to_typed(bronze), LK)
clean = gc.clean_rows(tagged)

if bronze.limit(1).count() == 0:
    raise RuntimeError(f"{EVENTS_BRONZE} has no rows for {RANGE_START}..{RANGE_END}: Run All of 01_load_gdelt first.")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Write `events_clean` and `clean_audit` (only the processed months are replaced)
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
typed_ddl = ",\n  ".join(f"`{c}` {t}" for c, t in gc.TYPED_COLUMN_TYPES)
CLEAN_COLUMNS = list(gc.TYPED_COLUMN_TYPES) + [("source_file", "STRING"), ("ingest_ts", "TIMESTAMP"),
                                               (gc.PART_YEAR, "INT"), (gc.PART_MONTH, "INT")]
AUDIT_COLUMNS = [(gc.PART_YEAR, "INT"), (gc.PART_MONTH, "INT"), ("rule_order", "INT"), ("rule", "STRING"),
                 ("action", "STRING"), ("rows_in", "BIGINT"), ("rows_clean", "BIGINT"), ("rows_affected", "BIGINT"),
                 ("pct", "DOUBLE"), ("audited_at", "TIMESTAMP")]


def drop_if_layout_changed(table, expected):
    """An existing table written by an older version of this notebook (different columns or types) is dropped and
    recreated below, rather than failing the write. Its rows came from the old rules, so they must not be mixed in."""
    if not spark.catalog.tableExists(table):
        return
    have = [(f.name.lower(), f.dataType.simpleString().upper()) for f in spark.table(table).schema.fields]
    if have != [(c.lower(), t) for c, t in expected]:
        print(f"note: {table} has an older layout; dropping it so it is recreated with the current one")
        spark.sql(f"DROP TABLE {table}")


drop_if_layout_changed(EVENTS_CLEAN, CLEAN_COLUMNS)
drop_if_layout_changed(CLEAN_AUDIT, AUDIT_COLUMNS)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {EVENTS_CLEAN} (
  {typed_ddl},
  source_file STRING,
  ingest_ts TIMESTAMP,
  {gc.PART_YEAR} INT,
  {gc.PART_MONTH} INT
) USING DELTA
PARTITIONED BY ({gc.PART_YEAR}, {gc.PART_MONTH})
COMMENT 'GDELT 1.0 events, typed and cleaned (rules: {", ".join(gc.CLEANING_RULES)}; invalid coordinates set to NULL). Original GDELT column names. Partitioned by file date. Written by 02_clean_events.'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CLEAN_AUDIT} (
  {", ".join(f"{c} {t}" for c, t in AUDIT_COLUMNS)}
) USING DELTA
COMMENT 'Rows affected by each cleaning rule per file month: dropped (first failing rule only) or coordinates set to NULL. Written by 02_clean_events.'
""")

t0 = time.time()
(clean.select(spark.table(EVENTS_CLEAN).columns)
      .write.format("delta").mode("overwrite")
      .option("replaceWhere", MONTHS_PRED)
      .saveAsTable(EVENTS_CLEAN))
clean_s = time.time() - t0

# The audit recomputes the tagging (cache/persist is not available on serverless). That is safe because
# the dedup order is deterministic, so both passes tag every row the same way.
t0 = time.time()
(gc.cleaning_audit(tagged)
   .withColumn("audited_at", F.current_timestamp())
   .select(spark.table(CLEAN_AUDIT).columns)
   .write.format("delta").mode("overwrite")
   .option("replaceWhere", MONTHS_PRED)
   .saveAsTable(CLEAN_AUDIT))
audit_s = time.time() - t0
print(f"wrote {EVENTS_CLEAN} in {clean_s:.0f}s and {CLEAN_AUDIT} in {audit_s:.0f}s")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Data-quality audit: rows affected by each rule
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
audit = spark.table(CLEAN_AUDIT).where(MONTHS_PRED)

# Whole processed range, per rule
months = audit.select(gc.PART_YEAR, gc.PART_MONTH, "rows_in", "rows_clean").distinct()
tot = months.agg(F.sum("rows_in").alias("rows_in"), F.sum("rows_clean").alias("rows_clean")).first()
per_rule = (audit.groupBy("rule_order", "rule", "action").agg(F.sum("rows_affected").alias("rows_affected"))
            .withColumn("pct_of_rows_in", F.round(F.col("rows_affected") * 100.0 / F.lit(tot.rows_in), 3))
            .orderBy("rule_order"))
print(f"{RANGE_START}..{RANGE_END}: rows_in {tot.rows_in:,}  clean {tot.rows_clean:,} "
      f"({tot.rows_clean * 100.0 / tot.rows_in:.2f}%)")
display(per_rule)
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
# Per year
display(gc.audit_by_year(audit))
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
# Per month (one column per rule, easier to read than the long table)
display(audit.groupBy(gc.PART_YEAR, gc.PART_MONTH, "rows_in", "rows_clean")
             .pivot("rule", gc.CLEANING_RULES + [gc.COORDS_RULE]).agg(F.first("rows_affected"))
             .orderBy(gc.PART_YEAR, gc.PART_MONTH))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Sanity checks
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
ec = spark.table(EVENTS_CLEAN).where(MONTHS_PRED)
remap = F.create_map(*[F.lit(x) for kv in sorted(LK["remap"].items()) for x in kv])
a1 = F.coalesce(remap[F.col("Actor1CountryCode")], F.col("Actor1CountryCode"))
a2 = F.coalesce(remap[F.col("Actor2CountryCode")], F.col("Actor2CountryCode"))
states = sorted(LK["states"])
lat_lon = [(F.col(la), F.col(lo)) for la, lo in gc.GEO_PAIRS]
chk = ec.agg(
    F.count(F.lit(1)).alias("rows"),
    F.countDistinct("GLOBALEVENTID").alias("ids"),
    F.count(F.when(F.col("GLOBALEVENTID").isNull(), 1)).alias("null_id"),
    F.count(F.when(F.col("SQLDATE").isNull() | F.col("DATEADDED").isNull(), 1)).alias("null_date"),
    F.count(F.when(~a1.isin(states) | ~a2.isin(states) | a1.isNull() | a2.isNull(), 1)).alias("not_states"),
    F.count(F.when(a1 == a2, 1)).alias("same_country"),
    F.count(F.when(F.col("AvgTone").isNull() | F.col("QuadClass").isNull() | F.col("NumMentions").isNull()
                   | (F.col("NumMentions") < 1), 1)).alias("bad_measure"),
    # greatest() of the per-pair flags = "any pair is bad" (a NULL pair gives NULL, which greatest() skips)
    F.count(F.when(F.greatest(*[(la.isNull() != lo.isNull()) | ~la.between(-90, 90) | ~lo.between(-180, 180)
                                | ((la == 0) & (lo == 0)) for la, lo in lat_lon]), 1)).alias("bad_coords"),
    F.count(F.when(F.datediff("DATEADDED", "SQLDATE") > 30, 1)).alias("older_30d"),
    F.min("SQLDATE").alias("min_sqldate"), F.max("SQLDATE").alias("max_sqldate")).first()
dropped_total = audit.where("action = 'drop'").agg(F.sum("rows_affected")).first()[0]
bronze_rows = bronze.count()
code_types = {c: t for c, t in ec.dtypes if c in ("GLOBALEVENTID", "EventCode", "EventBaseCode", "EventRootCode")}

print(f"bronze rows {bronze_rows:,} | audit rows_in {tot.rows_in:,} | clean {chk.rows:,} + dropped {dropped_total:,} = {chk.rows + dropped_total:,}")
print(f"distinct GLOBALEVENTID {chk.ids:,} | missing id {chk.null_id} | missing date {chk.null_date} | actor not a state {chk.not_states} | "
      f"same country after remap {chk.same_country} | invalid measure {chk.bad_measure} | invalid coordinates left {chk.bad_coords}")
print(f"SQLDATE {chk.min_sqldate}..{chk.max_sqldate}; {chk.older_30d:,} kept rows are reports more than 30 days after the event "
      f"(kept on purpose: Neel Patel's recency window removes them). Code column types: {code_types}")
assert tot.rows_in == bronze_rows, "audit rows_in differs from the bronze row count"
assert tot.rows_in == chk.rows + dropped_total, "rows_in != clean + dropped"
assert tot.rows_clean == chk.rows, "events_clean row count differs from the audit"
assert chk.ids == chk.rows and chk.null_id == 0, "missing or duplicate GLOBALEVENTID in events_clean"
assert chk.null_date == 0 and chk.not_states == 0 and chk.same_country == 0 and chk.bad_measure == 0
assert chk.bad_coords == 0, "an invalid coordinate pair is left in events_clean"
assert set(code_types.values()) == {"string"}, code_types
print("all sanity checks passed")
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
display(ec.select("GLOBALEVENTID", "SQLDATE", "DATEADDED", "Actor1CountryCode", "Actor2CountryCode", "EventCode",
                  "QuadClass", "GoldsteinScale", "AvgTone", "NumMentions", "ActionGeo_Lat", "ActionGeo_Long").limit(10))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Demo: one GDELT 2.0 15-minute file with the 61-column schema
# MAGIC Downloads one small 15-minute export (about 1 MB) into the volume, reads it with `gc.read_15min_csvs()` and runs the same
# MAGIC typing and cleaning on it. GDELT 2.0 is not part of `events_clean` (Andrew Lin's streaming job reuses the reader). If the download fails,
# MAGIC this cell prints a message and the notebook carries on.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
V2_DEMO_FILE = "20261001000000.export.CSV.zip"
V2_DEMO_DIR = f"{VOLUME_ROOT}/landing/v2_demo"
try:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")   # normally created by 01_load_gdelt
except Exception as exc:
    print(f"note: could not create the volume ({repr(exc)[:120]}); trying the download anyway")
try:
    # A private temp folder for the ZIP: on serverless, each job task runs as a different sandbox user, so the shared
    # default /tmp/gdelt_dl, created by 01_load_gdelt earlier in the same job, is not writable here.
    import tempfile
    info = gc.download_and_extract({"name": V2_DEMO_FILE, "url": "https://data.gdeltproject.org/gdeltv2/" + V2_DEMO_FILE,
                                    "md5": None}, V2_DEMO_DIR, tmp_dir=tempfile.mkdtemp(prefix="gdelt_v2_"), attempts=2)
    v2 = gc.read_15min_csvs(spark, V2_DEMO_DIR)
    v2_typed = gc.to_typed(v2)
    v2_audit = gc.cleaning_audit(gc.tag_drop_rule(v2_typed, LK)).orderBy("rule_order")
    # Data check of the 61-column layout: read with one EXTRA column. A row with fewer than 61 fields has an
    # empty SOURCEURL (the last column); a row with more fills `extra`. Both counts should be 0.
    wide = spark.read.options(**gc.V2_CSV_OPTIONS).schema(gc.v2_raw_schema().add("extra", "string")).csv(V2_DEMO_DIR)
    not_61 = wide.where("SOURCEURL IS NULL OR extra IS NOT NULL").count()
    print(f"{info['name']}: {v2.count():,} rows, rows without exactly {len(gc.GDELT_V2_COLUMNS)} fields: {not_61} "
          f"-> {len(gc.SHARED_COLUMNS)} shared columns + {[c for c in v2.columns if c not in gc.SHARED_COLUMNS]}")
    display(v2.select("GLOBALEVENTID", "SQLDATE", "DATEADDED", "dateadded_ts", "Actor1CountryCode", "Actor2CountryCode",
                      "EventCode", "ActionGeo_Lat", "ActionGeo_Long", "SOURCEURL", "source_file").limit(5))
    display(v2_audit.select("rule", "action", "rows_in", "rows_affected", "pct"))
except Exception as exc:
    print(f"GDELT 2.0 demo skipped: could not download or read {V2_DEMO_FILE} ({repr(exc)[:200]}).")
finally:
    try:
        dbutils.fs.rm(V2_DEMO_DIR, recurse=True)   # keep the volume empty, like 01_load_gdelt does
    except Exception:
        pass
# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. CAMEO event-code join
# MAGIC The lookups are files in the repo's `lookups/` folder (shared with Neel Patel; see its README for sources and checksums).
# MAGIC `gc.read_lookup_tsv()` reads one with plain Python and `spark.createDataFrame` (serverless has no `spark.read` access to
# MAGIC workspace files). Codes stay STRING, because `01` and `010` are different codes. The lookup is a few KB, so it is broadcast.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
cameo_codes = gc.read_lookup_tsv(spark, f"{LK['dir']}/CAMEO.eventcodes.txt")
print(f"{cameo_codes.count():,} CAMEO event codes from {LK['dir']}/CAMEO.eventcodes.txt")
display(ec.groupBy("EventCode").agg(F.count(F.lit(1)).alias("events"))
          .join(F.broadcast(cameo_codes), F.col("EventCode") == F.col("CAMEOEVENTCODE"), "left")
          .select("EventCode", "EVENTDESCRIPTION", "events")
          .orderBy(F.desc("events"), "EventCode").limit(15))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Contract check with Neel Patel's code
# MAGIC Runs Neel Patel's own functions (`dyad_common.py`) on this table, the same calls `03_dyad_tone_index` makes:
# MAGIC 1. `resolve_events_source(..., "member2_clean", ...)` must find every column it needs, with the event codes as strings;
# MAGIC 2. `flag_events` must mark **every** row of `events_clean` as `eligible` (nothing left for Neel Patel's rules to remove);
# MAGIC 3. Neel Patel's fallback over `events_bronze` must keep exactly the same `GLOBALEVENTID`s as this table.
# MAGIC
# MAGIC If `dyad_common.py` is not in this checkout yet, the check is skipped. A failed check prints a warning instead of stopping
# MAGIC Run All; it means the two cleaning steps have drifted apart and Dhairya Patel and Neel Patel need to talk.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
try:
    import dyad_common as dc
except ImportError:
    dc = None

if dc is None:
    print("dyad_common.py (Neel Patel) is not in this checkout yet: contract check skipped.")
else:
    m3_lk = dc.load_lookups()
    src = dc.resolve_events_source(spark, "member2_clean", EVENTS_CLEAN, EVENTS_BRONZE, RANGE_START, RANGE_END)
    print(dc.source_banner(src))
    m3_on_clean = dc.flag_events(dc.typed_in_range(src), m3_lk, spark)
    reasons = {r["reason"]: r["count"] for r in m3_on_clean.groupBy("reason").count().collect()}
    fb = dc.resolve_events_source(spark, "bronze_fallback", EVENTS_CLEAN, EVENTS_BRONZE, RANGE_START, RANGE_END)
    m3_ids = (dc.flag_events(dc.typed_in_range(fb), m3_lk, spark)
                .where("reason = 'eligible'").select(F.col("event_id").alias("id")))
    my_ids = ec.select(F.col("GLOBALEVENTID").alias("id"))
    only_m3, only_m2 = m3_ids.subtract(my_ids).count(), my_ids.subtract(m3_ids).count()
    print(f"Neel Patel's rules on events_clean: {reasons}")
    print(f"IDs kept by Neel Patel's fallback but not here: {only_m3:,}; "
          f"kept here but not by the fallback: {only_m2:,}")
    ok = not src["warnings"] and set(reasons) <= {"eligible"} and only_m3 == 0 and only_m2 == 0
    print("CONTRACT CHECK PASSED: Neel Patel's notebooks get the same events from events_clean as from their fallback"
          if ok else "!" * 100 + "\nWARNING: CONTRACT CHECK FAILED, the two cleaning steps differ (details above)\n" + "!" * 100)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Dhairya Patel's local Hadoop output (captured, not executed here)
# MAGIC The Pig conflict filter, the MapReduce events-per-country-per-day job and the MapReduce-vs-Spark benchmark run on the local
# MAGIC Docker cluster (`hadoop/pig/`, `hadoop/summary/`). This cell only displays the files those runs saved under `hadoop/output/`.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Dhairya Patel.
import glob

repo_hadoop_out = None
for p in sys.path:
    cand = os.path.normpath(os.path.join(p, "..", "hadoop", "output"))
    if os.path.isdir(cand):
        repo_hadoop_out = cand
        break

MAX_LINES = 40
if repo_hadoop_out is None:
    print("hadoop/output not found next to this notebook (open the notebooks from the Git folder to see it).")
else:
    for sub in ("pig", "summary", "benchmark"):
        paths = sorted(p for p in glob.glob(f"{repo_hadoop_out}/{sub}/**/*", recursive=True) if os.path.isfile(p))
        if not paths:
            print(f"(no captured output in hadoop/output/{sub}/ yet)")
            continue
        for path in paths:
            # Print the summaries and small result tables; list the raw job logs, per-run sample files and
            # charts by name only, so the cell stays within Databricks' output limit.
            rel = os.path.relpath(path, repo_hadoop_out)
            low = path.lower()
            if (not low.endswith((".txt", ".csv", ".tsv", ".out")) or "_samples" in low
                    or f"{os.sep}logs{os.sep}" in path or "/logs/" in path):
                print(f"----- {rel} (log, raw samples or image: listed only)")
                continue
            try:
                with open(path, errors="replace") as fh:
                    lines = fh.readlines()
                print(f"===== {os.path.relpath(path, repo_hadoop_out)} ({len(lines):,} lines) =====")
                print("".join(lines[:MAX_LINES]) + (f"... ({len(lines) - MAX_LINES:,} more lines)\n" if len(lines) > MAX_LINES else ""))
            except Exception as exc:
                print(f"could not read {path}: {exc!r}")
# COMMAND ----------
# MAGIC %md
# MAGIC # 03 · Dyad tone index and weekly features (Neel Patel)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (events source switch, cleaning, dyads, rolling tone index, weekly features, export). Reviewed and tested by Neel Patel.
# MAGIC
# MAGIC **Research question:** does news tone lead conflict? For every pair of states (a *dyad*) this notebook builds a
# MAGIC rolling 7-day news-tone index weighted by `NumMentions`, weekly counts of material conflict, and one row per dyad
# MAGIC per week of features for the model (Romin Gandhi). The question becomes: does a drop in a dyad's tone in week *t*
# MAGIC predict a rise in its material conflict in week *t + 1*?
# MAGIC
# MAGIC | Step | What happens | Output |
# MAGIC | --- | --- | --- |
# MAGIC | 1 | Choose the events source (Dhairya Patel's cleaned table, or a cast-and-clean fallback over `events_bronze`) | |
# MAGIC | 2 | Size the shuffle partitions from the input | |
# MAGIC | 3 | Load the CAMEO lookups from the repo and broadcast them | |
# MAGIC | 4 | Type the columns with `try_cast`, flag every cleaning and dyad rule, report the funnel | `m3_cleaning_funnel_*` |
# MAGIC | 5 | Choose the recency window N from the data; find the complete days and weeks | `m3_lag_distribution_*` |
# MAGIC | 6 | Keep clean dyadic events on complete days | `m3_dyad_events_*` |
# MAGIC | 7 | Aggregate to dyad-day sums | `m3_dyad_day_*` |
# MAGIC | 8 | Rolling 7-day mentions-weighted tone (Spark SQL window, `RANGE` frame) | `dyad_daily_index_*` (Andrew Lin, HBase) |
# MAGIC | 9 | Dense dyad x week calendar and weekly features | `dyad_weekly_features_*` (Romin Gandhi) |
# MAGIC | 10 | Checks, run parameters, CSV export | `m3_run_params_*`, CSV files in the volume |
# MAGIC
# MAGIC **Time axis.** Days and weeks use `SQLDATE`, the date the event happened, as the team agreed. `DATEADDED`, the date
# MAGIC of the file that reported it, is used for only two things: the recency filter `0 <= DATEADDED - SQLDATE <= N`,
# MAGIC and partition pruning (the table is partitioned by `file_year`/`file_month`, which come from `DATEADDED`).
# MAGIC
# MAGIC **Sample and full runs write to different tables** (suffix `_sample` or `_full`), so a sample-mode Run All can never
# MAGIC overwrite the full-data results.
# MAGIC
# MAGIC The logic lives in `dyad_common.py` next to this notebook, so `tests/test_dyads_local.py` can check the same code
# MAGIC locally on hand-made rows. This notebook explains each step and runs it.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 03 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# MAGIC %md
# MAGIC ## Setup: imports, widgets, output table names
# MAGIC
# MAGIC Two extra widgets, both safe to leave at their defaults:
# MAGIC - `events_source`: `auto` uses Dhairya Patel's cleaned table if it exists, otherwise the fallback. The other two values force one source.
# MAGIC - `recency_days`: `auto` picks N from the data (step 5). A number overrides it, for example to reuse the N chosen on full data.
# MAGIC
# MAGIC Two fixed settings control which dyads go into the weekly feature table (step 9):
# MAGIC - `MIN_EVENTS_PER_WEEK = 5`: a dyad needs on average at least 5 events a week. A tone measured on one or two
# MAGIC   articles is mostly noise.
# MAGIC - `SELECTION_FRACTION = 0.5`: that average is measured on the **first half** of the weeks only, so the test
# MAGIC   period never decides which dyads are in the data.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
import datetime as dt
import pandas as pd
from pyspark.sql import functions as F
import dyad_common as dc

_dropdown("events_source", "auto", ["auto", "member2_clean", "bronze_fallback"], "Events source")
_dropdown("recency_days", "auto", ["auto"] + [str(n) for n in range(1, 15)], "Recency window N (days)")

MIN_EVENTS_PER_WEEK = 5
SELECTION_FRACTION = 0.5

# Separate names per mode: Nick Kunde-Lenny's sample-mode Run All must not overwrite the full-data tables.
SUFFIX = "_sample" if SAMPLE_MODE else "_full"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}{SUFFIX}"
T_FUNNEL, T_LAGS = T("m3_cleaning_funnel"), T("m3_lag_distribution")
T_EVENTS, T_DYAD_DAY = T("m3_dyad_events"), T("m3_dyad_day")
T_DAILY, T_WEEKLY, T_PARAMS = T("dyad_daily_index"), T("dyad_weekly_features"), T("m3_run_params")
EXPORT_DIR = f"{VOLUME_ROOT}/exports/member3"

def save(df, table):
    """Overwrite a result table. overwriteSchema lets a re-run with changed columns replace the old table cleanly."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

print(f"SAMPLE_MODE={SAMPLE_MODE}  files {RANGE_START}..{RANGE_END}  outputs end in '{SUFFIX}'")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Events source: Dhairya Patel's cleaned table, or the fallback
# MAGIC
# MAGIC Dhairya Patel owns the typed, cleaned events table. Until it exists, this notebook reads `events_bronze`, where every
# MAGIC column is still a string, and applies the same rules itself. Everything downstream reads from a single variable,
# MAGIC `EVENTS_SOURCE`. The name of Dhairya Patel's table, `EVENTS_CLEAN`, comes from `00_config`, so it is defined in one
# MAGIC place for every notebook. As soon as that table exists in the workspace, `auto` picks it up with no code change.
# MAGIC
# MAGIC The choice is printed in a banner, because results produced from the fallback must never be mistaken for results
# MAGIC produced from Dhairya Patel's table.
# MAGIC
# MAGIC The rules in step 4 are applied to **either** source. They are idempotent (a row that is already clean passes them
# MAGIC unchanged), so the results don't depend on exactly which rules Dhairya Patel's table already applied.
# MAGIC
# MAGIC **Coverage guard.** Dhairya Patel's table is only used if it holds every file month that `events_bronze` holds for this
# MAGIC run's range. If `02_clean_events` was only run in sample mode (October) and this notebook runs on the full year,
# MAGIC `auto` falls back to `events_bronze` and the banner says which months were missing, rather than silently analysing
# MAGIC one month as if it were the year. With `events_source = member2_clean`, a gap stops the run instead.
# MAGIC
# MAGIC **Partition pruning.** The filter is written on `file_year`/`file_month` only, so Delta skips other months'
# MAGIC files using its transaction log. Filtering on `SQLDATE` would scan every partition. The plan line printed below
# MAGIC must show the months in `PartitionFilters`.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
# EVENTS_CLEAN and EVENTS_BRONZE come from 00_config (via %run above). The same helper picks the source in 03, 04 and 05.
src = dc.resolve_events_source(spark, dbutils.widgets.get("events_source"), EVENTS_CLEAN, EVENTS_BRONZE,
                               RANGE_START, RANGE_END)
EVENTS_SOURCE, use_member2, PART_PREDICATE = src["source"], src["use_member2"], src["predicate"]
source_in_range = src["df_in_range"]
print(dc.source_banner(src))

scan_lines = dc.plan_lines(dc.explain_text(source_in_range, "formatted"), "PartitionFilters")
print("\n".join(scan_lines) if scan_lines else "WARNING: no PartitionFilters line in the plan; check pruning")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Partition tuning: shuffle partitions sized from the data
# MAGIC
# MAGIC `spark.sql.shuffle.partitions` sets how many tasks each shuffle (groupBy, join, window) starts with. The default is 200.
# MAGIC That suits a few GB per shuffle, but the sample month is about 3.2 million rows, so 200 partitions would mean
# MAGIC 200 tiny tasks whose start-up time outweighs their work.
# MAGIC
# MAGIC **Rule:** one partition per about 500,000 input rows, rounded up to a multiple of 8, between 8 and 200.
# MAGIC - The shuffled rows are narrow: about 15 typed columns, roughly 100 bytes each. 500,000 of them is about 50 MB per
# MAGIC   partition, inside the usual 16–128 MB guideline.
# MAGIC - A multiple of 8 divides evenly across typical core counts.
# MAGIC - The rule gives **8 partitions for the sample month** (3.2 M rows) and **80 for the full year** (37.2 M rows).
# MAGIC
# MAGIC Row counts on Delta come from file statistics, so the count below is cheap.
# MAGIC
# MAGIC **Serverless may block the setting.** Free Edition serverless only allows a short list of Spark configs, so the
# MAGIC `spark.conf.set` is wrapped in `try`. If it's blocked, adaptive query execution (AQE) still merges small shuffle
# MAGIC partitions at run time. Either way, the cell prints what is actually in effect.
# MAGIC
# MAGIC The window functions get their own, explicit partition count in step 8, which doesn't depend on this setting.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (shuffle partition sizing and setting). Reviewed and tested by Neel Patel.
rows_in_range = source_in_range.count()
SHUFFLE_PARTITIONS = dc.shuffle_partitions_for(rows_in_range)

def conf_get(key):
    try:
        return spark.conf.get(key)
    except Exception as exc:
        return f"<not readable: {type(exc).__name__}>"

try:
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    shuffle_status = "set"
except Exception as exc:
    shuffle_status = f"blocked by the platform ({type(exc).__name__}); AQE coalescing applies instead"

print(f"rows in range: {rows_in_range:,}  ->  shuffle partitions {SHUFFLE_PARTITIONS} ({shuffle_status})")
print(f"in effect: spark.sql.shuffle.partitions={conf_get('spark.sql.shuffle.partitions')}  "
      f"spark.sql.adaptive.enabled={conf_get('spark.sql.adaptive.enabled')}")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · CAMEO lookups from the repo, broadcast to every task
# MAGIC
# MAGIC The lookups are files in `lookups/` (see its README for the source URLs, fetch date and checksums). They are not a table
# MAGIC in one member's workspace, so this notebook runs the same way in every account.
# MAGIC - **States:** 261 CAMEO country codes, minus 25 region codes (`EUR`, `MEA`, ...) and minus 3 sub-state codes,
# MAGIC   which leaves 233 states.
# MAGIC - **Remap (cleaning rule shared with Dhairya Patel):** `WSB` (West Bank) and `GZS` (Gaza Strip) become `PSE`, and `BAG`
# MAGIC   (Baghdad) becomes `IRQ`. The remap runs before the same-country rule, so a `WSB`–`PSE` event becomes `PSE`–`PSE`
# MAGIC   and is dropped as domestic.
# MAGIC - **Event codes stay strings.** `010` and `10` are different CAMEO codes.
# MAGIC
# MAGIC The state and event-code tables are a few KB, so they are **broadcast**: every task gets a full copy and joins its
# MAGIC slice of events locally, with no shuffle of the event stream. The hint is explicit (`F.broadcast`) so the choice
# MAGIC doesn't depend on Spark's size estimate, and the plan in step 4 shows a `BroadcastHashJoin`.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
lk = dc.load_lookups()
eventcodes_df = spark.createDataFrame(sorted(lk["eventcodes"].items()), "code STRING, description STRING")
countries_df = spark.createDataFrame(sorted(lk["countries"].items()), "code STRING, name STRING")
print(f"lookups from {lk['dir']}")
print(f"  {len(lk['countries'])} CAMEO country codes, {len(lk['states'])} states, {len(lk['nonstate'])} region codes "
      f"excluded, remap {lk['remap']}, {len(lk['eventcodes'])} event codes")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Typing, cleaning and dyad rules, with a funnel
# MAGIC
# MAGIC **Typing.** Numbers use `try_cast` and dates use a `yyyyMMdd` check plus `try_to_timestamp`. Serverless runs with ANSI
# MAGIC mode on, where a plain `CAST` of one malformed value would raise and fail the whole run. With `try_cast` the value
# MAGIC becomes NULL, and the row is counted under `invalid_measure` or `invalid_date`. Country and event codes are trimmed
# MAGIC strings, with `''` treated as NULL.
# MAGIC
# MAGIC **Rules, in order.** Each row gets the first rule it fails, so the funnel adds up exactly to the input:
# MAGIC
# MAGIC | Reason | Rule |
# MAGIC | --- | --- |
# MAGIC | `missing_event_id` | no `GLOBALEVENTID` |
# MAGIC | `duplicate_event_id` | a later copy of an ID already seen. The earliest report (smallest `DATEADDED`) is kept, so the choice is deterministic |
# MAGIC | `invalid_date` | `SQLDATE` or `DATEADDED` not a real date |
# MAGIC | `missing_country` | either actor has no country code, so there is no dyad. `Actor*Geo_CountryCode` is **not** used as a fallback: it is a 2-letter FIPS code, not CAMEO |
# MAGIC | `region_code` | either actor is a region (`EUR`, `MEA`, ...), not a state |
# MAGIC | `unknown_code` | a code that isn't in the CAMEO country list. Listed below, not guessed |
# MAGIC | `same_country` | both actors are the same state (after the remap): a domestic event, not a dyad |
# MAGIC | `invalid_measure` | `AvgTone` or `QuadClass` missing, or `NumMentions` missing or below 1 (no weight) |
# MAGIC | `eligible` | passes every rule |
# MAGIC
# MAGIC The rules are applied as a `reason` column rather than as filters, so one aggregation reports how many rows each
# MAGIC rule removes. The recency filter comes next, in step 5, because its N is chosen from the lags of the eligible rows.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (try_cast typing, cleaning and remap rules, broadcast-join check). Reviewed and tested by Neel Patel.
typed = dc.typed_in_range(src)
flagged = dc.flag_events(typed, lk, spark)

join_lines = dc.plan_lines(dc.explain_text(flagged, "formatted"), "BroadcastHashJoin")
print("broadcast joins in the plan:" if join_lines else "WARNING: no BroadcastHashJoin found in the plan")
for ln in join_lines[:4]:
    print("  ", ln)
# COMMAND ----------
# MAGIC %md
# MAGIC ### Cleaning funnel and code report
# MAGIC
# MAGIC The first table counts rows per rule. It is saved, so the report can quote it without re-running.
# MAGIC
# MAGIC **Which funnel to quote.** On the fallback path the input is raw bronze, so this table is the full cleaning funnel.
# MAGIC When the input is Dhairya Patel's table, those rows are already clean, so nearly everything here is `eligible`, and the
# MAGIC rows removed by each rule are in Dhairya Patel's `clean_audit` table instead. The cell prints which case applies.
# MAGIC
# MAGIC The second table counts **actor values**, two per event, for every code that was remapped, excluded as a region,
# MAGIC or not found. It shows how many values the `WSB`/`GZS`/`BAG` remap rewrote, and which unknown codes (if any) are
# MAGIC worth adding to the lookup. On Dhairya Patel's table the remapped codes still appear here, because that table keeps
# MAGIC the original codes.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (cleaning funnel and remap/region/unknown code report). Reviewed and tested by Neel Patel.
lag_or_null = F.when(F.col("reason") == "eligible", dc.lag_bucket_col())
stats = flagged.groupBy("reason", lag_or_null.alias("lag_bucket")).count().collect()

by_reason = {r: 0 for r in dc.REASONS}
lag_counts = {}
for r in stats:
    by_reason[r["reason"]] += r["count"]
    if r["reason"] == "eligible":
        lag_counts[r["lag_bucket"]] = lag_counts.get(r["lag_bucket"], 0) + r["count"]
total_input = sum(by_reason.values())
assert total_input == rows_in_range or PART_PREDICATE is None, "funnel must add up to the input rows"

funnel_pd = pd.DataFrame([(i + 1, r, by_reason[r], by_reason[r] / total_input) for i, r in enumerate(dc.REASONS)],
                         columns=["step", "reason", "rows", "share_of_input"])
save(spark.createDataFrame(funnel_pd), T_FUNNEL)
display(funnel_pd)
if use_member2:
    print(f"note: the input is Dhairya Patel's already-clean table, so this funnel shows the input as clean. For rows removed "
          f"per cleaning rule, quote {CATALOG}.{SCHEMA}.clean_audit (or re-run with events_source = bronze_fallback).")

code_pd = dc.code_side_stats(flagged, lk).orderBy("status", F.desc("count")).toPandas()
for status, label in [("remapped", "remapped sub-state codes"), ("region_excluded", "region codes excluded"),
                      ("unknown_code", "codes not in the CAMEO country list (top 20)")]:
    part = code_pd[code_pd["status"] == status].head(20)
    print(f"{label}: {int(code_pd.loc[code_pd['status'] == status, 'count'].sum()):,} actor values")
    if len(part):
        print(part[["raw_code", "mapped_code", "count"]].to_string(index=False))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 5 · Recency window N, complete days and complete weeks
# MAGIC
# MAGIC Every monthly batch of files contains rows about events long before the article: the oldest `SQLDATE` in each
# MAGIC month is about 10 years before the file date (handoff note, gotcha 2). Those mentions are about the past, not about
# MAGIC the week they were published in, so only rows with `0 <= DATEADDED - SQLDATE <= N` are kept.
# MAGIC
# MAGIC **How N is chosen.** N is the smallest value from 1 to 14 for which one more day (lag N + 1) would add less than
# MAGIC 0.5 % of the eligible rows. Same-day and next-day reports are always kept. Past that point, each extra day adds
# MAGIC almost no events but delays the last complete day by one more day. The table below shows the distribution so the
# MAGIC choice can be checked by eye. Use the N from the **full-data** run in the report; set the `recency_days` widget to
# MAGIC force it.
# MAGIC
# MAGIC **Complete days.** The loaded files cover `DATEADDED` from `RANGE_START` to `RANGE_END`. An event dated *d* can be
# MAGIC reported on days *d* to *d + N*, so day *d* is complete only if:
# MAGIC - *d* is on or after `RANGE_START` (earlier days only have their late reports), and
# MAGIC - *d + N* is on or before `RANGE_END` (later days are still missing reports from files that aren't loaded).
# MAGIC
# MAGIC **Complete weeks** are Monday-to-Sunday weeks that lie entirely inside the complete days, so the partial weeks at
# MAGIC both ends are dropped. Weeks are keyed by their Monday date, never by week-of-year, which wraps at New Year.
# MAGIC
# MAGIC **Timing for the model.** With this axis, week *t*'s features are final N days after the week ends, when its
# MAGIC late reports have arrived. Romin Gandhi should treat a week's features as known at `week_end + N`.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (recency rule for N, complete days and weeks). Reviewed and tested by Neel Patel.
eligible_total = by_reason["eligible"]
auto_n = dc.choose_recency_days(lag_counts, eligible_total)
widget_n = dbutils.widgets.get("recency_days")
RECENCY_DAYS = auto_n if widget_n == "auto" else int(widget_n)
kept_rows = sum(lag_counts.get(k, 0) for k in range(0, RECENCY_DAYS + 1))

FIRST_DAY, LAST_DAY = dc.complete_days(RANGE_START, RANGE_END, RECENCY_DAYS)
WEEK_STARTS = dc.complete_week_starts(RANGE_START, RANGE_END, RECENCY_DAYS)
FIRST_FULL_WINDOW_DAY = FIRST_DAY + dt.timedelta(days=6)
assert WEEK_STARTS, "no complete week inside the range"

lag_rows, cum = [], 0
for b in sorted(lag_counts, key=lambda x: (x is None, x)):
    cum += lag_counts[b] if b is not None and b >= 0 else 0
    label = {-1: "< 0", 31: "> 30"}.get(b, str(b))
    lag_rows.append((label, b, lag_counts[b], lag_counts[b] / eligible_total,
                     cum / eligible_total if b is not None and 0 <= b <= 30 else None,
                     b is not None and 0 <= b <= RECENCY_DAYS))
lags_pd = pd.DataFrame(lag_rows, columns=["lag_days", "lag_bucket", "rows", "share", "cumulative_share", "kept"])
save(spark.createDataFrame(lags_pd), T_LAGS)
display(lags_pd)

print(f"recency window N = {RECENCY_DAYS} days ({'chosen from the data' if widget_n == 'auto' else 'set by widget'}; "
      f"rule's choice = {auto_n})")
print(f"kept {kept_rows:,} of {eligible_total:,} eligible rows ({kept_rows / eligible_total:.1%}); "
      f"{kept_rows / total_input:.1%} of all input rows")
print(f"complete days {FIRST_DAY}..{LAST_DAY}; {len(WEEK_STARTS)} complete weeks "
      f"{WEEK_STARTS[0]}..{WEEK_STARTS[-1] + dt.timedelta(days=6)}; daily index from {FIRST_FULL_WINDOW_DAY}")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 6 · Clean dyadic events
# MAGIC
# MAGIC Eligible rows inside the recency window, on complete days. Each event gets:
# MAGIC - its **undirected dyad**: the two state codes sorted, keyed like `CHN_USA`. A USA→CHN event and a CHN→USA event
# MAGIC   describe the same relationship, and keeping direction would halve the data per dyad.
# MAGIC - its **direction**, kept in `actor1_state`/`actor2_state` for the actor network (notebook 04).
# MAGIC - a readable **event root description**, from a broadcast join to the CAMEO event codes.
# MAGIC
# MAGIC The result is written to Delta, so the later steps and notebooks 04 and 05 read this table instead of
# MAGIC recomputing the cleaning. Serverless doesn't support `.cache()`, so writing a table is how a result is reused.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
save(dc.eligible_events(flagged, eventcodes_df, RECENCY_DAYS, FIRST_DAY, LAST_DAY), T_EVENTS)
events_df = spark.table(T_EVENTS)
n_clean = events_df.count()
print(f"{T_EVENTS}: {n_clean:,} events ({n_clean / total_input:.1%} of the input rows), "
      f"{events_df.select('dyad').distinct().count():,} dyads")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 7 · Dyad-day sums (first step of the two-step aggregation)
# MAGIC
# MAGIC One row per dyad per day that had events. The row holds **sums**, not averages: event count, Σ mentions,
# MAGIC Σ(tone × mentions), Σ tone, Σ(tone × log(1 + mentions)), Σ log(1 + mentions), Goldstein, counts per `QuadClass`,
# MAGIC and material-conflict counts.
# MAGIC
# MAGIC Sums can be added up over any window (7 days, a week, 4 weeks) and divided at the end. That makes every window's
# MAGIC tone a true mentions-weighted mean over all its events:
# MAGIC
# MAGIC $$\text{tone}_{w} = \frac{\sum_{e \in w} \text{AvgTone}_e \cdot \text{NumMentions}_e}{\sum_{e \in w} \text{NumMentions}_e}$$
# MAGIC
# MAGIC Averaging daily averages instead would give a day with one article the same weight as a day with a thousand.
# MAGIC
# MAGIC `NumMentions` has a heavy tail: one viral event can dominate a dyad's week. So the table also carries the sums for
# MAGIC two alternatives:
# MAGIC - a **log-weighted** tone, with weight log(1 + mentions)
# MAGIC - the **unweighted** mean
# MAGIC
# MAGIC The model can compare the three.
# MAGIC
# MAGIC Material conflict is `QuadClass = 4`, which covers CAMEO root codes 15–20 (force posture, coercion, assault, fight,
# MAGIC mass violence).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (dyad-day aggregation). Reviewed and tested by Neel Patel.
save(dc.build_dyad_day(events_df), T_DYAD_DAY)
dyad_day_df = spark.table(T_DYAD_DAY)
dyad_day_rows = dyad_day_df.count()
print(f"{T_DYAD_DAY}: {dyad_day_rows:,} dyad-days")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 8 · Rolling 7-day tone per dyad (Spark SQL window function)
# MAGIC
# MAGIC **Frame: `RANGE BETWEEN 6 PRECEDING AND CURRENT ROW` over the day number.** This means "the 7 calendar days ending
# MAGIC today", however many of those days had events. A `ROWS` frame would take the last 7 *active* days, which for a
# MAGIC quiet dyad can stretch over several weeks. Days with no events need no filler rows: the `RANGE` frame measures
# MAGIC distance in days, not rows. The local test checks this on a dyad with a 6-day gap.
# MAGIC
# MAGIC **Ratio of window sums:** `SUM(sum_tone_x_mentions) OVER w / SUM(sum_mentions) OVER w`, the formula from step 7.
# MAGIC
# MAGIC **Repartition by dyad before the window.** A window `PARTITION BY dyad` needs all of a dyad's rows in one task.
# MAGIC Repartitioning by `dyad` explicitly:
# MAGIC 1. sets the partition count for this step, sized from the dyad-day row count with the same rule as step 2. The
# MAGIC    window input is much smaller than the raw events.
# MAGIC 2. lets Spark use that one exchange for the window instead of adding another. The plan lines printed below should
# MAGIC    show a single `hashpartitioning(dyad, …)` exchange feeding the `Window`.
# MAGIC
# MAGIC The rows-per-partition summary shows how evenly the dyads spread. One dyad is never split across partitions, so the
# MAGIC biggest dyad sets a floor on the largest partition. Notebook 05 studies that skew.
# MAGIC
# MAGIC Days before `FIRST_FULL_WINDOW_DAY` (the first complete day + 6) are computed but not saved: their window would
# MAGIC reach back before the first complete day.
# MAGIC
# MAGIC **Output for Andrew Lin (HBase):** `dyad_daily_index_*`, one row per dyad per active day. Its `row_key` is
# MAGIC `dyad#yyyyMMdd`, for example `CHN_USA#20261015`.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (repartition by dyad and rolling 7-day RANGE window). Reviewed and tested by Neel Patel.
WINDOW_PARTITIONS = dc.shuffle_partitions_for(dyad_day_rows)
sizes = dc.partition_sizes(dyad_day_df.repartition(WINDOW_PARTITIONS, "dyad"))
print(f"window partitions: {WINDOW_PARTITIONS} (from {dyad_day_rows:,} dyad-days); rows per partition: "
      f"{dc.size_summary(sizes)}")

print(dc.ROLLING_SQL.format(view="m3_dyad_day_v"))
daily = dc.rolling_daily_index(spark, dyad_day_df, WINDOW_PARTITIONS, FIRST_FULL_WINDOW_DAY)
for ln in dc.plan_lines(dc.explain_text(daily, "simple"), "Exchange", "Window"):
    print("  ", ln[:160])

save(daily, T_DAILY)
daily_df = spark.table(T_DAILY)
print(f"{T_DAILY}: {daily_df.count():,} dyad-days with a full 7-day window")
# COMMAND ----------
# MAGIC %md
# MAGIC Example: the most-reported dyad's daily rolling tone. `tone_wmean_day` is that day's own weighted tone, and
# MAGIC `tone_rolling7_wmean` is the 7-day index.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
top_dyad = (events_df.groupBy("dyad").count().orderBy(F.desc("count")).first() or {"dyad": None})["dyad"]
display(daily_df.where(F.col("dyad") == top_dyad).orderBy("event_date")
        .select("row_key", "event_date", "n_events", "tone_wmean_day", "tone_rolling7_wmean", "events_rolling7",
                "material_conflict_rolling7", "active_days_rolling7"))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 9 · Weekly feature table (Romin Gandhi)
# MAGIC
# MAGIC **Week:** Monday to Sunday by `SQLDATE`, keyed by `week_start`. Only the complete weeks from step 5 are used.
# MAGIC
# MAGIC **Which dyads:** dyads averaging at least `MIN_EVENTS_PER_WEEK` events a week over the **first half** of the weeks.
# MAGIC Judging activity over the whole period would let the test weeks decide what is in the data (selection leakage).
# MAGIC Romin Gandhi's training period must cover at least the first half of the weeks for this to hold.
# MAGIC
# MAGIC **Dense calendar:** every selected dyad × every complete week.
# MAGIC - In a week with no events, counts are 0 ("nothing reported" is a real observation) and tone is NULL (there is no
# MAGIC   tone to measure).
# MAGIC - Without the calendar, `LAG` would skip empty weeks and compare a week with one a month earlier, the same mistake
# MAGIC   a `ROWS` frame makes for days.
# MAGIC
# MAGIC **Features. All windows look backward only:**
# MAGIC
# MAGIC | Column | Meaning |
# MAGIC | --- | --- |
# MAGIC | `tone_wmean`, `tone_logw_mean`, `tone_mean` | the week's tone: mentions-weighted, log-weighted, unweighted |
# MAGIC | `tone_wmean_lag1`, `tone_change_1w` | last week's tone, and the change since then |
# MAGIC | `tone_trailing4_wmean` | weighted tone over the previous 4 weeks (ratio of sums), not including this week |
# MAGIC | `tone_drop_vs_trailing4` | `tone_wmean − tone_trailing4_wmean`. **Negative = tone dropped**, the signal in the research question |
# MAGIC | `material_conflict_events`, `conflict_share`, `material_conflict_lag1` | this week's conflict level, last week's level |
# MAGIC | `material_conflict_trailing4_mean/_std`, `n_events_trailing4_mean` | the dyad's own recent baseline, for defining a "sharp rise" |
# MAGIC | `weeks_of_history` | how many earlier weeks the trailing columns could use (fewer than 4 at the start) |
# MAGIC | `label_material_conflict_next_week`, `label_conflict_share_next_week` | **targets, not features** (`LEAD`). NULL in the last week |
# MAGIC
# MAGIC The `label_` columns hold next week's raw values. Romin Gandhi turns them into the "sharp rise" label, so the exact
# MAGIC definition stays with the model. Any scaling must be fitted on the training weeks only. `row_key` is `dyad#yyyyMMdd`
# MAGIC of `week_start`.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (dyad selection, dense dyad x week calendar and weekly features). Reviewed and tested by Neel Patel.
wsum = dc.weekly_sums(dyad_day_df, WEEK_STARTS)
selected = dc.select_dyads(wsum, WEEK_STARTS, SELECTION_FRACTION, MIN_EVENTS_PER_WEEK)
n_selected = selected.count()
sel_weeks = dc.selection_weeks(WEEK_STARTS, SELECTION_FRACTION)
print(f"{n_selected:,} dyads with >= {MIN_EVENTS_PER_WEEK} events/week on average over the first {len(sel_weeks)} "
      f"of {len(WEEK_STARTS)} weeks ({sel_weeks[0]}..{sel_weeks[-1] + dt.timedelta(days=6)})")

dense = dc.dense_weekly(spark, wsum, selected, WEEK_STARTS)
save(dc.weekly_features(spark, dense, WINDOW_PARTITIONS), T_WEEKLY)
weekly_df = spark.table(T_WEEKLY)
display(weekly_df.where(F.col("dyad") == top_dyad).orderBy("week_start"))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 10 · Checks
# MAGIC
# MAGIC These checks fail the run (rather than print a warning) if any output breaks its contract:
# MAGIC - The weekly table has exactly *dyads × weeks* rows, and every `row_key` is unique (in both output tables).
# MAGIC - There is no tone in a week without events.
# MAGIC - Labels are NULL only in the last week.
# MAGIC - **Conservation:** the selected dyads' events in the weekly table add up to the same total as the dyad-day table
# MAGIC   over the same weeks. Nothing is lost or double-counted by the calendar join.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
last_week = WEEK_STARTS[-1]
chk = weekly_df.agg(
    F.count(F.lit(1)).alias("rows"),
    F.countDistinct("row_key").alias("keys"),
    F.sum(F.when((F.col("n_events") == 0) & F.col("tone_wmean").isNotNull(), 1).otherwise(0)).alias("tone_without_events"),
    F.sum(F.when((F.col("week_start") == F.lit(last_week)) & F.col("label_material_conflict_next_week").isNotNull(), 1)
          .otherwise(0)).alias("label_in_last_week"),
    F.sum(F.when((F.col("week_start") < F.lit(last_week)) & F.col("label_material_conflict_next_week").isNull(), 1)
          .otherwise(0)).alias("missing_labels"),
    F.sum("n_events").alias("weekly_events")).first()
day_events = (dyad_day_df.join(selected.select("dyad"), "dyad")
              .where(F.col("event_date").between(F.lit(WEEK_STARTS[0]), F.lit(last_week + dt.timedelta(days=6))))
              .agg(F.sum("n_events")).first()[0] or 0)
daily_chk = daily_df.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("row_key").alias("keys")).first()

assert chk["rows"] == n_selected * len(WEEK_STARTS), (chk["rows"], n_selected, len(WEEK_STARTS))
assert chk["keys"] == chk["rows"], "weekly row_key must be unique"
assert chk["tone_without_events"] == 0 and chk["label_in_last_week"] == 0 and chk["missing_labels"] == 0
assert chk["weekly_events"] == day_events, (chk["weekly_events"], day_events)
assert daily_chk["keys"] == daily_chk["rows"], "daily row_key must be unique"
print(f"checks passed: weekly {chk['rows']:,} rows = {n_selected:,} dyads x {len(WEEK_STARTS)} weeks; "
      f"{chk['weekly_events']:,} events conserved; daily {daily_chk['rows']:,} unique row keys")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 11 · Run parameters and export
# MAGIC
# MAGIC The parameters of this run go into a one-row table. Notebooks 04 and 05 read the same N and complete days from it,
# MAGIC and the report quotes it.
# MAGIC
# MAGIC Each member has their own Free Edition workspace, so Romin Gandhi can't read this workspace's tables. The weekly feature
# MAGIC table is therefore also written as a single CSV file to the volume, to download from **Catalog → workspace → gdelt →
# MAGIC raw → exports/member3**. In sample mode the daily index is exported too, for Andrew Lin's HBase load on the local
# MAGIC cluster, which holds the same October sample.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
params = {
    "run_ts": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "sample_mode": SAMPLE_MODE,
    "events_source": EVENTS_SOURCE, "used_fallback": not use_member2,
    "range_start": RANGE_START, "range_end": RANGE_END, "rows_in_range": rows_in_range,
    "recency_days": RECENCY_DAYS, "recency_days_rule": auto_n,
    "eligible_rows": eligible_total, "kept_rows_in_window": kept_rows, "clean_events": n_clean,
    "first_day": str(FIRST_DAY), "last_day": str(LAST_DAY), "first_full_window_day": str(FIRST_FULL_WINDOW_DAY),
    "first_week": str(WEEK_STARTS[0]), "last_week": str(last_week), "n_weeks": len(WEEK_STARTS),
    "selected_dyads": n_selected, "min_events_per_week": MIN_EVENTS_PER_WEEK, "selection_fraction": SELECTION_FRACTION,
    "shuffle_partitions": SHUFFLE_PARTITIONS, "shuffle_partitions_status": shuffle_status,
    "window_partitions": WINDOW_PARTITIONS,
}
save(spark.createDataFrame(pd.DataFrame([params])), T_PARAMS)

os.makedirs(EXPORT_DIR, exist_ok=True)
weekly_csv = f"{EXPORT_DIR}/dyad_weekly_features{SUFFIX}.csv"
weekly_df.orderBy("dyad", "week_start").toPandas().to_csv(weekly_csv, index=False)
print(f"exported {weekly_csv}")
if SAMPLE_MODE:
    daily_csv = f"{EXPORT_DIR}/dyad_daily_index{SUFFIX}.csv"
    daily_df.orderBy("dyad", "event_date").toPandas().to_csv(daily_csv, index=False)
    print(f"exported {daily_csv}")
display(spark.table(T_PARAMS))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 12 · First look
# MAGIC
# MAGIC These tables are descriptive only and don't test the research question; that is the model's job (Romin Gandhi).
# MAGIC - The most-reported dyads, with country names from the lookup.
# MAGIC - The most common material-conflict event types, named through the broadcast-joined CAMEO event codes.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
names = F.broadcast(countries_df)
display(events_df.groupBy("dyad", "country_a", "country_b")
        .agg(F.count(F.lit(1)).alias("events"),
             (F.sum(F.col("avg_tone") * F.col("num_mentions")) / F.sum("num_mentions")).alias("tone_wmean"),
             F.count(F.when(F.col("quad_class") == 4, 1)).alias("material_conflict_events"))
        .join(names.select(F.col("code").alias("country_a"), F.col("name").alias("name_a")), "country_a", "left")
        .join(names.select(F.col("code").alias("country_b"), F.col("name").alias("name_b")), "country_b", "left")
        .select("dyad", "name_a", "name_b", "events", "tone_wmean", "material_conflict_events")
        .orderBy(F.desc("events")).limit(20))

display(events_df.where("quad_class = 4").groupBy("event_root_code", "event_root_desc").count()
        .orderBy(F.desc("count")))
# COMMAND ----------
# MAGIC %md
# MAGIC # 04 · Actor network: which states are most central (Neel Patel)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (edge list, degree, strength, normalised strength, PageRank, rankings). Reviewed and tested by Neel Patel.
# MAGIC
# MAGIC Builds a directed country-to-country graph from the clean dyadic events of notebook 03, and ranks the most central
# MAGIC states by four measures. There are two graphs: one over **all events**, and one over **material conflict only**
# MAGIC (`QuadClass = 4`).
# MAGIC
# MAGIC | Measure | What it says | How it is computed |
# MAGIC | --- | --- | --- |
# MAGIC | Degree (in / out / total) | how many different states a state interacts with | Spark SQL, `COUNT(DISTINCT partner)` |
# MAGIC | Strength (in / out / total) | how many events a state is involved in | Spark SQL, sum of edge weights |
# MAGIC | Normalised strength | share of all graph activity (`strength_share`), events per partner (`strength_per_partner`), and for the conflict graph the share of a state's own events that are material conflict (`conflict_share_of_activity`) | Spark SQL window over the graph |
# MAGIC | PageRank | how much attention a state receives from states that themselves receive attention | power iteration (below) |
# MAGIC
# MAGIC **Why not GraphFrames:** it needs a JAR, and Free Edition serverless can't install JAR libraries. Nothing here
# MAGIC needs it: degree and strength are plain aggregations, and PageRank is a short loop over an edge list of a few
# MAGIC thousand rows.
# MAGIC
# MAGIC **Descriptive only.** These measures cover the whole run period, so they must **not** be used as model features:
# MAGIC a feature for week *t* would then contain information from later weeks. The model's features are in
# MAGIC `dyad_weekly_features_*` (notebook 03).
# MAGIC
# MAGIC **Run notebook 03 first, in the same mode.** This notebook reads its clean events (`m3_dyad_events_*`) and run
# MAGIC parameters (`m3_run_params_*`), so both notebooks use the same events source, recency window and complete days.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 04 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# MAGIC %md
# MAGIC ## Setup and consistency check with notebook 03
# MAGIC
# MAGIC The events source is resolved with the same helper and the same widget as in 03. If it differs from the source
# MAGIC 03 recorded, the notebook stops. That happens, for example, when Dhairya Patel's table appeared after 03 ran. Mixing
# MAGIC sources between notebooks would make the report's numbers inconsistent, so re-run 03 first.
# MAGIC
# MAGIC Fixed settings:
# MAGIC - `DAMPING = 0.85`: the standard PageRank damping factor. 15 % of each step's rank is spread evenly over all states.
# MAGIC - `MIN_ACTIVITY_PER_DAY = 2`: the conflict-share ranking only includes states with at least 2 events per complete
# MAGIC   day on average, across all event types. Otherwise a state with 3 events, 2 of them conflict, would top the
# MAGIC   ranking at 67 %.
# MAGIC - `TOP_N = 15`: rows shown in each ranking.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
import datetime as dt
import pandas as pd
from pyspark.sql import functions as F
import dyad_common as dc

_dropdown("events_source", "auto", ["auto", "member2_clean", "bronze_fallback"], "Events source")

DAMPING = 0.85
MIN_ACTIVITY_PER_DAY = 2
TOP_N = 15

SUFFIX = "_sample" if SAMPLE_MODE else "_full"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}{SUFFIX}"
T_EVENTS, T_PARAMS = T("m3_dyad_events"), T("m3_run_params")          # written by notebook 03
T_EDGES, T_CENTRALITY = T("actor_edges"), T("actor_centrality")       # written here

def save(df, table):
    """Overwrite a result table. overwriteSchema lets a re-run with changed columns replace the old table cleanly."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

for t in (T_EVENTS, T_PARAMS):
    if not spark.catalog.tableExists(t):
        raise RuntimeError(f"{t} not found: run notebook 03 first with the same sample_mode")
P = spark.table(T_PARAMS).first().asDict()

src = dc.resolve_events_source(spark, dbutils.widgets.get("events_source"), EVENTS_CLEAN, EVENTS_BRONZE,
                               RANGE_START, RANGE_END)
print(dc.source_banner(src))
if src["source"] != P["events_source"]:
    raise RuntimeError(f"notebook 03 ran on {P['events_source']} but the current source is {src['source']}; "
                       f"re-run notebook 03 first so all notebooks use the same events")

complete_days = (dt.date.fromisoformat(P["last_day"]) - dt.date.fromisoformat(P["first_day"])).days + 1
MIN_ACTIVITY = MIN_ACTIVITY_PER_DAY * complete_days
lk = dc.load_lookups()
countries_df = spark.createDataFrame(sorted(lk["countries"].items()), "code STRING, name STRING")
print(f"using notebook 03's run of {P['run_ts']}: N = {P['recency_days']} days, complete days "
      f"{P['first_day']}..{P['last_day']} ({complete_days} days), {P['clean_events']:,} clean events; "
      f"conflict-share ranking needs >= {MIN_ACTIVITY:,} events")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Edge list (Spark SQL)
# MAGIC
# MAGIC Each edge is a directed pair of states (`src` = Actor1, the initiator; `dst` = Actor2, the target). Its weight is
# MAGIC the number of events. Unlike in notebook 03, direction is kept here, because "who acts on whom" is the point of a
# MAGIC network. Mentions are summed too, for reference. There are no self-loops, because 03 already dropped same-country
# MAGIC events.
# MAGIC
# MAGIC The aggregation runs over millions of events, so Spark does it. The result is a few thousand edges, small enough
# MAGIC for everything that follows.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
EDGES_SQL = """
SELECT 'all' AS graph, actor1_state AS src, actor2_state AS dst, COUNT(*) AS events, SUM(num_mentions) AS mentions
FROM m3_net_events_v
GROUP BY actor1_state, actor2_state
UNION ALL
SELECT 'material_conflict' AS graph, actor1_state, actor2_state, COUNT(*), SUM(num_mentions)
FROM m3_net_events_v
WHERE quad_class = 4
GROUP BY actor1_state, actor2_state
"""
spark.table(T_EVENTS).createOrReplaceTempView("m3_net_events_v")
save(spark.sql(EDGES_SQL), T_EDGES)
edges_df = spark.table(T_EDGES)
display(edges_df.groupBy("graph").agg(F.count(F.lit(1)).alias("edges"), F.sum("events").alias("events"),
                                      F.countDistinct("src").alias("states_with_out_edges"),
                                      F.countDistinct("dst").alias("states_with_in_edges")))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Degree, strength and normalised strength (Spark SQL)
# MAGIC
# MAGIC Every edge is counted at both ends: once as an *out* edge for `src`, and once as an *in* edge for `dst`. So:
# MAGIC - a state's **strength** is the number of events it takes part in;
# MAGIC - its **degree** is its number of distinct partners.
# MAGIC
# MAGIC Raw strength mostly measures how much a country is in the news, so the United States will lead almost every raw
# MAGIC ranking. The normalised columns correct for that in different ways:
# MAGIC - `strength_share`: the state's share of all activity in the graph. Sums to 1 per graph.
# MAGIC - `strength_per_partner`: events per distinct partner. Separates a few intense relationships from many light ones.
# MAGIC - `conflict_share_of_activity` (conflict graph only): the state's conflict strength divided by its strength in
# MAGIC   the all-events graph. In other words, what fraction of a state's interactions are material conflict, regardless
# MAGIC   of how much coverage it gets.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
CENTRALITY_SQL = """
WITH ends AS (
  SELECT graph, src AS country, dst AS partner, events, 'out' AS dir FROM m3_net_edges_v
  UNION ALL
  SELECT graph, dst AS country, src AS partner, events, 'in' AS dir FROM m3_net_edges_v
),
per_country AS (
  SELECT graph, country,
         COUNT(DISTINCT IF(dir = 'out', partner, NULL)) AS out_degree,
         COUNT(DISTINCT IF(dir = 'in', partner, NULL))  AS in_degree,
         COUNT(DISTINCT partner)                        AS degree,
         SUM(IF(dir = 'out', events, 0))                AS out_strength,
         SUM(IF(dir = 'in', events, 0))                 AS in_strength,
         SUM(events)                                    AS strength
  FROM ends
  GROUP BY graph, country
)
SELECT p.graph, p.country, p.out_degree, p.in_degree, p.degree, p.out_strength, p.in_strength, p.strength,
       p.strength / SUM(p.strength) OVER (PARTITION BY p.graph)              AS strength_share,
       p.strength / p.degree                                                 AS strength_per_partner,
       a.all_strength                                                        AS all_events_strength,
       CASE WHEN p.graph = 'material_conflict' THEN p.strength / a.all_strength END AS conflict_share_of_activity
FROM per_country p
LEFT JOIN (SELECT country AS a_country, strength AS all_strength FROM per_country WHERE graph = 'all') a
       ON p.country = a.a_country
"""
edges_df.createOrReplaceTempView("m3_net_edges_v")
measures_df = spark.sql(CENTRALITY_SQL)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · PageRank without GraphFrames
# MAGIC
# MAGIC **Weighted, directed PageRank.** At every step, each state passes 85 % of its rank to the states it acts on, in
# MAGIC proportion to the number of events. The other 15 % is spread evenly over all states. A state with no outgoing
# MAGIC edges spreads its rank evenly too, so the ranks always sum to 1. Steps repeat until the total change is below
# MAGIC 10⁻¹².
# MAGIC
# MAGIC **What a high PageRank means:** a state that is the *target* of many events, especially events started by states
# MAGIC that are themselves frequent targets. The out-strength column shows the most active *initiators*.
# MAGIC
# MAGIC **Where it runs.** The edge list has a few thousand rows over at most 233 states. Converging takes about 100 steps.
# MAGIC As Spark jobs that would be about 100 small jobs, where the per-job overhead on serverless costs far more than the
# MAGIC arithmetic. So the iteration runs on the driver, in plain Python, over the edge list Spark aggregated.
# MAGIC
# MAGIC **Showing the distributed version agrees.** The same update is also written as Spark DataFrame operations (one
# MAGIC join and one `groupBy` per step, `dc.pagerank_spark_steps`). It runs for 3 steps, and its result must match the
# MAGIC driver version after 3 steps to within 10⁻⁹. That shows the computation can be distributed exactly as written
# MAGIC if the graph grew.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (PageRank on the driver with Spark DataFrame cross-check). Reviewed and tested by Neel Patel.
pr_rows, check_rows = [], []
for graph in ["all", "material_conflict"]:
    g_df = edges_df.where(F.col("graph") == graph).select("src", "dst", F.col("events").cast("double").alias("weight"))
    edge_list = [(r["src"], r["dst"], r["weight"]) for r in g_df.collect()]
    if not edge_list:
        print(f"{graph}: no edges")
        continue
    ranks, iters, delta = dc.pagerank(edge_list, damping=DAMPING)
    pr_rows += [(graph, c, v) for c, v in ranks.items()]

    spark_3 = dc.pagerank_spark_steps(spark, g_df, damping=DAMPING, steps=3)
    driver_3, _, _ = dc.pagerank(edge_list, damping=DAMPING, max_iter=3, tol=0.0)
    max_diff = max(abs(spark_3[c] - driver_3[c]) for c in driver_3)
    assert max_diff < 1e-9, f"Spark and driver PageRank disagree by {max_diff}"
    assert abs(sum(ranks.values()) - 1) < 1e-9
    check_rows.append((graph, len(ranks), len(edge_list), iters, delta, max_diff))

display(pd.DataFrame(check_rows, columns=["graph", "states", "edges", "iterations", "final_l1_change",
                                          "spark_vs_driver_max_diff_after_3_steps"]))
pagerank_df = spark.createDataFrame(pd.DataFrame(pr_rows, columns=["graph", "country", "pagerank"]))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Rankings
# MAGIC
# MAGIC `RANK()` window functions rank each measure within each graph. Tied states share a rank. The conflict-share
# MAGIC rank only covers states above the activity threshold, and is NULL for the rest. Country names come from a
# MAGIC broadcast join to the CAMEO lookup.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
RANK_SQL = f"""
SELECT m.*, pr.pagerank,
       RANK() OVER (PARTITION BY m.graph ORDER BY pr.pagerank DESC)  AS rank_pagerank,
       RANK() OVER (PARTITION BY m.graph ORDER BY m.strength DESC)   AS rank_strength,
       RANK() OVER (PARTITION BY m.graph ORDER BY m.degree DESC)     AS rank_degree,
       CASE WHEN m.graph = 'material_conflict' AND m.all_events_strength >= {MIN_ACTIVITY}
            THEN RANK() OVER (PARTITION BY m.graph, (m.all_events_strength >= {MIN_ACTIVITY})
                              ORDER BY m.conflict_share_of_activity DESC) END AS rank_conflict_share
FROM m3_net_measures_v m
JOIN m3_net_pagerank_v pr ON m.graph = pr.graph AND m.country = pr.country
"""
measures_df.createOrReplaceTempView("m3_net_measures_v")
pagerank_df.createOrReplaceTempView("m3_net_pagerank_v")
names = F.broadcast(countries_df.select(F.col("code").alias("country"), F.col("name").alias("country_name")))
save(spark.sql(RANK_SQL).join(names, "country", "left"), T_CENTRALITY)
cent = spark.table(T_CENTRALITY)
print(f"{T_CENTRALITY}: {cent.count():,} rows")
# COMMAND ----------
# MAGIC %md
# MAGIC ### Most central states, all events
# MAGIC
# MAGIC Sorted by PageRank, with the raw and normalised strength shown alongside. Where a state ranks high on PageRank
# MAGIC but lower on strength, it receives attention from important states without being in the most events.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
show_cols = ["rank_pagerank", "country", "country_name", "pagerank", "strength", "rank_strength", "strength_share",
             "degree", "strength_per_partner", "out_strength", "in_strength"]
display(cent.where("graph = 'all'").orderBy("rank_pagerank", "country").select(*show_cols).limit(TOP_N))
# COMMAND ----------
# MAGIC %md
# MAGIC ### Most central states, material conflict
# MAGIC
# MAGIC The same ranking on the conflict-only graph, then the states whose interactions are most often material conflict,
# MAGIC among states above the activity threshold.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
display(cent.where("graph = 'material_conflict'").orderBy("rank_pagerank", "country").select(*show_cols).limit(TOP_N))
display(cent.where("rank_conflict_share IS NOT NULL").orderBy("rank_conflict_share", "country")
        .select("rank_conflict_share", "country", "country_name", "conflict_share_of_activity", "strength",
                "all_events_strength", "rank_pagerank").limit(TOP_N))
# COMMAND ----------
# MAGIC %md
# MAGIC ### Heaviest directed conflict edges
# MAGIC
# MAGIC The pairs behind the conflict rankings: who initiates the most material-conflict events against whom.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
src_names = countries_df.select(F.col("code").alias("src"), F.col("name").alias("src_name"))
dst_names = countries_df.select(F.col("code").alias("dst"), F.col("name").alias("dst_name"))
display(edges_df.where("graph = 'material_conflict'")
        .join(F.broadcast(src_names), "src", "left").join(F.broadcast(dst_names), "dst", "left")
        .select("src", "src_name", "dst", "dst_name", "events", "mentions")
        .orderBy(F.desc("events"), "src", "dst").limit(TOP_N))
# COMMAND ----------
# MAGIC %md
# MAGIC # 05 · Data skew and salting, before and after (Neel Patel)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (skew measurement, salting experiments, timings, conclusion). Reviewed and tested by Neel Patel.
# MAGIC
# MAGIC GDELT is dominated by a few countries. When rows are shuffled by actor country, every row with the same country
# MAGIC goes to the same partition, so one task gets the United States while the others get a few small countries. The
# MAGIC whole stage then waits for that one task. **Salting** splits each hot key into several sub-keys (`key`, `salt`),
# MAGIC so its rows spread over several partitions, and then combines the pieces in a second, much smaller step.
# MAGIC
# MAGIC This notebook measures that, honestly, on Databricks Free Edition:
# MAGIC
# MAGIC | Experiment | Before (unsalted) | After (salted) | Evidence |
# MAGIC | --- | --- | --- | --- |
# MAGIC | A · partition sizes | `repartition(P, key)` | `repartition(P, key, salt)` | rows per partition: max, median, max/median, largest share |
# MAGIC | B · aggregation | shuffle by key, aggregate | shuffle by (key, salt), partial aggregate, then combine per key | identical results (asserted), plans, wall time |
# MAGIC | C · join | sort-merge join on key (forced by a hint) | join on (key, salt), with the small side copied once per salt | identical results (asserted), plans, wall time |
# MAGIC
# MAGIC **Why these choices make the comparison real on serverless:**
# MAGIC - **No configs need changing.** Free Edition blocks many Spark configs and adaptive query execution (AQE) may not
# MAGIC   be switchable. Instead of disabling broadcast joins, a `shuffle_merge` **join hint** forces the sort-merge join.
# MAGIC   Instead of relying on `spark.sql.shuffle.partitions`, every shuffle here uses an explicit `repartition(P, ...)`,
# MAGIC   which AQE doesn't merge.
# MAGIC - **Partition sizes come from `spark_partition_id()`,** not the RDD API (which serverless doesn't have) and not the
# MAGIC   Spark UI (which may be missing).
# MAGIC - **Timings** use the `noop` sink: it runs the whole plan without collecting or storing anything. Each version runs
# MAGIC   once untimed, then several times alternating with the other. The median is reported.
# MAGIC - **Results are compared** between the salted and unsalted versions, so salting is shown not to change any number.
# MAGIC
# MAGIC Notebook 03 uses a separate partition-tuning step (shuffle partitions, repartition by dyad). This notebook is only
# MAGIC about skew.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 05 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC - `DEMO_PARTITIONS = 64`: every shuffle in the demo uses 64 partitions. With about 250 country codes, a perfectly
# MAGIC   balanced shuffle would put about 1/64 (1.6 %) of rows in each partition, so one hot key stands out clearly.
# MAGIC - `timing_runs` widget: timed runs per version, after one untimed warm-up each. 3 is enough for a median and keeps
# MAGIC   the sample-mode Run All short.
# MAGIC
# MAGIC The events source is chosen with the same helper and widget as notebook 03.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
import pandas as pd
from pyspark.sql import functions as F
import dyad_common as dc

_dropdown("events_source", "auto", ["auto", "member2_clean", "bronze_fallback"], "Events source")
_dropdown("timing_runs", "3", ["1", "2", "3", "4", "5"], "Timed runs per version")
TIMING_RUNS = int(dbutils.widgets.get("timing_runs"))
DEMO_PARTITIONS = 64

SUFFIX = "_sample" if SAMPLE_MODE else "_full"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}{SUFFIX}"
T_SKEW_INPUT, T_SKEW_RESULTS = T("m3_skew_input"), T("m3_skew_results")
T_EVENTS = T("m3_dyad_events")   # notebook 03's clean events, used only for the dyad comparison in experiment A

def save(df, table):
    """Overwrite a result table. overwriteSchema lets a re-run with changed columns replace the old table cleanly."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

def conf_get(key):
    try:
        return spark.conf.get(key)
    except Exception as exc:
        return f"<not readable: {type(exc).__name__}>"

src = dc.resolve_events_source(spark, dbutils.widgets.get("events_source"), EVENTS_CLEAN, EVENTS_BRONZE,
                               RANGE_START, RANGE_END)
print(dc.source_banner(src))
for k in ["spark.sql.adaptive.enabled", "spark.sql.adaptive.skewJoin.enabled",
          "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
          "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"]:
    print(f"{k} = {conf_get(k)}")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Demo input: one narrow row per event with an actor-1 country
# MAGIC
# MAGIC The skewed key is `Actor1CountryCode`, the country of the actor who starts the event. All events in range with a
# MAGIC country code and valid numbers are kept, typed with the same `try_cast` helper as notebook 03. Rows without a
# MAGIC country are left out: their NULL key would form a second hot partition, which is a different problem (fixed by
# MAGIC filtering, not salting).
# MAGIC
# MAGIC The four columns are written to a Delta table once. Every timed run then reads the same narrow input, and the
# MAGIC timings measure the shuffle rather than re-parsing the raw strings.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Neel Patel.
skew_input = (dc.typed_in_range(src)
              .where("actor1_country IS NOT NULL AND event_id IS NOT NULL AND num_mentions IS NOT NULL "
                     "AND avg_tone IS NOT NULL")
              .select(F.col("actor1_country").alias("key"), "event_id", "num_mentions", "avg_tone"))
save(skew_input, T_SKEW_INPUT)
inp = spark.table(T_SKEW_INPUT)
n_rows = inp.count()
print(f"{T_SKEW_INPUT}: {n_rows:,} events")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · How skewed is the key, and which keys get salted
# MAGIC
# MAGIC A key is **hot** if it holds more than one partition's fair share of rows (1/64). Each hot key gets
# MAGIC `ceil(share × 64)` salt buckets, enough to cut each piece down to about one fair share. For example, a key holding
# MAGIC 20 % of rows gets 13 buckets. All other keys keep a single bucket (`salt = 0`), so salting adds no work for them.
# MAGIC
# MAGIC The salt is `pmod(xxhash64(event_id), buckets)`. It is a hash, not `rand()`, so a re-run or a retried task sends
# MAGIC every row to the same bucket.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (hot-key detection and salt buckets). Reviewed and tested by Neel Patel.
key_counts = {r["key"]: r["count"] for r in inp.groupBy("key").count().collect()}
salts = dc.hot_key_salts(key_counts, DEMO_PARTITIONS)
top = sorted(key_counts.items(), key=lambda kv: -kv[1])[:10]
display(pd.DataFrame([(k, c, c / n_rows, salts.get(k, 1)) for k, c in top],
                     columns=["key", "rows", "share", "salt_buckets"]))
print(f"{len(key_counts)} distinct keys; fair share per partition = 1/{DEMO_PARTITIONS} = {1 / DEMO_PARTITIONS:.2%}; "
      f"hot keys salted: {salts}")
salted_inp = dc.add_salt(inp, spark, salts)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Experiment A: rows per partition, before and after
# MAGIC
# MAGIC The same rows are shuffled into 64 partitions twice: by `key` (before), and by (`key`, `salt`) (after). The
# MAGIC partitions are then counted with `spark_partition_id()`.
# MAGIC - **max/median** says how much longer the slowest task has to work than a typical one.
# MAGIC - **largest share** is the fraction of all rows that one task processes.
# MAGIC - **non-empty partitions** counts partitions that received any rows. With about 250 keys hashed into 64
# MAGIC   partitions, some stay empty before salting; salting spreads the hot keys over more of them.
# MAGIC
# MAGIC For context, the last row partitions notebook 03's clean events by **dyad**, the key its window functions use.
# MAGIC Spreading a country over all its dyads already breaks up most of the country skew, which is why 03 doesn't need
# MAGIC salting.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (experiment A: rows per partition before and after salting). Reviewed and tested by Neel Patel.
before_sizes = dc.partition_sizes(inp.repartition(DEMO_PARTITIONS, "key"))
after_sizes = dc.partition_sizes(salted_inp.repartition(DEMO_PARTITIONS, "key", "salt"))
summary_rows = [("before: key", dc.size_summary(before_sizes)), ("after: key + salt", dc.size_summary(after_sizes))]
if spark.catalog.tableExists(T_EVENTS):
    summary_rows.append(("context: 03 events by dyad",
                         dc.size_summary(dc.partition_sizes(spark.table(T_EVENTS).repartition(DEMO_PARTITIONS, "dyad")))))
part_pd = pd.DataFrame([{"partitioning": name, **s} for name, s in summary_rows])
display(part_pd)
print("largest 5 partitions before:", before_sizes[:5])
print("largest 5 partitions after: ", after_sizes[:5])
A_BEFORE, A_AFTER = dc.size_summary(before_sizes), dc.size_summary(after_sizes)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Experiment B: aggregation per country
# MAGIC
# MAGIC Per-country event count, Σ mentions and Σ(tone × mentions):
# MAGIC - **Before:** shuffle by `key`, then aggregate. Because the data is already partitioned by `key`, Spark adds no
# MAGIC   second shuffle, and the task holding the hot key does all of its aggregation alone.
# MAGIC - **After:** shuffle by (`key`, `salt`), aggregate per (`key`, `salt`), then combine the at most a few dozen
# MAGIC   partial rows per key in a second, tiny shuffle.
# MAGIC
# MAGIC Both versions must return identical numbers. The plan lines show the extra small exchange salting adds.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (experiment B: unsalted vs two-stage salted aggregation). Reviewed and tested by Neel Patel.
def agg_unsalted():
    return (inp.repartition(DEMO_PARTITIONS, "key").groupBy("key")
            .agg(F.count(F.lit(1)).alias("events"), F.sum("num_mentions").alias("mentions"),
                 F.sum(F.col("avg_tone") * F.col("num_mentions")).alias("tone_x_mentions")))

def agg_salted():
    partial = (salted_inp.repartition(DEMO_PARTITIONS, "key", "salt").groupBy("key", "salt")
               .agg(F.count(F.lit(1)).alias("events"), F.sum("num_mentions").alias("mentions"),
                    F.sum(F.col("avg_tone") * F.col("num_mentions")).alias("tone_x_mentions")))
    return partial.groupBy("key").agg(F.sum("events").alias("events"), F.sum("mentions").alias("mentions"),
                                      F.sum("tone_x_mentions").alias("tone_x_mentions"))

u = {r["key"]: r for r in agg_unsalted().collect()}
s = {r["key"]: r for r in agg_salted().collect()}
assert u.keys() == s.keys()
for k in u:
    assert u[k]["events"] == s[k]["events"] and u[k]["mentions"] == s[k]["mentions"], k
    assert abs(u[k]["tone_x_mentions"] - s[k]["tone_x_mentions"]) <= 1e-6 * max(1.0, abs(u[k]["tone_x_mentions"])), k
print(f"experiment B: salted and unsalted results identical for all {len(u)} keys")
for name, fn in [("before", agg_unsalted), ("after", agg_salted)]:
    print(f"{name}:")
    for ln in dc.plan_lines(dc.explain_text(fn(), "simple"), "Exchange", "HashAggregate"):
        print("   ", ln[:150])
# COMMAND ----------
# MAGIC %md
# MAGIC ## 5 · Experiment C: sort-merge join on the hot key
# MAGIC
# MAGIC Each event is joined to its country's average tone, and its deviation from that average is computed.
# MAGIC - The country table is tiny, so Spark would normally broadcast it, and a broadcast join has no shuffle and so no
# MAGIC   skew. The `shuffle_merge` hint forces a **sort-merge join**: the shuffle-based join used when both sides are large.
# MAGIC - **Before:** both sides are partitioned by `key` into 64 partitions.
# MAGIC - **After:** the events are partitioned by (`key`, `salt`), and the country table is copied once per salt bucket
# MAGIC   of its key, so every (`key`, `salt`) piece still finds its match.
# MAGIC - Row count and Σ deviation must match exactly.
# MAGIC
# MAGIC **About AQE.** AQE's automatic skew-join handling only splits a partition that is more than
# MAGIC `skewedPartitionFactor` × the median **and** larger than `skewedPartitionThresholdInBytes` (256 MB by default;
# MAGIC printed in the setup cell). The demo partitions are far smaller than 256 MB, so AQE's skew handling shouldn't kick
# MAGIC in, and the "before" join should run with its skew intact. On Databricks the final adaptive plan isn't visible
# MAGIC through `explain()`, so the partition sizes in experiment A are the direct evidence.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (experiment C: sort-merge join with and without salting). Reviewed and tested by Neel Patel.
key_tone = inp.groupBy("key").agg((F.sum(F.col("avg_tone") * F.col("num_mentions")) / F.sum("num_mentions"))
                                  .alias("key_tone"))
salted_key_tone = dc.explode_salts(key_tone, spark, salts)

def join_unsalted():
    return (inp.repartition(DEMO_PARTITIONS, "key")
            .join(key_tone.repartition(DEMO_PARTITIONS, "key").hint("shuffle_merge"), "key")
            .select("key", (F.col("avg_tone") - F.col("key_tone")).alias("tone_dev")))

def join_salted():
    return (salted_inp.repartition(DEMO_PARTITIONS, "key", "salt")
            .join(salted_key_tone.repartition(DEMO_PARTITIONS, "key", "salt").hint("shuffle_merge"), ["key", "salt"])
            .select("key", (F.col("avg_tone") - F.col("key_tone")).alias("tone_dev")))

cu = join_unsalted().agg(F.count(F.lit(1)).alias("n"), F.sum("tone_dev").alias("dev")).first()
cs = join_salted().agg(F.count(F.lit(1)).alias("n"), F.sum("tone_dev").alias("dev")).first()
assert cu["n"] == cs["n"] == n_rows, (cu["n"], cs["n"], n_rows)
assert abs(cu["dev"] - cs["dev"]) <= 1e-6 * max(1.0, abs(cu["dev"])), (cu["dev"], cs["dev"])
print(f"experiment C: both joins return {cu['n']:,} rows and the same total deviation ({cu['dev']:.6f})")
for name, fn in [("before", join_unsalted), ("after", join_salted)]:
    plan = dc.explain_text(fn(), "simple")
    print(f"{name}: sort-merge join in plan = {'SortMergeJoin' in plan}")
    for ln in dc.plan_lines(plan, "Exchange", "Join"):
        print("   ", ln[:150])
# COMMAND ----------
# MAGIC %md
# MAGIC ## 6 · Timings
# MAGIC
# MAGIC Each version runs once untimed (a warm-up), then `TIMING_RUNS` times, alternating with the other version.
# MAGIC Wall-clock seconds are measured around a `noop` write, which runs every stage of the plan and stores nothing.
# MAGIC Serverless compute is shared and its size is fixed, so single timings are noisy. Look at the median, and treat
# MAGIC differences under about 10 % as noise.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (alternating noop timings). Reviewed and tested by Neel Patel.
sink = {}
def timed(fn):
    return lambda: sink.setdefault("mode", dc.run_noop(fn()))

t_agg = dc.time_alternating({"before": timed(agg_unsalted), "after": timed(agg_salted)}, runs=TIMING_RUNS)
t_join = dc.time_alternating({"before": timed(join_unsalted), "after": timed(join_salted)}, runs=TIMING_RUNS)
print(f"execution via: {sink.get('mode')}")
for exp, t in [("B aggregation", t_agg), ("C join", t_join)]:
    print(f"{exp}: before {[round(x, 2) for x in t['before']]} s, after {[round(x, 2) for x in t['after']]} s")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 7 · Results and conclusion
# MAGIC
# MAGIC The table is saved for the report. The conclusion is generated from the measured numbers, never written in
# MAGIC advance:
# MAGIC - Salting gets credit for a speed-up only if the median time drops by at least 10 %.
# MAGIC - Within ±10 % it says the time barely changed; more than 10 % slower, it says salting made it slower.
# MAGIC   In both cases it explains why that is expected at this data size, and that the evened-out partitions are the finding.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (generated conclusion and results table). Reviewed and tested by Neel Patel.
def verdict(exp, before_s, after_s):
    change = (after_s - before_s) / before_s if before_s else 0.0
    balance = (f"Salting cut the largest partition from {A_BEFORE['max']:,} to {A_AFTER['max']:,} rows "
               f"(max/median {A_BEFORE['max_over_median']} -> {A_AFTER['max_over_median']}; largest task's share "
               f"{A_BEFORE['largest_share']:.1%} -> {A_AFTER['largest_share']:.1%}).")
    why = ("At this data size even the largest partition is processed quickly, so the fixed cost of salting (an extra "
           "small shuffle, or copies of the small side) outweighs the gain, and timings on shared serverless compute "
           "vary from run to run. The partition-level evening-out is the finding; a speed-up would only appear once "
           "the hot partition is large enough to dominate the stage.")
    if change <= -0.10:
        timing = f"The {exp} also got faster: median {before_s:.2f} s -> {after_s:.2f} s ({change:+.0%})."
    elif change < 0.10:
        timing = f"The {exp}'s wall time barely changed (median {before_s:.2f} s -> {after_s:.2f} s, {change:+.0%}). {why}"
    else:
        timing = f"The {exp} got slower with salting (median {before_s:.2f} s -> {after_s:.2f} s, {change:+.0%}). {why}"
    return f"{balance} {timing}"

result_rows = []
for exp, t in [("B aggregation", t_agg), ("C join", t_join)]:
    mb, ma = dc.median(t["before"]), dc.median(t["after"])
    for variant, summ, med, runs in [("before (key)", A_BEFORE, mb, t["before"]),
                                     ("after (key + salt)", A_AFTER, ma, t["after"])]:
        result_rows.append({"experiment": exp, "variant": variant, "rows": n_rows, "nonempty_partitions": summ["nonempty_partitions"],
                            "max_rows": summ["max"], "median_rows": float(summ["median"]),
                            "max_over_median": summ["max_over_median"], "largest_share": summ["largest_share"],
                            "median_seconds": med, "run_seconds": ", ".join(f"{x:.3f}" for x in runs),
                            "hot_keys": str(dict(sorted(salts.items(), key=lambda kv: -kv[1]))), "execution": sink.get("mode"),
                            "conclusion": verdict(exp.split(" ", 1)[1], mb, ma)})
results_pd = pd.DataFrame(result_rows)
save(spark.createDataFrame(results_pd), T_SKEW_RESULTS)
display(results_pd.drop(columns=["conclusion"]))
for exp in ["B aggregation", "C join"]:
    print(f"{exp}: {results_pd.loc[results_pd['experiment'] == exp, 'conclusion'].iloc[0]}\n")
# COMMAND ----------
# MAGIC %md
# MAGIC # 06 · Escalation prediction model (Romin Gandhi)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (label, time split, class weights, CrossValidator tuning, evaluation, model save, lead-lag, backtest, learning curve). Reviewed and tested by Romin Gandhi.
# MAGIC
# MAGIC **Research question:** does news tone lead conflict? Neel Patel's weekly table gives, for every active pair of states
# MAGIC (a *dyad*) and every complete week, the week's tone, conflict counts and the dyad's own recent history. This notebook
# MAGIC asks: **from what is known at the end of week *t*, can we predict a sharp rise in the dyad's material conflict in
# MAGIC week *t + 1*?** It then checks whether tone changes come before conflict changes (lead-lag), looks at the model around
# MAGIC the biggest rises it had to predict (backtest), and measures how much more data would help (learning curve).
# MAGIC
# MAGIC | Step | What happens | Output |
# MAGIC | --- | --- | --- |
# MAGIC | 1 | Read Neel Patel's weekly feature table (or its CSV export) | |
# MAGIC | 2 | Define the "sharp rise" label and the naive baseline; build the model input | `m4_model_input_*` |
# MAGIC | 3 | Time-based split, class weights, cross-validation folds | |
# MAGIC | 4 | Tune logistic regression, random forest and GBT with `CrossValidator` + `ParamGridBuilder` | |
# MAGIC | 5 | Evaluate every model and the baseline on the test weeks | `m4_model_results_*`, `m4_test_predictions_*` |
# MAGIC | 6 | Save the best `PipelineModel` for Andrew Lin; feature weights | model folder in the volume, `m4_feature_weights_*` |
# MAGIC | 7 | Lead-lag: tone change vs conflict change at different week offsets | `m4_lead_lag_*` |
# MAGIC | 8 | Backtest around the largest rises in the test weeks (plus any events listed by hand) | `m4_backtest_*` |
# MAGIC | 9 | Learning curve: score vs training-set size | `m4_learning_curve_*` |
# MAGIC | 10 | Run parameters | `m4_run_params_*` |
# MAGIC
# MAGIC **Sample and full runs write to different tables** (suffix `_sample` or `_full`), like notebook 03, so a sample-mode
# MAGIC Run All never overwrites the full-data results. The sample month has only 3 complete weeks, so sample-mode scores are a
# MAGIC smoke test that the pipeline runs, not results. **Quote only the `_full` tables in the report.**
# MAGIC
# MAGIC The logic lives in `model_common.py` next to this notebook, so `tests/test_model_local.py` checks the same code
# MAGIC locally on hand-made rows. This notebook explains each step and runs it.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 06 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# MAGIC %md
# MAGIC ## Setup: settings and output names
# MAGIC
# MAGIC | Setting | Value | Why |
# MAGIC | --- | --- | --- |
# MAGIC | `TEST_FRACTION` | 0.25 | The most recent quarter of the labeled weeks is the test set: about 3 months on the full year |
# MAGIC | `GAP_WEEKS` | 1 | One week between train and test is dropped: the last training week's label *is* the first test week's count |
# MAGIC | `NUM_FOLDS` | 3 | Cross-validation folds inside the training weeks. Each fold is a contiguous block of weeks |
# MAGIC | `CV_PARALLELISM` | 4 | Grid points fitted at the same time. The data is small, so this mostly hides per-job overhead |
# MAGIC | `BACKTEST_EVENTS` | empty | Optional real events to look at, as `(dyad, date, description)`. The dyad is the two codes sorted, e.g. `ISR_PSE` |
# MAGIC
# MAGIC The label settings (`RISE_RATIO`, `MIN_RISE`, `BASELINE_WEEKS`) live in `model_common.py`, because the local test
# MAGIC checks them by hand. They are printed below and saved in the run parameters.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (settings, output names, save helper). Reviewed and tested by Romin Gandhi.
import datetime as dt
import json
import math
import os
import pandas as pd
from pyspark.sql import functions as F
import model_common as mc

TEST_FRACTION = 0.25
GAP_WEEKS = 1
NUM_FOLDS = 3
CV_PARALLELISM = 4
SEED = 42
SELECTION_FRACTION = 0.5     # Neel Patel picks dyads on the first half of the weeks; training must cover them
LEAD_LAG_MAX = 4             # weeks either side
BACKTEST_TOP_N = 5           # largest rises in the test weeks to plot
BACKTEST_WINDOW_WEEKS = 4    # weeks shown either side of each backtest week
BACKTEST_EVENTS = []         # e.g. [("AAA_BBB", "2026-08-12", "what happened")]; any date inside the week works

SUFFIX = "_sample" if SAMPLE_MODE else "_full"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}{SUFFIX}"
T_WEEKLY_IN = T("dyad_weekly_features")                                  # written by 03_dyad_tone_index
CSV_IN = f"{VOLUME_ROOT}/exports/member3/dyad_weekly_features{SUFFIX}.csv"  # Neel Patel's export, for other workspaces
T_INPUT, T_RESULTS, T_PRED = T("m4_model_input"), T("m4_model_results"), T("m4_test_predictions")
T_WEIGHTS, T_LEADLAG, T_BACKTEST = T("m4_feature_weights"), T("m4_lead_lag"), T("m4_backtest")
T_CURVE, T_PARAMS = T("m4_learning_curve"), T("m4_run_params")
MODEL_PATH = f"{VOLUME_ROOT}/models/m4_escalation_model{SUFFIX}"

# On serverless (Spark Connect), Spark ML caches the training data during fitting and CrossValidator, and it
# refuses to run unless SPARKML_TEMP_DFS_PATH points at a Unity Catalog volume folder.
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this setting. Reviewed and tested by Nick Kunde-Lenny.
SPARKML_TMP = f"{VOLUME_ROOT}/tmp/sparkml"
os.makedirs(SPARKML_TMP, exist_ok=True)
os.environ["SPARKML_TEMP_DFS_PATH"] = SPARKML_TMP

def save(df, table):
    """Overwrite a result table. overwriteSchema lets a re-run with changed columns replace the old table cleanly."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

print(f"SAMPLE_MODE={SAMPLE_MODE}  outputs end in '{SUFFIX}'  model -> {MODEL_PATH}")
print(f"label: next week's material conflict >= max({mc.RISE_RATIO} x baseline, baseline + {mc.MIN_RISE}), "
      f"baseline = mean of this week and the {mc.BASELINE_WEEKS - 1} before")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Input: Neel Patel's weekly feature table
# MAGIC
# MAGIC One row per selected dyad per complete Monday-to-Sunday week (`week_start`), on a **dense calendar**: a week with no
# MAGIC events is still a row, with 0 counts and NULL tone. The table and its rules are described in
# MAGIC `docs/handoff-member3-features.md`.
# MAGIC
# MAGIC In a full Run All, notebook 03 has just written the table in this workspace. Each of us also has our own Free
# MAGIC Edition workspace, so if the table isn't here, the notebook reads Neel Patel's CSV export from the volume instead (dates
# MAGIC arrive as `yyyy-MM-dd` text and are turned back into dates).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (weekly-table input with CSV fallback and column check). Reviewed and tested by Romin Gandhi.
if spark.catalog.tableExists(T_WEEKLY_IN):
    weekly, INPUT_SOURCE = spark.table(T_WEEKLY_IN), T_WEEKLY_IN
elif os.path.exists(CSV_IN):
    weekly = (spark.read.option("header", True).option("inferSchema", True).csv(CSV_IN)
              .withColumn("week_start", F.to_date("week_start")).withColumn("week_end", F.to_date("week_end")))
    INPUT_SOURCE = CSV_IN
else:
    raise RuntimeError(f"No weekly features: run 03_dyad_tone_index first with sample_mode={str(SAMPLE_MODE).lower()}, "
                       f"or upload Neel Patel's dyad_weekly_features{SUFFIX}.csv to {CSV_IN}")

needed = {"row_key", "dyad", "country_a", "country_b", "week_start", mc.LABEL_SOURCE} | set(mc.FEATURES)
missing = sorted(needed - {"conflict_baseline4"} - set(weekly.columns))  # conflict_baseline4 is added in step 2
if missing:
    raise RuntimeError(f"{INPUT_SOURCE} is missing columns {missing}; check them against Neel Patel's handoff note")

shape = weekly.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("dyad").alias("dyads"),
                   F.countDistinct("week_start").alias("weeks"), F.min("week_start").alias("first"),
                   F.max("week_start").alias("last")).first()
print(f"input: {INPUT_SOURCE}")
print(f"  {shape['rows']:,} rows = {shape['dyads']:,} dyads x {shape['weeks']} weeks ({shape['first']}..{shape['last']})")
assert shape["rows"] == shape["dyads"] * shape["weeks"], "expected a dense dyad x week calendar"
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · The label: a sharp rise in material conflict next week
# MAGIC
# MAGIC Material conflict is `QuadClass = 4` (CAMEO root codes 15–20). For dyad *d* and week *t*:
# MAGIC
# MAGIC $$\text{baseline}_t = \text{mean material-conflict count over weeks } t-3 \ldots t$$
# MAGIC $$\text{label}_t = 1 \iff \text{conflict}_{t+1} \ge \max(1.5 \cdot \text{baseline}_t,\ \text{baseline}_t + 3)$$
# MAGIC
# MAGIC - **Relative to the dyad's own level.** A rise from 100 to 120 is normal noise for a large dyad; a rise from 2 to 12
# MAGIC   is not. The 1.5× ratio scales with the dyad.
# MAGIC - **With a minimum of 3 events.** Without it, 0 → 1 on a quiet dyad would count as a 50 %+ escalation.
# MAGIC - **The baseline includes week *t*** and only weeks before it. It is never NULL (even in the first week, which
# MAGIC   matters in sample mode) and it never sees week *t + 1*. It is also given to the model as a feature.
# MAGIC - The rows are a dense calendar, so "the 3 weeks before" are calendar weeks, not the last 3 weeks with events.
# MAGIC - The last week has no next week inside the range, so its label is NULL and it is never trained or tested on.
# MAGIC
# MAGIC **Naive baseline ("next week looks like this week").** Predict next week's count = this week's count, then apply the
# MAGIC same rule. It predicts a rise whenever this week's count already clears the threshold. Its margin (this week's count
# MAGIC minus the threshold) ranks rows for its PR curve.
# MAGIC
# MAGIC **Features.** Every backward-looking column of Neel Patel's table plus the baseline (24 in all): this week's tone
# MAGIC three ways, its change from last week and from the trailing 4 weeks (`tone_drop_vs_trailing4`, the research
# MAGIC question's signal), Goldstein, the four `QuadClass` counts, mentions, and the dyad's trailing conflict history.
# MAGIC Heavy-tailed counts get `log1p`, a fixed formula with nothing fitted, so applying it before the split leaks nothing.
# MAGIC **Never features:** the `label_` columns (next week's values), the ids, and the actor-network centrality (computed
# MAGIC over the whole period, which would leak later weeks into earlier rows).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (label, naive baseline and model input table). Reviewed and tested by Romin Gandhi.
save(mc.model_frame(mc.add_label(weekly)), T_INPUT)
data = spark.table(T_INPUT)

label_rate = data.agg(F.count("label").alias("labeled"), F.sum("label").alias("pos")).first()
print(f"{T_INPUT}: {label_rate['labeled']:,} labeled rows, {int(label_rate['pos'] or 0):,} sharp rises "
      f"({(label_rate['pos'] or 0) / max(label_rate['labeled'], 1):.1%})")
display(data.where("label IS NOT NULL").groupBy("week_start")
        .agg(F.count(F.lit(1)).alias("rows"), F.avg("label").alias("rise_rate")).orderBy("week_start"))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Time-based split, class weights and folds
# MAGIC
# MAGIC **Split by `week_start`, never randomly.** A random split would let the model train on week *t + 1* and be tested on
# MAGIC week *t* of the same dyad. Here every test week is later than every training week:
# MAGIC
# MAGIC `| training weeks (oldest) | 1 gap week (dropped) | test weeks (most recent 25 %) |`
# MAGIC
# MAGIC - **The gap week.** The last training week's label is the first test week's conflict count, so that week is dropped
# MAGIC   (handoff rule 4). In sample mode there are only 2 labeled weeks, so the gap is skipped and the notebook says so.
# MAGIC - **Training covers Neel Patel's dyad-selection weeks.** Neel Patel chose the dyads on the first half of the weeks, so the
# MAGIC   training period must include all of them. Otherwise the test weeks would have influenced which dyads are in the
# MAGIC   data. This is checked (an error in full mode, a warning in sample mode, which only has 3 weeks).
# MAGIC
# MAGIC **Class imbalance.** Sharp rises are rare. Each training row gets a weight so both classes carry half the total
# MAGIC weight: positives `n / (2 · n_pos)`, negatives `n / (2 · n_neg)`, computed on the training weeks only. All three
# MAGIC classifiers take it through `weightCol`. The metrics are **not** weighted, so they reflect the real class balance.
# MAGIC
# MAGIC **Folds for `CrossValidator`.** Instead of random folds, the `fold` column splits the training weeks into 3 contiguous
# MAGIC blocks (`foldCol`), so one week's rows are never on both sides of a fold. With fewer training weeks than folds (sample
# MAGIC mode), folds fall back to a hash of the dyad, so the code path still runs.
# MAGIC
# MAGIC **Imputation and scaling** are stages *inside* the pipeline (step 4), so their medians, means and standard deviations
# MAGIC are fitted on the training folds only. A feature that is entirely NULL in the training weeks can't be imputed and is
# MAGIC dropped. In sample mode that's the trailing columns, because the only training week is the first week.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (time split, gap week, selection check, class weights, folds). Reviewed and tested by Romin Gandhi.
labeled_weeks = sorted(r[0] for r in data.where("label IS NOT NULL").select("week_start").distinct().collect())
all_weeks = sorted(r[0] for r in data.select("week_start").distinct().collect())
split = mc.time_split(labeled_weeks, TEST_FRACTION, GAP_WEEKS)
TRAIN_WEEKS, GAP, TEST_WEEKS = split["train"], split["gap"], split["test"]

selection_weeks = max(1, math.ceil(len(all_weeks) * SELECTION_FRACTION))
covers_selection = len(TRAIN_WEEKS) >= selection_weeks
msg = (f"training weeks ({len(TRAIN_WEEKS)}) must cover Neel Patel's {selection_weeks} dyad-selection weeks "
       f"({all_weeks[0]}..{all_weeks[selection_weeks - 1]})")
if not covers_selection and not SAMPLE_MODE:
    raise RuntimeError(msg)

train = data.where(F.col("week_start").isin(TRAIN_WEEKS) & F.col("label").isNotNull())
test = data.where(F.col("week_start").isin(TEST_WEEKS) & F.col("label").isNotNull())
train, (W_POS, W_NEG, N_POS, N_NEG) = mc.with_class_weight(train)
train, FOLD_HOW = mc.with_folds(spark, train, TRAIN_WEEKS, NUM_FOLDS)
FEATURES, DROPPED = mc.usable_features(train)

test_counts = test.agg(F.count(F.lit(1)).alias("n"), F.sum("label").alias("pos")).first()
print(f"train {TRAIN_WEEKS[0]}..{TRAIN_WEEKS[-1]} ({len(TRAIN_WEEKS)} weeks): {N_POS + N_NEG:,} rows, {N_POS:,} rises "
      f"({N_POS / max(N_POS + N_NEG, 1):.1%})")
print(f"gap   {', '.join(map(str, GAP)) or 'none'}{'  (skipped: too few weeks)' if split['gap_skipped'] else ''}")
print(f"test  {TEST_WEEKS[0]}..{TEST_WEEKS[-1]} ({len(TEST_WEEKS)} weeks): {test_counts['n']:,} rows, "
      f"{int(test_counts['pos'] or 0):,} rises")
print(f"class weights: rise {W_POS:.3f}, no rise {W_NEG:.3f};  folds: {FOLD_HOW}")
print(f"{len(FEATURES)} features" + (f"; dropped (all NULL in training): {DROPPED}" if DROPPED else ""))
print(("OK: " if covers_selection else "WARNING (sample mode): ") + msg)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Three models, tuned with `CrossValidator` and `ParamGridBuilder`
# MAGIC
# MAGIC Each model is one `Pipeline`: `Imputer` (median) → `VectorAssembler` → `StandardScaler` → classifier. Because the whole
# MAGIC pipeline is what `CrossValidator` fits, the imputation and scaling are re-learned inside every training fold, and
# MAGIC the saved model carries them along.
# MAGIC
# MAGIC | Model | Grid | Why this model |
# MAGIC | --- | --- | --- |
# MAGIC | Logistic regression | `regParam` {0.001, 0.01, 0.1} × `elasticNetParam` {0, 0.5} | Interpretable: the sign of the tone coefficients answers the question directly |
# MAGIC | Random forest | `numTrees` {50, 100} × `maxDepth` {5, 8} | Non-linear, robust to skewed features and interactions |
# MAGIC | Gradient-boosted trees | `maxDepth` {3, 5} × `stepSize` {0.05, 0.1}, 40 rounds | Usually strongest on tabular data |
# MAGIC
# MAGIC **Metric: area under the precision-recall curve.** With rare positives, ROC AUC looks good even for weak models,
# MAGIC because it rewards ranking the many easy negatives. The PR area only rewards finding the rises. A random model
# MAGIC scores the positive rate.
# MAGIC
# MAGIC **Choosing the best model uses the cross-validation score only.** The test weeks are looked at once, in step 5, after
# MAGIC the choice is made. The grids are small on purpose: Free Edition compute is shared and quota-limited, and
# MAGIC `CrossValidator` fits every grid point once per fold (6 + 4 + 4 points × 3 folds, plus one refit each).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (CrossValidator tuning of the three models). Reviewed and tested by Romin Gandhi.
results = mc.cross_validate(train, FEATURES, mc.model_specs(SEED), NUM_FOLDS, CV_PARALLELISM, SEED)
BEST = max(results, key=lambda k: results[k]["cv_auc_pr"])
for name, res in results.items():
    print(f"{name:20s} CV PR area {res['cv_auc_pr']:.4f}  best {res['best_params']}  "
          f"(all grid points: {[round(m, 4) for m in res['all_metrics']]})")
print(f"chosen on cross-validation: {BEST}")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 5 · Evaluation on the test weeks
# MAGIC
# MAGIC Every model and the naive baseline are scored on the same test rows. Precision, recall and F1 are for the "rise"
# MAGIC class at the default 0.5 probability cut-off (the class weights already move that cut-off towards the rare class).
# MAGIC The PR area doesn't depend on a cut-off. `positive_rate` is the PR area of random guessing, for scale.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (test-set evaluation and prediction table). Reviewed and tested by Romin Gandhi.
rows = [{"model": "naive_persistence", "cv_auc_pr": None, "best_params": "",
         **mc.binary_metrics(test, "naive_score", "naive_pred")}]
for name, res in results.items():
    scored = mc.with_p_rise(res["best_model"].transform(test))
    rows.append({"model": name, "cv_auc_pr": res["cv_auc_pr"], "best_params": json.dumps(res["best_params"]),
                 **mc.binary_metrics(scored, "p_rise", "prediction")})
# float, so a metric that is None everywhere (no rises in the test weeks) becomes NaN instead of an untypable column
results_pd = pd.DataFrame(rows).astype({"cv_auc_pr": float, "auc_pr": float, "positive_rate": float})
results_pd["chosen"] = results_pd["model"] == BEST
save(spark.createDataFrame(results_pd), T_RESULTS)
display(results_pd[["model", "chosen", "cv_auc_pr", "auc_pr", "precision", "recall", "f1", "positive_rate", "tp", "fp",
                    "fn", "tn", "best_params"]])

best_scored = mc.with_p_rise(results[BEST]["best_model"].transform(test))
save(best_scored.select("row_key", "dyad", "country_a", "country_b", "week_start", "label", "p_rise", "prediction",
                        "naive_pred", "conflict_events_raw", "next_week_conflict", "rise_threshold"), T_PRED)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 6 · Save the best model (for Andrew Lin) and look inside it
# MAGIC
# MAGIC The chosen `PipelineModel` is saved to the volume. To use it, load it with `PipelineModel.load(path)` and transform
# MAGIC rows that have the feature columns listed in the run parameters, built the same way as here:
# MAGIC `mc.model_frame(mc.add_label(weekly))` on a table shaped like Neel Patel's. The imputer and scaler are inside the model.
# MAGIC
# MAGIC **Feature weights.** For logistic regression these are coefficients on standardised features, so their sizes are
# MAGIC comparable and the sign shows the direction. A negative weight on `tone_drop_vs_trailing4` means a tone drop raises
# MAGIC the predicted risk. For the tree models they are importances (share of impurity reduction): always positive, with
# MAGIC no direction.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (model save and feature weights). Reviewed and tested by Romin Gandhi.
results[BEST]["best_model"].write().overwrite().save(MODEL_PATH)
print(f"saved {BEST} PipelineModel to {MODEL_PATH}")

weights_pd = pd.DataFrame([(name, f, v) for name, res in results.items()
                           for f, v in mc.feature_weights(res["best_model"], FEATURES)],
                          columns=["model", "feature", "weight"])
save(spark.createDataFrame(weights_pd), T_WEIGHTS)
display(weights_pd.assign(abs_weight=weights_pd["weight"].abs())
        .sort_values(["model", "abs_weight"], ascending=[True, False]).groupby("model").head(10))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 7 · Lead-lag: does a tone change come before a conflict change?
# MAGIC
# MAGIC For every offset *k* from −4 to +4 weeks: the correlation between a dyad's **change** in tone in week *t*
# MAGIC (`tone_change_1w`) and its change in log material conflict in week *t + k*, pooled over all dyads and weeks.
# MAGIC
# MAGIC - **Changes, not levels.** Both series drift slowly, so their levels correlate at every offset and say nothing
# MAGIC   about order.
# MAGIC - **How to read it:** *k* > 0 pairs tone with *later* conflict ("tone leads"); *k* < 0 pairs it with *earlier*
# MAGIC   conflict ("conflict leads"). If tone leads, the *k* > 0 side should be clearly more negative (tone falls, conflict
# MAGIC   rises afterwards) than its mirror on the *k* < 0 side.
# MAGIC - It is a correlation over all weeks, not a causal test, and not part of the model's evaluation. In sample mode
# MAGIC   there are only 3 weeks, so most offsets have few or no pairs.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (lead-lag table). Reviewed and tested by Romin Gandhi.
lead_lag_pd = pd.DataFrame(mc.lead_lag(weekly, LEAD_LAG_MAX)).astype({"corr": float})  # None (no pairs) -> NaN
save(spark.createDataFrame(lead_lag_pd), T_LEADLAG)
display(lead_lag_pd)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 8 · Backtest: the model around the biggest rises it had to predict
# MAGIC
# MAGIC The best model scores every week of every dyad. The table then shows the weeks around:
# MAGIC - the `BACKTEST_TOP_N` largest rises in the **test** weeks (by how far next week's count cleared the threshold), and
# MAGIC - any real-world events listed in `BACKTEST_EVENTS` in the setup cell.
# MAGIC
# MAGIC Each row has the week's tone, its material-conflict count, the predicted probability of a rise next week, and
# MAGIC whether one happened. The `split` column marks weeks the model was trained on (`train`), whose scores are not an
# MAGIC honest test. Only `test` weeks are out-of-sample.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (backtest around the largest test-period rises). Reviewed and tested by Romin Gandhi.
scored_all = mc.with_p_rise(results[BEST]["best_model"].transform(data)).withColumn(
    "split", F.when(F.col("week_start").isin(TRAIN_WEEKS), "train").when(F.col("week_start").isin(TEST_WEEKS), "test")
              .when(F.col("week_start").isin(GAP), "gap").otherwise("unlabeled"))

top = (scored_all.where("split = 'test' AND label = 1")
       .orderBy(F.desc(F.col("next_week_conflict") - F.col("rise_threshold")))
       .select("dyad", "week_start").limit(BACKTEST_TOP_N).collect())
picks = [(r["dyad"], r["week_start"], "largest rise in the test weeks") for r in top]
for dyad, day, what in BACKTEST_EVENTS:
    day = dt.date.fromisoformat(day)
    picks.append((dyad, day - dt.timedelta(days=day.weekday()), what))  # Monday of that week

if picks:
    picks_df = spark.createDataFrame(picks, "dyad STRING, focus_week DATE, why STRING")
    backtest = (scored_all.join(F.broadcast(picks_df), "dyad")
                .where(F.abs(F.datediff("week_start", "focus_week")) <= 7 * BACKTEST_WINDOW_WEEKS)
                .select("why", "dyad", "focus_week", "week_start", "split", "tone_wmean", "conflict_events_raw",
                        "p_rise", "label", "next_week_conflict", "rise_threshold")
                .orderBy("focus_week", "dyad", "week_start"))
    save(backtest, T_BACKTEST)
    display(spark.table(T_BACKTEST))
else:
    print("no rises in the test weeks and no BACKTEST_EVENTS listed; nothing to backtest")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 9 · Learning curve: score vs training-set size
# MAGIC
# MAGIC The chosen model, with its chosen hyper-parameters (no new tuning), is refitted on 10 %, 25 %, 50 %, 75 % and 100 %
# MAGIC of the training rows (a seeded random sample), and each fit is scored on the same training subset and on the full test
# MAGIC weeks. If the test score is still climbing at 100 %, more history would help. If it is flat while the training score
# MAGIC stays higher, the model is limited by the features, not by the amount of data.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (learning curve). Reviewed and tested by Romin Gandhi.
curve_pd = pd.DataFrame(mc.learning_curve(results[BEST]["pipeline"], results[BEST]["param_map"], train, test,
                                          seed=SEED)).astype({"train_auc_pr": float, "test_auc_pr": float})
save(spark.createDataFrame(curve_pd), T_CURVE)
display(curve_pd)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 10 · Run parameters
# MAGIC
# MAGIC One row with every setting and count of this run, for the report and for Andrew Lin (the model path and its feature
# MAGIC list).
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (run parameters table). Reviewed and tested by Romin Gandhi.
params = {
    "run_ts": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "sample_mode": SAMPLE_MODE,
    "input_source": INPUT_SOURCE, "dyads": shape["dyads"], "weeks": shape["weeks"],
    "rise_ratio": mc.RISE_RATIO, "min_rise": mc.MIN_RISE, "baseline_weeks": mc.BASELINE_WEEKS,
    "train_first_week": str(TRAIN_WEEKS[0]), "train_last_week": str(TRAIN_WEEKS[-1]), "train_weeks": len(TRAIN_WEEKS),
    "gap_weeks": len(GAP), "gap_skipped": split["gap_skipped"],
    "test_first_week": str(TEST_WEEKS[0]), "test_last_week": str(TEST_WEEKS[-1]), "test_weeks": len(TEST_WEEKS),
    "train_rows": N_POS + N_NEG, "train_rises": N_POS, "test_rows": int(test_counts["n"]),
    "test_rises": int(test_counts["pos"] or 0), "weight_rise": W_POS, "weight_no_rise": W_NEG,
    "folds": FOLD_HOW, "covers_selection_weeks": covers_selection,
    "features": json.dumps(FEATURES), "dropped_features": json.dumps(DROPPED),
    "best_model": BEST, "best_params": json.dumps(results[BEST]["best_params"]), "model_path": MODEL_PATH,
}
save(spark.createDataFrame(pd.DataFrame([params])), T_PARAMS)
display(spark.table(T_PARAMS))
# COMMAND ----------
# MAGIC %md
# MAGIC # 07 · Streaming tone alerts (Andrew Lin)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (replay design, tick loop, checks, charts). Reviewed and tested by Andrew Lin.
# MAGIC
# MAGIC A Structured Streaming job replays GDELT 2.0 **15-minute files** through a landing folder, as if they were
# MAGIC arriving live. Each micro-batch updates the **dyad tone index** and raises an **alert** when a dyad's tone
# MAGIC drops sharply. The index updates and the alerts are written to Delta tables.
# MAGIC
# MAGIC ```
# MAGIC GDELT 2.0 (15-min ZIPs) --download--> staging/ --copy one tick--> landing/ --readStream--> foreachBatch
# MAGIC                                                                                          |
# MAGIC   1 Dhairya Patel's cleaning  ->  2 Neel Patel's dyad rules  ->  3 MERGE stream_events (insert-only, on event_id)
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
# MAGIC **Reuse, not copies.** The cleaning is Dhairya Patel's (`gdelt_common`). The dyad key, sub-state remap, recency filter,
# MAGIC dyad-day sums and the rolling 7-day mentions-weighted tone are Neel Patel's (`dyad_common`), so the streamed index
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 07 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (replay settings, table and folder names). Reviewed and tested by Andrew Lin.
import time

from pyspark.sql import functions as F

import dyad_common as dc
import gdelt_common as gc
import perf_charts as pc
import stream_common as sc

_dropdown("reset_stream", "true", ["true", "false"], "Reset stream (fresh replay)")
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
# MAGIC ## 1 · Recency window N from Neel Patel
# MAGIC
# MAGIC The stream keeps only reports with `0 <= DATEADDED - SQLDATE <= N`, the same rule as the batch index. N comes
# MAGIC from Neel Patel's run parameters in this workspace, so the streamed index matches notebook 03's definition.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
T_M3_PARAMS = T("m3_run_params")
if spark.catalog.tableExists(T_M3_PARAMS):
    RECENCY_DAYS = int(spark.table(T_M3_PARAMS).select("recency_days").first()[0])
    n_source = f"from {T_M3_PARAMS}"
else:
    RECENCY_DAYS = sc.DEFAULT_RECENCY_DAYS
    n_source = f"DEFAULT: {T_M3_PARAMS} does not exist (run 03_dyad_tone_index first to use Neel Patel's N)"
print(f"recency window N = {RECENCY_DAYS} days ({n_source})")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Download the 15-minute files into staging
# MAGIC
# MAGIC The download uses the same helper as notebook 01 (parallel, retried, skips files already there). GDELT sometimes
# MAGIC has no file for a 15-minute slot, so missing slots are listed rather than treated as an error.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (reset, table creation, stream definition). Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (tick loop and per-tick report). Reviewed and tested by Andrew Lin.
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
# MAGIC - every rolling value equals a fresh run of Neel Patel's rolling SQL over the whole index;
# MAGIC - every alert points at an index row.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (chart call). Reviewed and tested by Andrew Lin.
fig = pc.stream_batches_chart(batches_pd, backlog_batches=backlog_batches)
display(fig)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 6 · Alerts
# MAGIC
# MAGIC One row per dyad and day. `first_stream_ts` is when the stream first raised it. The other values are as of the
# MAGIC last micro-batch that still found the drop. Country names come from the CAMEO lookup.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (chart call). Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
import os
os.makedirs(EXPORT_DIR, exist_ok=True)
for name, frame in {"stream_alerts": alerts_pd, "stream_batches": batches_pd, "stream_progress": progress_pd}.items():
    path = f"{EXPORT_DIR}/{name}{SUFFIX}.csv"
    frame.to_csv(path, index=False)
    print(f"exported {path} ({len(frame)} rows)")
# COMMAND ----------
# MAGIC %md
# MAGIC # 08 · Benchmarks and performance charts (Andrew Lin)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (benchmark design, timing harness, charts). Reviewed and tested by Andrew Lin.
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
# MAGIC - Dhairya Patel's **MapReduce vs Spark** benchmark, if it has been run.
# MAGIC
# MAGIC **Workloads.** Both are the project's own code, not synthetic queries:
# MAGIC - `dyad_day` is Neel Patel's pipeline: typing, cleaning rules, a window de-duplication on `event_id` (a full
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 08 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (settings, names, paths). Reviewed and tested by Andrew Lin.
import datetime as dt
import os
import time

import pandas as pd
from pyspark.sql import functions as F

import bench_common as bc
import dyad_common as dc
import gdelt_common as gc
import perf_charts as pc

_dropdown("bench_runs", "3", ["1", "3", "5"], "Timed runs per point")
_dropdown("keep_bench_files", "false", ["true", "false"], "Keep the benchmark files afterwards")
RUNS = int(dbutils.widgets.get("bench_runs"))
KEEP_FILES = dbutils.widgets.get("keep_bench_files") == "true"

SIZES = [1, 2, 4, 8, 16] if SAMPLE_MODE else [1, 2, 4, 8, 16, 31]   # days of October 2026
SCAN_SIZES = [1, 4, SIZES[-1]]                                       # the light workload needs fewer points
PARTITIONS = [8, 32, 128, 512]
RECENCY_DAYS = 1          # fixed, so every size does the same work per row (Neel Patel's rule gives N = 1 on October)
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (download, Parquet copy, storage sizes). Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (sources, workloads, equivalence check). Reviewed and tested by Andrew Lin.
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
    """Neel Patel's pipeline up to the dyad-day sums (03 steps 4-7) over k days."""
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (timing loop). Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (result tables and export). Reviewed and tested by Andrew Lin.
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
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (chart calls). Reviewed and tested by Andrew Lin.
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
# MAGIC - **Scaling.** Dhairya Patel's summary job on 1, 2, 4 and 8 executor cores. Strong scaling keeps all of October
# MAGIC   and 8 shuffle partitions; weak scaling uses 3 files and 1 shuffle partition per core. The Amdahl serial
# MAGIC   fraction *f* is fitted to the strong-scaling speedups (`bench_common.fit_amdahl`). The Karp-Flatt column is
# MAGIC   the serial fraction implied by each point on its own. The settings are listed in `hadoop/scaling/run_scaling.sh`.
# MAGIC - **Lookups.** HBase gets and scans over Thrift, against the same lookups answered by Spark from Parquet.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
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
    print("mr_vs_spark.csv not in the repo yet: Dhairya Patel's hadoop/summary/bench_mr_vs_spark.sh has not been run")
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
if not KEEP_FILES:
    dbutils.fs.rm(BENCH_ROOT, recurse=True)
    print(f"deleted {BENCH_ROOT} (set keep_bench_files=true to keep it for a re-run)")
# COMMAND ----------
# MAGIC %md
# MAGIC # 09 · World maps of tone and conflict by country (Andrew Lin)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (per-country measures, maps, exports). Reviewed and tested by Andrew Lin.
# MAGIC
# MAGIC **Input.** Notebook 03's clean dyadic events, `m3_dyad_events_*`. These are the same events behind the dyad
# MAGIC tone index: de-duplicated, both actors real states, recency filter applied, complete days only. Run notebook 03
# MAGIC first with the same `sample_mode`.
# MAGIC
# MAGIC **Per country.** An event between two states counts once for **each** of them, so a country's numbers cover
# MAGIC every event it was a party to, on either side:
# MAGIC
# MAGIC | Measure | Definition |
# MAGIC | --- | --- |
# MAGIC | `events` | clean dyadic events the country is a party to |
# MAGIC | `tone` | Σ(tone × mentions) / Σ mentions: the mentions-weighted tone, the same weighting as the dyad index |
# MAGIC | `conflict_share` | share of those events that are material conflict (CAMEO QuadClass 4) |
# MAGIC | `conflict_mention_share` | the same share, weighted by mentions |
# MAGIC | `goldstein_mean` | mean Goldstein scale (−10 = most conflictual, +10 = most cooperative) |
# MAGIC | `partners` | distinct other states it has events with |
# MAGIC
# MAGIC Countries with fewer than `MIN_EVENTS` events are kept in the table but left off the maps, because a tone
# MAGIC built from a handful of articles is noise.
# MAGIC
# MAGIC **Maps.** Tone uses a diverging scale centred on the world's mentions-weighted tone: GDELT tone is negative on
# MAGIC average, so the midpoint is the world mean, not 0. Red is more negative than the world, gray is about the same,
# MAGIC blue is less negative. The conflict share uses a one-hue sequential scale. Each measure gets two maps:
# MAGIC - an **interactive choropleth** (plotly, with hover values), saved as HTML. It is skipped if plotly isn't installed;
# MAGIC - a **static bubble map** (matplotlib) on the country centroids in `hadoop/lookups/country_centroids.tsv`, saved
# MAGIC   as PNG for the report. Bubble area shows events.
# MAGIC
# MAGIC CAMEO codes are ISO 3166-1 alpha-3 except for ROM, TMP, MTN and IMY, which `perf_charts.iso3` maps to ROU, TLS,
# MAGIC MNE and IMN.
# MAGIC
# MAGIC | Output (suffix `_sample` / `_full`) | What |
# MAGIC | --- | --- |
# MAGIC | table `m5_country_map_*` | one row per country with the measures above |
# MAGIC | `exports/member5/m5_country_map_*.csv` | the same rows as CSV |
# MAGIC | `exports/member5/maps/*.html`, `exports/member5/charts/*.png` | the maps |
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
# Start part 09 from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (settings, inputs, checks). Reviewed and tested by Andrew Lin.
import os

from pyspark.sql import functions as F

import dyad_common as dc
import gdelt_common as gc
import perf_charts as pc

MIN_EVENTS = 100          # countries with fewer events stay in the table but are not drawn

SUFFIX = "_sample" if SAMPLE_MODE else "_full"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}{SUFFIX}"
T_EVENTS, T_PARAMS = T("m3_dyad_events"), T("m3_run_params")          # written by notebook 03
T_MAP = T("m5_country_map")                                            # written here
EXPORT_DIR = f"{VOLUME_ROOT}/exports/member5"
MAP_DIR, CHART_DIR = f"{EXPORT_DIR}/maps", f"{EXPORT_DIR}/charts"

for t in (T_EVENTS, T_PARAMS):
    if not spark.catalog.tableExists(t):
        raise RuntimeError(f"{t} not found: run notebook 03 first with the same sample_mode")
P = spark.table(T_PARAMS).first().asDict()
print(f"SAMPLE_MODE={SAMPLE_MODE}: notebook 03's run of {P['run_ts']}, events {P['first_day']}..{P['last_day']}, "
      f"N = {P['recency_days']} days, {P['clean_events']:,} clean dyadic events")

# Display names. The official CAMEO file spells Colombia "Columbia" and lost the accent in Réunion; the codes and the
# lookup file are left exactly as published.
NAME_FIXES = {"COL": "Colombia", "REU": "Réunion"}
names = {**dc.load_lookups()["countries"], **NAME_FIXES}
names_df = spark.createDataFrame(sorted(names.items()), "country STRING, name STRING")
# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Per-country measures
# MAGIC
# MAGIC Each event becomes two rows, one per party, and then a single `groupBy` on the country gives every measure.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (per-country aggregation). Reviewed and tested by Andrew Lin.
ev = spark.table(T_EVENTS)
side_cols = ["num_mentions", "avg_tone", "quad_class", "goldstein"]
sides = (ev.select(F.col("country_a").alias("country"), F.col("country_b").alias("partner"), *side_cols)
           .unionByName(ev.select(F.col("country_b").alias("country"), F.col("country_a").alias("partner"),
                                  *side_cols)))
m = F.col("num_mentions").cast("double")
conflict = F.col("quad_class") == 4
by_country = (sides.groupBy("country")
              .agg(F.count(F.lit(1)).alias("events"),
                   F.sum(m).alias("mentions"),
                   (F.sum(F.col("avg_tone") * m) / F.sum(m)).alias("tone"),
                   F.count(F.when(conflict, 1)).alias("conflict_events"),
                   (F.sum(F.when(conflict, m).otherwise(0.0)) / F.sum(m)).alias("conflict_mention_share"),
                   F.avg("goldstein").alias("goldstein_mean"),
                   F.countDistinct("partner").alias("partners"))
              .withColumn("conflict_share", F.col("conflict_events") / F.col("events"))
              .withColumn("on_map", F.col("events") >= MIN_EVENTS)
              .join(names_df, "country", "left"))

world = ev.agg(F.count(F.lit(1)).alias("events"),
               (F.sum(F.col("avg_tone") * m) / F.sum(m)).alias("tone"),
               (F.count(F.when(conflict, 1)) / F.count(F.lit(1))).alias("conflict_share")).first()
WORLD_TONE, WORLD_CONFLICT = world["tone"], world["conflict_share"]

country_pd = by_country.orderBy(F.desc("events")).toPandas()
country_pd["iso3"] = country_pd["country"].map(pc.iso3)
country_pd["tone_vs_world"] = country_pd["tone"] - WORLD_TONE
mapped = country_pd[country_pd["on_map"]].copy()
# Each event is counted for both of its countries, so the per-country events add up to exactly twice the total.
assert int(country_pd["events"].sum()) == 2 * world["events"], "every event must count once for each of its 2 countries"
print(f"{world['events']:,} events; {len(country_pd)} countries, {len(mapped)} with >= {MIN_EVENTS} events on the maps; "
      f"world tone {WORLD_TONE:.3f}, world material-conflict share {WORLD_CONFLICT:.3f}")
display(country_pd.head(25))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Most negative and most conflictual countries
# MAGIC
# MAGIC Among the countries on the map. Both lists are ranked by value, and `events` shows how much each value rests on.
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Andrew Lin.
cols = ["country", "name", "events", "tone", "tone_vs_world", "conflict_share", "goldstein_mean", "partners"]
print("most negative tone:")
display(mapped.nsmallest(10, "tone")[cols])
print("highest material-conflict share:")
display(mapped.nlargest(10, "conflict_share")[cols])
# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Maps
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (map calls and files). Reviewed and tested by Andrew Lin.
os.makedirs(MAP_DIR, exist_ok=True)
period = f"{P['first_day']} to {P['last_day']}"
maps = [("tone", f"Tone by country, {period} (gray = world mean {WORLD_TONE:.2f})", WORLD_TONE),
        ("conflict_share", f"Material-conflict share of events, {period}", None)]
rows = mapped.to_dict("records")

interactive = 0
for value, title, mid in maps:
    fig = pc.choropleth(rows, value, title, diverging_mid=mid)
    if fig is None:
        continue
    path = f"{MAP_DIR}/{value}_map{SUFFIX}.html"
    fig.write_html(path, include_plotlyjs="cdn")
    interactive += 1
    try:
        displayHTML(fig.to_html(include_plotlyjs="cdn", full_html=False))
    except NameError:                     # outside a Databricks notebook
        print(f"interactive map written to {path}")
if not interactive:
    print("plotly is not installed here: only the static bubble maps below are drawn")

centroids_path = gc.repo_path("hadoop", "lookups", "country_centroids.tsv")
centroids = {}
if centroids_path:
    for line in open(centroids_path, encoding="utf-8"):
        parts = line.rstrip("\n").split("\t")
        if len(parts) == 4:
            centroids[parts[0]] = (float(parts[2]), float(parts[3]))
missing = sorted(set(mapped["country"]) - set(centroids))
print(f"{len(centroids)} country centroids from {centroids_path}; "
      f"{len(missing)} mapped countries have none and are left off the bubble maps: {missing}")
for value, title, mid in maps:
    fig = pc.centroid_map(rows, centroids, value, title, diverging_mid=mid)
    pc.save(fig, f"{CHART_DIR}/{value}_bubble_map{SUFFIX}.png")
    display(fig)
# COMMAND ----------
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (exports). Reviewed and tested by Andrew Lin.
(spark.createDataFrame(country_pd).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_MAP))
os.makedirs(EXPORT_DIR, exist_ok=True)
country_pd.to_csv(f"{EXPORT_DIR}/m5_country_map{SUFFIX}.csv", index=False)
print(f"wrote {T_MAP}, {EXPORT_DIR}/m5_country_map{SUFFIX}.csv, {interactive} HTML map(s) in {MAP_DIR} "
      f"and 2 PNG maps in {CHART_DIR}")
