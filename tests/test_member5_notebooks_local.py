"""Local smoke test of Andrew Lin's notebooks, 07, 08 and 09, run cell by cell like Run All (Spark local mode + Delta,
ANSI on). Owner: Andrew Lin.

tests/test_stream_local.py checks the streaming logic itself. This test runs the NOTEBOOK FILES, so it also covers
what only the notebooks do: the widgets, the settings cells, table writes, the chart calls, the exports and every
assert the notebooks make. The runner is the same as tests/test_clean_notebook_local.py: each notebook is split on
"# COMMAND ----------", markdown cells are skipped, "%run ./00_config" executes notebooks/00_config.py and then points
the catalog at the local spark_catalog and the volume at a temp folder, and dbutils, display and displayHTML are stubs.

To keep the run short, a few settings are overridden right after each notebook's settings cell. Every other cell runs
unchanged:
  08_benchmarks       sizes 1 and 2 days, partitions 8 and 32, 1 timed run per point; the benchmark files are kept
  09_world_maps       nothing (it needs notebook 03's m3_dyad_events and m3_run_params tables, which this test builds
                      from 08's two October days with Neel Patel's own functions, N = 1)
  07_streaming_alerts replay 2026-11-01 00:00 to 2026-11-02 03:45: a 1-day backlog (one micro-batch), then 2 live
                      ticks of 8 files
It downloads 2 GDELT 1.0 daily files and 112 GDELT 2.0 15-minute files (about 60 MB zipped).

The image has no pandas, matplotlib or plotly, so install them once into a folder and mount it (from the repo root,
Docker running; no cluster needed):
  docker run --rm -v "$PWD/.pylibs":/pylibs cp422/hadoop-stack:1.0 pip3 install --target /pylibs \
    pandas==2.2.3 numpy==1.26.4 matplotlib==3.9.2 plotly==5.24.1
  docker run --rm -v "$PWD":/repo -v "$PWD/.pylibs":/pylibs:ro -e PYTHONPATH=/pylibs -e MPLBACKEND=Agg -w /repo \
    cp422/hadoop-stack:1.0 \
    spark-submit --master local[4] --driver-memory 3g --packages io.delta:delta-spark_2.12:3.2.1 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.eventLog.enabled=false \
    tests/test_member5_notebooks_local.py
(.pylibs/ is in .gitignore.) It ends with "NOTEBOOKS 07-09 TEST PASSED" and takes about 5 minutes.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this test (runner reuse, overrides, test tables, checks).
Reviewed and tested by Andrew Lin.
"""
import contextlib
import datetime as dt
import io
import os
import shutil
import sys
import tempfile
import time
import types

os.environ.setdefault("MPLBACKEND", "Agg")
sys.path.insert(0, "notebooks")
import dyad_common as dc  # noqa: E402
import gdelt_common as gc  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

SCHEMA = "gdelt"
WORK = tempfile.mkdtemp(prefix="cp422_m5_")
VOLUME_ROOT = f"{WORK}/Volumes/raw"

spark = (SparkSession.builder.appName("cp422-member5-notebooks-test")
         .config("spark.sql.ansi.enabled", "true")            # as on Databricks serverless
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.warehouse.dir", f"{WORK}/warehouse").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
T = lambda name: f"spark_catalog.{SCHEMA}.{name}_sample"   # noqa: E731


# --- stubs for the Databricks-only objects the notebooks use ---
class _Widgets:
    def __init__(self):
        self.values = {"sample_mode": "true"}

    def dropdown(self, name, default, choices, label=None):
        assert default in choices, (name, default, choices)
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class _FS:
    def rm(self, path, recurse=False):
        shutil.rmtree(path, ignore_errors=True)


dbutils = types.SimpleNamespace(widgets=_Widgets(), fs=_FS(), notebook=None)
FIGURES, HTML = [], []


def display(obj):
    if obj is None:
        raise AssertionError("display(None): a chart function returned nothing")
    if hasattr(obj, "toPandas"):
        obj.show(20, truncate=60)
    elif hasattr(obj, "savefig"):
        FIGURES.append(obj)
        print(f"[figure {obj.get_size_inches()[0]:.1f} x {obj.get_size_inches()[1]:.1f} in]")
        import matplotlib.pyplot as plt
        plt.close(obj)
    elif hasattr(obj, "to_string"):
        print(obj.head(20).to_string())
    else:
        print(obj)


def displayHTML(html):
    HTML.append(len(html))
    print(f"[html {len(html):,} characters]")


def run_notebook(path, overrides=None):
    """Execute every code cell in one namespace, like Run All. overrides = (marker, {name: value}): after the cell
    whose source contains the marker runs, those variables are replaced."""
    marker, values = overrides or (None, {})
    cells = open(path, encoding="utf-8").read().split("# COMMAND ----------")
    g = {"spark": spark, "dbutils": dbutils, "display": display, "displayHTML": displayHTML,
         "__name__": "__notebook__"}
    applied = False
    for i, cell in enumerate(cells):
        lines = [ln for ln in cell.splitlines() if not ln.startswith("# Databricks notebook source")]
        if any(ln.strip() == "# MAGIC %run ./00_config" for ln in lines):
            exec(compile(open("notebooks/00_config.py").read(), "00_config", "exec"), g)
            g["CATALOG"] = "spark_catalog"                       # local catalog instead of Unity Catalog
            g["EVENTS_BRONZE"] = f"spark_catalog.{SCHEMA}.events_bronze"
            g["EVENTS_CLEAN"] = f"spark_catalog.{SCHEMA}.events_clean"
            g["VOLUME_ROOT"] = VOLUME_ROOT
            print(f"--- {path} cell {i}: %run ./00_config (local catalog, volume in {VOLUME_ROOT})")
            continue
        if all(ln.startswith("# MAGIC") or not ln.strip() for ln in lines):
            continue                                              # markdown cell
        print(f"--- {path} cell {i}")
        t0 = time.time()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            exec(compile("\n".join(lines), f"{path} cell {i}", "exec"), g)
        sys.stdout.write(buf.getvalue())
        print(f"    ({time.time() - t0:.0f}s)")
        if marker and marker in cell:
            g.update(values)
            applied = True
            print(f"    test overrides: {values}")
    assert applied or not marker, f"override marker {marker!r} not found in {path}"
    return g


def png(path):
    assert os.path.isfile(path) and os.path.getsize(path) > 10_000, f"missing or empty chart: {path}"
    return os.path.basename(path)


# ===== 08: benchmarks =====
print("===== 08_benchmarks")
FINAL = "notebooks/CP422_final_pipeline.py"


def notebook_for(part, name):
    """The notebook file to run for one part. With FINAL_NOTEBOOK=1 in the environment, it is that part of the merged
    submission notebook instead: its opening cells (widget helper, settings, shuffle default; the settings cell is
    replaced by "%run ./00_config" so the runner points it at the local catalog) followed by the part's own cells."""
    if os.environ.get("FINAL_NOTEBOOK") != "1":
        return f"notebooks/{name}.py"
    cells = open(FINAL, encoding="utf-8").read().split("# COMMAND ----------")
    starts = [i for i, c in enumerate(cells) if c.lstrip().startswith("# MAGIC %md\n# MAGIC # 0")]
    first = next(i for i in starts if "# MAGIC # 01 " in cells[i])
    head = [("\n# MAGIC %run ./00_config\n" if "SAMPLE_MODE = dbutils.widgets.get" in c else c)
            for c in cells[:first] if "# MAGIC # 00 " not in c]
    i = next(i for i in starts if f"# MAGIC # {part} " in cells[i])
    end = next((j for j in starts if j > i), len(cells))
    path = f"{WORK}/final_part_{part}.py"
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("# COMMAND ----------".join(head + cells[i:end]))
    print(f"(running part {part} of {FINAL}: {end - i} cells after {len(head)} opening cells)")
    return path


g8 = run_notebook(notebook_for("08", "08_benchmarks"),
                  ("RUNS = int(dbutils.widgets.get", {"SIZES": [1, 2], "SCAN_SIZES": [1, 2], "PARTITIONS": [8, 32],
                                                      "RUNS": 1, "KEEP_FILES": True}))
runs = spark.table(T("m5_bench_runs"))
assert runs.count() == 2 * 2 * 2 + 2, runs.count()       # 2 sizes x 2 formats x 2 workloads, + 2 partition counts
assert runs.where("seconds <= 0").count() == 0
summary = spark.table(T("m5_bench_summary")).toPandas()
assert len(summary) == 10 and (summary["runs"] == 1).all()
assert summary["input_rows"].min() > 50_000, "a day of GDELT has more rows than that"
rows_by_days = summary[summary["experiment"] == "size"].groupby("days")["input_rows"].nunique()
assert (rows_by_days == 1).all(), "both formats and workloads must read the same rows for a size"
storage = spark.table(T("m5_bench_storage")).toPandas().set_index("format")
assert 0 < storage.loc["parquet", "bytes"] < storage.loc["csv", "bytes"], storage
assert g8["sink"] in ("noop", "count")
charts8 = [png(f"{g8['CHART_DIR']}/{n}_sample.png") for n in ("runtime_vs_size", "csv_vs_parquet", "shuffle_partitions")]
for n in ("scaling", "lookup_latency"):
    if os.path.isfile(f"hadoop/output/benchmark/{'scaling_runs' if n == 'scaling' else 'hbase_lookup_latency'}.csv"):
        charts8.append(png(f"{g8['CHART_DIR']}/{n}.png"))
for n in ("m5_bench_runs", "m5_bench_summary", "m5_bench_storage"):
    assert os.path.isfile(f"{g8['EXPORT_DIR']}/{n}_sample.csv"), n
print(f"08 OK: {runs.count()} timed runs, charts {charts8}")

# ===== notebook 03's outputs, for 09 (and for 07's N): built from 08's two days with Neel Patel's functions =====
print("===== m3_dyad_events / m3_run_params from 08's CSVs")
lk = dc.load_lookups()
eventcodes_df = spark.createDataFrame(sorted(lk["eventcodes"].items()), "code STRING, description STRING")
first_day, last_day = dt.date(2026, 10, 1), dt.date(2026, 10, 1)        # day 2 is incomplete with N = 1
flagged = dc.flag_events(dc.typed_events(gc.read_daily_csvs(spark, g8["CSV_DIR"]).drop("ingest_ts")), lk, spark)
events = dc.eligible_events(flagged, eventcodes_df, 1, first_day, last_day)
events.write.format("delta").mode("overwrite").saveAsTable(T("m3_dyad_events"))
n_events = spark.table(T("m3_dyad_events")).count()
spark.createDataFrame([("2026-11-29T00:00:00+00:00", 1, str(first_day), str(last_day), n_events)],
                      "run_ts STRING, recency_days BIGINT, first_day STRING, last_day STRING, clean_events BIGINT") \
     .write.format("delta").mode("overwrite").saveAsTable(T("m3_run_params"))
print(f"{n_events:,} clean dyadic events on {first_day}")

# ===== 09: world maps =====
print("===== 09_world_maps")
html_before = len(HTML)
g9 = run_notebook(notebook_for("09", "09_world_maps"))
country = spark.table(T("m5_country_map")).toPandas()
assert int(country["events"].sum()) == 2 * n_events
assert len(country) > 100 and country["on_map"].sum() > 30, (len(country), country["on_map"].sum())
assert country["tone"].between(-30, 30).all() and country["conflict_share"].between(0, 1).all()
assert country["iso3"].str.len().eq(3).all()
charts9 = [png(f"{g9['CHART_DIR']}/{v}_bubble_map_sample.png") for v in ("tone", "conflict_share")]
try:
    import plotly  # noqa: F401
    have_plotly = True
except ImportError:
    have_plotly = False
if have_plotly:
    assert len(HTML) - html_before == 2, "two interactive maps expected"
    for v in ("tone", "conflict_share"):
        assert os.path.getsize(f"{g9['MAP_DIR']}/{v}_map_sample.html") > 5_000
assert os.path.isfile(f"{g9['EXPORT_DIR']}/m5_country_map_sample.csv")
print(f"09 OK: {len(country)} countries ({int(country['on_map'].sum())} on the maps), charts {charts9}, "
      f"interactive maps: {'yes' if have_plotly else 'skipped (no plotly)'}")

# ===== 07: streaming alerts =====
print("===== 07_streaming_alerts")
g7 = run_notebook(notebook_for("07", "07_streaming_alerts"),
                  ("REPLAY_START, REPLAY_END, BACKLOG_DAYS =", {"REPLAY_END": "2026-11-02T03:45:00",
                                                                "BACKLOG_DAYS": 1}))
assert g7["RECENCY_DAYS"] == 1, "N must come from the m3_run_params table"
batches = spark.table(T("stream_batches")).orderBy("batch_id").toPandas()
assert g7["backlog_batches"] == 1 and len(batches) == len(g7["ticks"]) == 3, (g7["backlog_batches"], len(batches))
progress = spark.table(T("stream_progress"))
assert progress.count() == len(batches), "one progress row per micro-batch with input"
assert dict(progress.dtypes)["input_rows_per_second"] == "double"
assert int(batches["files"].sum()) == len(g7["staged"]) and int(batches.loc[0, "files"]) == len(g7["ticks"][0])
assert all(v == 0 for v in g7["checks"].values()), g7["checks"]
for n in ("stream_alerts", "stream_batches", "stream_progress"):
    assert os.path.isfile(f"{g7['EXPORT_DIR']}/{n}_sample.csv"), n
print(f"07 OK: {len(g7['staged'])} files in {len(batches)} micro-batches, checks {g7['checks']}, "
      f"{len(g7['alerts_pd'])} alert(s)")

spark.stop()
shutil.rmtree(WORK, ignore_errors=True)
print(f"NOTEBOOKS 07-09 TEST PASSED ({'merged notebook parts' if os.environ.get('FINAL_NOTEBOOK') == '1' else 'part notebooks'} 07, 08, 09; {len(FIGURES)} figures displayed)")
