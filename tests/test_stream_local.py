"""Local test of the streaming alerts job (notebooks/stream_common.py), with Spark local mode and Delta.

Checks:
  (a) Synthetic micro-batches, each one "day" of hand-made rows in the gdelt_common.v2_to_shared() shape, run
      through process_micro_batch directly. Checked: the index sums and the rolling 7-day tone match a plain-Python
      recomputation exactly; the alert rule raises exactly the one alert it should, and the SQL agrees with
      alert_reference(); the cleaning drops, the recency filter, the WSB -> PSE remap, the within-batch and
      cross-batch duplicate rules, and a late report updating the previous day's row. Then the last batch runs a
      second time with the same batch_id, as foreachBatch may do after a failure, and every table must be unchanged.
  (b) Real GDELT 2.0 15-minute files (2026-11-01 00:00 to 02:45, downloaded) replayed with readStream +
      foreachBatch + trigger(availableNow) in three ticks, exactly as notebook 07 does it. Checked: one batch-log row
      per micro-batch, stream_checks() all zero, and the streamed index equals a one-shot batch computation over
      the same files. Finally a fourth run with no new files must add no batch.

Run from the repo root with Docker running. No cluster is needed. The image's spark-defaults.conf points at YARN and
HDFS, so the standalone container overrides the master, the file system and the event log:
  docker run --rm -v "$PWD":/repo -w /repo cp422/hadoop-stack:1.0 \
    spark-submit --master local[4] --driver-memory 2g --packages io.delta:delta-spark_2.12:3.2.1 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.eventLog.enabled=false \
    --conf spark.sql.ansi.enabled=true --conf spark.sql.session.timeZone=UTC \
    tests/test_stream_local.py

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this test. Reviewed and tested by Andrew Lin.
"""
import datetime as dt
import shutil
import sys
import time

sys.path.insert(0, "notebooks")
import dyad_common as dc  # noqa: E402
import gdelt_common as gc  # noqa: E402
import stream_common as sc  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402

WORK = "/tmp/m5_stream_test"
shutil.rmtree(WORK, ignore_errors=True)
spark = (SparkSession.builder.appName("cp422-stream-test")
         .config("spark.sql.warehouse.dir", f"{WORK}/warehouse")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

LK2, LK3 = gc.load_cameo_lookups("lookups"), dc.load_lookups("lookups")
N = 2
FAILURES = []


def check(cond, msg):
    print(("  ok   " if cond else "  FAIL ") + msg)
    if not cond:
        FAILURES.append(msg)


def tables(tag):
    return {k: f"m5_{k}_{tag}" for k in ("events", "index", "alerts", "batches")}


# ---------------------------------------------------------------------------------------------------------------
# (a) synthetic batches
# ---------------------------------------------------------------------------------------------------------------
print("[a] synthetic micro-batches")
D = [dt.date(2026, 11, d) for d in (1, 2, 3, 4)]
SCHEMA = (", ".join(f"`{c}` STRING" for c in gc.SHARED_COLUMNS)
          + ", dateadded_ts TIMESTAMP, source_file STRING, ingest_ts TIMESTAMP, file_year INT, file_month INT")
_ids = iter(range(1, 10_000))


def ev(a1, a2, sqldate, added, tone, mentions, quad=1, eid=None):
    """One raw row in the v2_to_shared shape. added is the 15-minute slot (datetime)."""
    r = {c: "" for c in gc.SHARED_COLUMNS}
    r.update({"GLOBALEVENTID": str(eid if eid is not None else next(_ids)),
              "SQLDATE": sqldate if isinstance(sqldate, str) else f"{sqldate:%Y%m%d}",
              "DATEADDED": f"{added:%Y%m%d%H%M%S}", "Actor1CountryCode": a1, "Actor2CountryCode": a2,
              "EventCode": "010", "EventBaseCode": "010", "EventRootCode": "01", "QuadClass": str(quad),
              "GoldsteinScale": "1.0", "NumMentions": str(mentions), "AvgTone": str(tone), "IsRootEvent": "1",
              "SOURCEURL": "https://example.org/a"})
    return r


def frame(rows, added):
    data = [tuple([r[c] for c in gc.SHARED_COLUMNS]
                  + [added, f"{added:%Y%m%d%H%M%S}.export.CSV", dt.datetime(2026, 11, 29), added.year, added.month])
            for r in rows]
    return spark.createDataFrame(data, SCHEMA)


# expected[(dyad, date)] = list of (mentions, tone, quad) of the events that must end up in the index
expected = {}


def keep(dyad, day, mentions, tone, quad=1):
    expected.setdefault((dyad, day), []).append((mentions, tone, quad))


batches = []
dup_id = None
for i, day in enumerate(D[:3]):
    added = dt.datetime.combine(day, dt.time(23, 45))
    rows = []
    for dyad, (a1, a2) in {"CHN_USA": ("USA", "CHN"), "FRA_GBR": ("GBR", "FRA"), "DEU_RUS": ("RUS", "DEU")}.items():
        for k in range(4):
            # alternate the direction: USA->CHN and CHN->USA are the same undirected dyad
            r = ev(a1, a2, day, added, -1.0, 10) if k % 2 else ev(a2, a1, day, added, -1.0, 10)
            rows.append(r)
            keep(dyad, day, 10, -1.0)
            if dyad == "CHN_USA" and day == D[2] and k == 0:
                dup_id = r["GLOBALEVENTID"]
    if day == D[2]:
        for k in range(4):
            rows.append(ev("IND", "PAK", day, added, 0.5, 10))
            keep("IND_PAK", day, 10, 0.5)
    batches.append(frame(rows, added))

added4 = dt.datetime.combine(D[3], dt.time(23, 45))
rows4 = []
for _ in range(6):
    rows4.append(ev("USA", "CHN", D[3], added4, -6.0, 10, quad=4))
    keep("CHN_USA", D[3], 10, -6.0, 4)
    rows4.append(ev("FRA", "GBR", D[3], added4, -2.5, 10))
    keep("FRA_GBR", D[3], 10, -2.5)
    rows4.append(ev("IND", "PAK", D[3], added4, -5.0, 10))
    keep("IND_PAK", D[3], 10, -5.0)
for _ in range(2):
    rows4.append(ev("DEU", "RUS", D[3], added4, -8.0, 20))
    keep("DEU_RUS", D[3], 20, -8.0)
# within-batch duplicate: Dhairya Patel's rule keeps the copy with more mentions
rows4.append(ev("DEU", "RUS", D[3], added4, -8.0, 30, eid=9001))
rows4.append(ev("DEU", "RUS", D[3], added4, -8.0, 5, eid=9001))
keep("DEU_RUS", D[3], 30, -8.0)
rows4.append(ev("USA", "CHN", D[2], added4, -9.0, 10, eid=int(dup_id)))  # cross-batch duplicate: must be ignored
rows4.append(ev("GBR", "FRA", D[2], added4, -1.0, 10))                    # late report (lag 1) for D3
keep("FRA_GBR", D[2], 10, -1.0)
rows4.append(ev("USA", "CHN", "20161104", added4, -9.0, 10))              # 10 years old: outside the recency window
rows4.append(ev("USA", "EUR", D[3], added4, -9.0, 10))                    # region code
rows4.append(ev("USA", "USA", D[3], added4, -9.0, 10))                    # same country
rows4.append(ev("USA", "", D[3], added4, -9.0, 10))                       # missing country
rows4.append(ev("ISR", "WSB", D[3], added4, -3.0, 10))                    # WSB -> PSE remap
keep("ISR_PSE", D[3], 10, -3.0)
batches.append(frame(rows4, added4))

TA = tables("a")
sc.drop_tables(spark, TA)
sc.create_tables(spark, TA)
cfg = sc.stream_config(TA, LK2, LK3, N, D[0], D[3])
logs = [sc.process_micro_batch(b, i, cfg) for i, b in enumerate(batches)]
for lg in logs:
    print(f"    batch {lg['batch_id']}: {lg['input_rows']} rows, {lg['clean_rows']} clean, {lg['new_events']} new events, "
          f"{lg['dyad_days_touched']} dyad-days, {lg['alerts']} alerts, dropped {lg['dropped_json']}")

check(logs[3]["dropped_json"] == '{"duplicate_event_id": 1, "missing_country": 1, "region_code": 1, '
                                 '"same_country": 1}', f"batch 3 cleaning drops: {logs[3]['dropped_json']}")
want_new = sum(len(v) for (dy, d), v in expected.items() if d == D[3]) + 1   # + the late report
check(logs[3]["new_events"] == want_new, f"batch 3 inserted {logs[3]['new_events']} events (expected {want_new})")


def expected_index():
    out = {}
    for (dyad, day), evs in expected.items():
        m = sum(x[0] for x in evs)
        out[(dyad, day)] = {"n_events": len(evs), "sum_mentions": float(m),
                            "sum_tone_x_mentions": sum(x[0] * x[1] for x in evs),
                            "material_conflict_events": sum(1 for x in evs if x[2] == 4)}
    for (dyad, day), r in out.items():
        win = [v for (dy, d), v in out.items() if dy == dyad and day - dt.timedelta(days=6) <= d <= day]
        r["tone_rolling7_wmean"] = sum(w["sum_tone_x_mentions"] for w in win) / sum(w["sum_mentions"] for w in win)
        r["active_days_rolling7"] = len(win)
        r["tone_wmean_day"] = r["sum_tone_x_mentions"] / r["sum_mentions"]
    return out


exp = expected_index()
got = {(r["dyad"], r["event_date"]): r.asDict() for r in spark.table(TA["index"]).collect()}
check(set(got) == set(exp), f"index has the expected {len(exp)} dyad-days (got {len(got)})")
bad = [k for k in exp if k in got and any(abs(float(got[k][c]) - float(exp[k][c])) > 1e-9 for c in exp[k])]
check(not bad, f"index sums, daily tone and rolling 7-day tone match the Python recomputation (bad: {bad[:3]})")
check(all(got[k]["row_key"] == f"{k[0]}#{k[1]:%Y%m%d}" for k in got), "row_key = dyad#yyyyMMdd")

alerts = {r["alert_key"]: r for r in spark.table(TA["alerts"]).collect()}
check(set(alerts) == {"CHN_USA#20261104"}, f"exactly one alert, CHN_USA on 2026-11-04 (got {sorted(alerts)})")
ref = sc.alert_reference(list(got.values()), D[3])
check(set(ref) == {"CHN_USA"}, f"alert_reference agrees (got {sorted(ref)})")
if "CHN_USA#20261104" in alerts and "CHN_USA" in ref:
    a = alerts["CHN_USA#20261104"]
    check(abs(a["tone_change"] - ref["CHN_USA"][0]) < 1e-9 and abs(a["z_score"] - ref["CHN_USA"][1]) < 1e-9,
          f"SQL and Python agree on tone change {a['tone_change']:.3f} and z {a['z_score']:.3f}")
check(all(v == 0 for v in sc.stream_checks(spark, TA).values()), f"stream_checks: {sc.stream_checks(spark, TA)}")


def snapshot(t):
    """Every table's content, minus the wall-clock columns that a re-run legitimately changes."""
    drop = {"updated_at", "processed_at", "seconds"}
    return {k: sorted(tuple(v for c, v in sorted(r.asDict().items()) if c not in drop)
                      for r in spark.table(name).collect()) for k, name in t.items()}


before = snapshot(TA)
retry = sc.process_micro_batch(batches[3], 3, cfg)
check(snapshot(TA) == before, "re-running batch 3 with the same batch_id leaves every table unchanged")
check(retry["new_events"] == logs[3]["new_events"], "and the retried batch logs the same event count")

# ---------------------------------------------------------------------------------------------------------------
# (b) real 15-minute files through readStream + foreachBatch + availableNow
# ---------------------------------------------------------------------------------------------------------------
print("[b] real GDELT 2.0 files, replayed in ticks")
STAGING, LANDING, CKPT = f"{WORK}/staging", f"{WORK}/landing", f"{WORK}/checkpoint"
files = sc.v2_files("2026-11-01T00:00:00", "2026-11-01T02:45:00")
t0 = time.time()
staged, missing = sc.stage_files(files, STAGING)
print(f"    staged {len(staged)} files ({sum(r['csv_bytes'] for r in staged) / 1e6:.1f} MB), missing {missing}, "
      f"{time.time() - t0:.0f}s")
check(len(staged) + len(missing) == 12 and len(staged) >= 10, "12 slots listed, at least 10 files downloaded")

TB = tables("b")
sc.drop_tables(spark, TB)
sc.create_tables(spark, TB)
cfg_b = sc.stream_config(TB, LK2, LK3, N, "2026-11-01", "2026-11-04")
batch_fn = sc.make_batch_function(cfg_b)


def run_tick():
    raw = (spark.readStream.options(**gc.V2_CSV_OPTIONS).option("maxFilesPerTrigger", 2)
                .schema(gc.v2_raw_schema()).csv(LANDING))
    q = (gc.v2_to_shared(raw).writeStream.foreachBatch(batch_fn).option("checkpointLocation", CKPT)
           .trigger(availableNow=True).start())
    q.awaitTermination()
    return sc.progress_rows(q, 0)


names = [r["name"] for r in staged]
ticks = sc.replay_ticks(names, 4, 4)
check([len(t) for t in ticks] == [4, 4, len(names) - 8], f"ticks {[len(t) for t in ticks]}")
progress = []
for i, tick in enumerate(ticks):
    sc.land_files(tick, STAGING, LANDING)
    t0 = time.time()
    p = run_tick()
    progress += [x for x in p if x["num_input_rows"]]
    print(f"    tick {i}: {len(tick)} files, {len(p)} micro-batches, {time.time() - t0:.0f}s")

log_b = spark.table(TB["batches"]).orderBy("batch_id").collect()
check(len(log_b) == len(progress), f"{len(log_b)} batch-log rows for {len(progress)} micro-batches with input")
check(sum(r["files"] for r in log_b) == len(names), "every staged file was processed exactly once")
checks_b = sc.stream_checks(spark, TB)
check(all(v == 0 for v in checks_b.values()), f"stream_checks: {checks_b}")

# The same files in one batch job: Dhairya Patel's cleaning, Neel Patel's rules, build_dyad_day.
whole = gc.tag_drop_rule(gc.to_typed(gc.read_15min_csvs(spark, LANDING)), LK2)
eventcodes = spark.createDataFrame(sorted(LK3["eventcodes"].items()), "code STRING, description STRING")
batch_events = dc.eligible_events(dc.flag_events(dc.typed_events(gc.clean_rows(whole)), LK3, spark), eventcodes,
                                  N, "2026-11-01", "2026-11-04")
batch_days = dc.build_dyad_day(batch_events).select("dyad", "event_date", "n_events", "sum_tone_x_mentions")
streamed = spark.table(TB["index"]).select("dyad", "event_date", F.col("n_events").alias("s_n"),
                                           F.col("sum_tone_x_mentions").alias("s_t"))
diff = (batch_days.join(streamed, ["dyad", "event_date"], "full_outer")
        .where(F.col("n_events").isNull() | F.col("s_n").isNull() | (F.col("n_events") != F.col("s_n"))
               | (F.abs(F.col("sum_tone_x_mentions") - F.col("s_t")) > 1e-6)).count())
n_days = batch_days.count()
check(diff == 0, f"streamed index equals the one-shot batch computation ({n_days} dyad-days, {diff} differ)")

again = run_tick()
check(spark.table(TB["batches"]).count() == len(log_b), "a run with no new files adds no batch")
print(f"    {spark.table(TB['events']).count():,} events, {n_days:,} dyad-days, "
      f"{spark.table(TB['alerts']).count()} alerts after 3 hours of data")

print("\nALL CHECKS PASSED" if not FAILURES else f"\n{len(FAILURES)} CHECK(S) FAILED")
spark.stop()
sys.exit(1 if FAILURES else 0)
