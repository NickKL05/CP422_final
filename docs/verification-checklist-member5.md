# Verification checklist: Andrew Lin's code as Member 5 (completed by Nick Kunde-Lenny)

Last updated: 2026-11-29.

<!-- AI citation: drafted with Claude Code (Claude Opus 5.5, Anthropic) as a personal checklist.
     This is not report text and must not be copied into the report. -->

Work top to bottom. Each step says what to run and what you should see. Steps 1 and 2 were already run once on
2026-11-29 (results in the repo), so repeating them is only a double-check. Step 3, Databricks, has **not** been run
yet, and it is the one that matters most. **Today (Nov 29) is sample mode only** (team rule).

Commands are for PowerShell, from `C:\school_projects\CP422_final`, with Docker Desktop running.

---

## 0 · Before you start

- [ ] On the right branch: `git switch member5` (or `main` once it's merged).
- [ ] The cluster is up (step 2 needs it, step 1 doesn't):
  ```powershell
  docker compose -f hadoop/docker-compose.yml up -d
  ```
  Then `docker ps` lists `namenode`, `hbase` and the 3 workers as running.

## 1 · Local tests (Docker only, no cluster, about 10 minutes)

- [ ] **Streaming logic** (`notebooks/stream_common.py`). About 3 minutes.
  ```powershell
  docker run --rm -v C:/school_projects/CP422_final:/repo -w /repo cp422/hadoop-stack:1.0 spark-submit --master "local[4]" --driver-memory 2g --packages io.delta:delta-spark_2.12:3.2.1 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.eventLog.enabled=false --conf spark.sql.ansi.enabled=true --conf spark.sql.session.timeZone=UTC tests/test_stream_local.py
  ```
  Expect `ALL CHECKS PASSED`, and among the lines:
  - `exactly one alert, CHN_USA on 2026-11-04`
  - `re-running batch 3 with the same batch_id leaves every table unchanged`
  - `streamed index equals the one-shot batch computation (181 dyad-days, 0 differ)`

- [ ] **Notebooks 07, 08 and 09, run cell by cell** (`tests/test_member5_notebooks_local.py`). About 5 minutes.
  The first command is needed only once: it installs pandas, matplotlib and plotly into `.pylibs/`, which git ignores.
  ```powershell
  docker run --rm -v C:/school_projects/CP422_final/.pylibs:/pylibs cp422/hadoop-stack:1.0 pip3 install --target /pylibs pandas==2.2.3 numpy==1.26.4 matplotlib==3.9.2 plotly==5.24.1
  ```
  ```powershell
  docker run --rm -v C:/school_projects/CP422_final:/repo -v C:/school_projects/CP422_final/.pylibs:/pylibs:ro -e PYTHONPATH=/pylibs -e MPLBACKEND=Agg -w /repo cp422/hadoop-stack:1.0 spark-submit --master "local[4]" --driver-memory 3g --packages io.delta:delta-spark_2.12:3.2.1 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.eventLog.enabled=false tests/test_member5_notebooks_local.py
  ```
  Expect `08 OK`, `09 OK`, `07 OK` and finally `MEMBER 5 NOTEBOOK TEST PASSED`.

- [ ] **Charts from the cluster CSVs** (needs Python with matplotlib on the PC):
  ```powershell
  python tools/make_perf_charts.py
  ```
  Expect `wrote hadoop\output\benchmark\charts\scaling.png`, `lookup_latency.png` and `mr_vs_spark.png`. Open them and
  check that labels don't overlap, that every axis has a title, and that both panels of `scaling.png` have data.

- [ ] **AI citations.** Every block an AI tool helped with needs one (team rule). Andrew Lin's files:
  ```powershell
  python tools/check_ai_citations.py notebooks/07_streaming_alerts.py notebooks/08_benchmarks.py notebooks/09_world_maps.py notebooks/stream_common.py notebooks/bench_common.py notebooks/perf_charts.py hadoop/serving hadoop/scaling tools tests/test_stream_local.py tests/test_member5_notebooks_local.py
  ```
  Expect `every checked block has an AI citation`. Then the whole repo, with `python tools/check_ai_citations.py`.
  On 2026-11-29 it listed cells and files of **other members** with no citation: notebooks 02–05,
  `hadoop/summary/`, `hadoop/pig/run_pig.sh`, `hadoop/lookups/build_country_centroids.py` and Member 2's three
  tests. Send them the list. A missing citation is fine only if no AI helped with that block.

## 2 · Local cluster (already run 2026-11-29; repeat only to double-check)

Run one job at a time, with nothing else running on the PC (no Docker tests, no games): these are timings.

- [ ] **HBase serving layer**, about 2 minutes:
  ```powershell
  docker exec namenode bash /opt/cp422/serving/run_serving.sh
  ```
  Compare with `hadoop/output/serving/load_summary.txt`:
  - `index : 30,368 dyad-days, 5,774 dyads`, `recency N : 1 days`
  - `load check : HBase rows 30,368; 200/200 sampled rows identical -> OK`
  - the bench prints `checks: ... returned a row: True; ... returned none: True`
  - `get_row` p50 well under 1 ms on HBase (0.43 ms measured) vs about 120 ms for Spark on Parquet

  Then read one curve back:
  ```powershell
  docker exec namenode python3 /opt/cp422/serving/dyad_curve.py CHN_USA 20261010 20261017
  ```
  Expect 2026-10-14 with `tone_day` about −6.80 (the sharp drop in `dyad_curve_CHN_USA.txt`).

- [ ] **Scaling study**, about 11 minutes:
  ```powershell
  docker exec namenode bash /opt/cp422/scaling/run_scaling.sh 3
  ```
  - No `WARNING ... got N of M executors` lines (every run must get all its executors).
  - `scaling_summary.txt` measured today: strong speedup 1.48 / 1.92 / 3.02 at 2 / 4 / 8 cores, Amdahl f = 0.298
    (limit 3.4x). Weak efficiency 0.86 / 0.88 / 1.15. A re-run should land within about ±10%.
  - The weak 8-core point is above 1. It is a real measurement, not a script error, so the analysis has to
    address it. Facts to look at: each weak run takes only about 9 s, and 2x4 is the only configuration with two
    executors on two workers. `scaling_runs_v1_fixed8.csv` is the first version, with 8 shuffle partitions in the
    weak runs too.

- [ ] **MapReduce vs Spark** (Member 2's script; it feeds `mr_vs_spark.png`), about 12 minutes:
  ```powershell
  docker exec namenode bash /opt/cp422/summary/bench_mr_vs_spark.sh 3
  ```
  Check `hadoop/output/benchmark/mr_vs_spark_summary.txt`: one `input_rows` value (3,195,940), one `output_rows` value
  (9,484), and `output comparison (last run): IDENTICAL`. Measured today: MapReduce median 46.3 s, Spark 20.9 s.

- [ ] Optional, and agree it with Member 2 first: rebuild `hadoop/lookups/country_centroids.tsv` from the whole of
  October. The command is in `hadoop/lookups/README.md`, and Member 2's handoff asks for it before the official Pig
  run. The committed file was built from 2 days only, so a few countries (ROM, BIH, SVN) have no centroid and are
  missing from 09's bubble maps. The choropleth maps don't use the file.
- [ ] Re-render the charts (step 1), then stop the cluster to free the memory:
  ```powershell
  docker compose -f hadoop/docker-compose.yml stop
  ```

## 3 · Databricks (sample mode only today)

- [ ] The `member5` branch is pushed and merged into `main`. Then, in the Databricks Git folder, **pull** (the
  branch menu, then *Pull*). Check that `07_streaming_alerts`, `08_benchmarks`, `09_world_maps`, `stream_common.py`,
  `bench_common.py` and `perf_charts.py` are in `notebooks/`, and that `hadoop/output/benchmark/*.csv` is there.
- [ ] Use fresh serverless compute. Set **`sample_mode = true`** in every notebook's parameter bar.
- [ ] **`02_clean_events`, then `03_dyad_tone_index`**, if their `_sample` tables aren't in this workspace yet
  (Catalog → workspace → gdelt: `events_clean`, `m3_dyad_events_sample`, `m3_run_params_sample`). 07 takes N from
  03, and 09 needs 03's events.
- [ ] **`07_streaming_alerts`**, Run All (about 15–25 minutes):
  - `recency window N = 1 days (from workspace.gdelt.m3_run_params_sample)`. If it says `DEFAULT`, run 03 first.
  - `384 slots: 3xx files staged`, with at most 5% missing.
  - The tick lines: tick 0 is the backlog (3 days, 3 micro-batches), then 12 live ticks of 8 files. That makes
    **15 micro-batches**, fewer if GDELT is missing files.
  - The checks cell prints `{'duplicate_event_ids': 0, 'index_sum_mismatch': 0, 'rolling_mismatch': 0,
    'alerts_without_index': 0}` and both asserts pass.
  - The micro-batch chart has 3 blue backlog bars, then orange live bars. The alert table and chart appear if any
    alert fired; zero alerts is possible and isn't an error.
  - Run All a **second time** with `reset_stream = true`: the same tables, the same alert count.
- [ ] **`08_benchmarks`**. For a quick first check, set `bench_runs = 1` (about 10 minutes). Then run again with the
  default `3` for the real numbers (about 20–30 minutes):
  - `16 CSV files` of about 650–750 MB in total, and `16 day(s): ...rows in both formats` with roughly 1.6–1.9M rows.
    The assert checks that CSV and Parquet give the same row count. In the local test, Oct 1 alone was 118,572 rows.
  - `timed runs execute into the 'noop' sink`. If it says `count`, the platform blocked noop; the timings still
    work, but say so in the report.
  - Partition lines show `(spark.sql.shuffle.partitions set)` or `blocked (...)`. Either is fine, but say which in
    the report.
  - Parquet bytes are well below CSV bytes (`ratio_vs_csv` around 0.2–0.4).
  - Charts: runtime vs size, CSV vs Parquet, shuffle partitions, then the cluster charts (scaling, lookup latency,
    MR vs Spark) read from the repo. If a cluster chart says `not in the repo yet`, the Git folder wasn't pulled
    after the CSVs were committed.
  - `keep_bench_files = false` (the default) deletes `bench/` at the end.
- [ ] **`09_world_maps`**, Run All (a few minutes):
  - The banner names notebook 03's run, its days and N = 1.
  - The `assert` that every event counts for both countries passes. Then `N countries, M with >= 100 events on the
    maps`.
  - Two interactive maps (choropleths) appear if plotly is installed; otherwise the notebook says so. Two bubble
    maps always appear. Sanity check: the busiest countries (USA, CHN, RUS, ISR, ...) are big bubbles, and tone is
    negative almost everywhere.
- [ ] **Download the outputs for the report**: Catalog → workspace → gdelt → raw → `exports/member5`: the CSVs,
  `charts/*.png` and `maps/*.html`.

**Not testable locally** (only Databricks shows these): `foreachBatch` on serverless Spark Connect (the batch
function and repo modules are pickled by value), the volume paths used by the stream, whether
`spark.sql.shuffle.partitions` and the `noop` sink are allowed, whether plotly is installed, and `display()` of
matplotlib figures. If one fails, the table below gives the likely fix.

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `ModuleNotFoundError: stream_common` (or `bench_common`, `perf_charts`) | Git folder not pulled | Pull, then *Run All* again |
| Error inside `foreachBatch` mentioning pickling or `spark` | Spark Connect serialisation | Check that the `pickled by value:` line lists all three modules; restart compute and re-run |
| `RuntimeError: ... m3_dyad_events_sample not found` | 03 not run in this workspace | Run 02 and 03 in sample mode |
| `AssertionError: more than 5% of the slots are missing` | GDELT site or network issue | Wait and re-run; downloads already in `staging/` are kept |
| 07 re-run finds nothing new | `reset_stream = false` | Set it to `true` |
| A cluster chart is missing in 08 | CSV not in the Git folder | Commit and push the CSV, pull, re-run the last cells |

## 4 · Git

- [ ] `git log -1 --format="%an %ae"` shows only you (NickKL05) and no `Co-Authored-By` line.
- [ ] Committed: the notebooks and modules above, `hadoop/serving/`, `hadoop/scaling/`, `tools/`, the two tests,
  `docs/handoff-member5-performance.md`, this checklist, and `hadoop/output/{benchmark,serving,scaling}/`.
- [ ] Not committed: `.pylibs/` and anything under `/Volumes`.

## 5 · Submission

- [ ] Every notebook's widgets are back at their defaults (`sample_mode = true`, `reset_stream = true`,
  `bench_runs = 3`, `keep_bench_files = false`) before exporting.
- [ ] File headers say "Andrew Lin's task, completed by Nick Kunde-Lenny". Nothing claims Andrew Lin wrote the code.
- [ ] Submit at least 3 hours before the 11:59 PM deadline.

## 6 · Still yours to write (no AI)

- [ ] **Performance Analysis** and **References** (Andrew Lin's report sections). The numbers are in
  `hadoop/output/benchmark/`, `hadoop/output/serving/` and the Databricks exports.
- [ ] Team Collaboration Log (due today) and the Architecture draft (was due Nov 26).
- [ ] Video: slide content by Dec 3, recording Dec 5 (everyone appears).
