# Handoff: streaming, serving, benchmarks and maps (Andrew Lin's tasks as Member 5, completed by Nick Kunde-Lenny)

Last updated: 2026-11-29. Branch `member5`.

<!-- AI citation: drafted with Claude Code (Claude Opus 5.5, Anthropic) as an internal team note.
     This is not report text and must not be copied into the report. -->

Nick completed the code tasks from Andrew Lin's role card. The **written**
parts (Performance Analysis, References) are still open: see the end of this note. This note says what exists,
where the results are and how to re-run everything. `docs/verification-checklist-member5.md` has the step-by-step
checks.

## TL;DR

| Task (role card) | Where | Status |
| --- | --- | --- |
| Structured Streaming job: replays GDELT 2.0 15-minute files, updates the dyad tone index, raises alerts, writes Delta | `notebooks/07_streaming_alerts.py`, `notebooks/stream_common.py` | tested locally (`tests/test_stream_local.py`, `tests/test_member5_notebooks_local.py`); not yet run on Databricks |
| Dyad curves in HBase (`dyad#date` key) and lookup times | `hadoop/serving/` | run on the cluster: results in `hadoop/output/serving/` and `hadoop/output/benchmark/` |
| Benchmark harness: runtime vs data size, partitions, CSV vs Parquet | `notebooks/08_benchmarks.py` | tested locally; not yet run on Databricks |
| All performance charts | `notebooks/perf_charts.py`, `tools/make_perf_charts.py` | cluster charts in `hadoop/output/benchmark/charts/`; Databricks charts are written by notebooks 07–09 |
| (A&B) Scaling study: strong and weak, executor cores 1/2/4/8, speedup and efficiency vs Amdahl | `hadoop/scaling/` | run on the cluster: `hadoop/output/benchmark/scaling_*` |
| (A&B) World maps of tone and conflict by country | `notebooks/09_world_maps.py` | tested locally; not yet run on Databricks |

**Run order on Databricks** (each notebook starts with the `sample_mode` widget and `%run ./00_config`, and writes
`_sample` or `_full` tables): `01` → `02` → `03` → `07` → `08` → `09`. Notebook 07 takes the recency window N from
notebook 03's `m3_run_params_*`, and 09 reads 03's `m3_dyad_events_*`. 08 needs no other notebook.

## Databricks tables and files (suffix `_sample` or `_full`)

| Notebook | Tables | Files in `/Volumes/workspace/gdelt/raw/` |
| --- | --- | --- |
| 07 | `stream_events`, `stream_dyad_index` (key `row_key = dyad#yyyyMMdd`, same columns as Member 3's daily index), `stream_alerts`, `stream_batches` (one row per micro-batch), `stream_progress` (Spark's own metrics) | `stream/staging` (downloads, kept), `stream/landing_*`, `stream/checkpoints/*`, `exports/member5/stream_*.csv` |
| 08 | `m5_bench_runs` (every timed run), `m5_bench_summary` (medians), `m5_bench_storage` (bytes per format) | `bench/` (deleted at the end unless `keep_bench_files=true`), `exports/member5/m5_bench_*.csv`, `exports/member5/charts/*.png` |
| 09 | `m5_country_map` (one row per country) | `exports/member5/m5_country_map_*.csv`, `exports/member5/maps/*.html`, `exports/member5/charts/*_bubble_map_*.png` |

**Streaming design, in one paragraph.** The 15-minute files are downloaded into `staging/`, and the notebook copies
them into the watched `landing_*` folder one "tick" at a time: a backlog of whole days first, then 8 files (2 hours)
per tick. Each run uses `trigger(availableNow=True)`, the only trigger Free Edition serverless allows. `foreachBatch`
cleans the batch with Member 2's rules and Member 3's dyad rules. It then MERGEs new events by `event_id`,
**recomputes** (not increments) the dyad-days the batch touched, re-runs Member 3's rolling 7-day SQL for the touched
dyads, and MERGEs alerts keyed by dyad-day. Every write gives the same result if Spark replays a batch, which the local
test checks.

**Alert rule** (`stream_common.DEFAULT_ALERT`): a dyad's mentions-weighted tone today vs its previous 7 days. It needs
at least 5 events and 30 mentions today, at least 2 baseline days with 50 mentions, a drop of at least 2.0 tone points,
and z ≤ −2, where z = drop / max(baseline std, 1.0).

## Local cluster results (Nick's PC, 3 workers, captured 2026-11-29)

| What | Command (inside `namenode`) | Results |
| --- | --- | --- |
| HBase load + lookups | `bash /opt/cp422/serving/run_serving.sh` | `hadoop/output/serving/load_summary.txt`, `hbase_lookup_bench.log`, `dyad_curve_CHN_USA.txt`; CSVs `hbase_lookup_*.csv`, `spark_lookup_*.csv` |
| Scaling study | `bash /opt/cp422/scaling/run_scaling.sh 3` | `hadoop/output/benchmark/scaling_runs.csv`, `scaling_summary.csv`, `scaling_summary.txt` |
| MR vs Spark (Member 2's script) | `bash /opt/cp422/summary/bench_mr_vs_spark.sh 3` | `hadoop/output/benchmark/mr_vs_spark.csv`, `mr_vs_spark_summary.txt` |
| Charts from the CSVs | `python tools/make_perf_charts.py` (on any machine with matplotlib) | `hadoop/output/benchmark/charts/` |

HBase table `dyad_tone`: 30,368 rows (5,774 dyads, October 2026 sample, index days 2026-10-07 to 10-30), family `d`,
12 qualifiers, row key `dyad#yyyyMMdd` with sorted CAMEO codes (`CHN_USA#20261014`). The load check reads 200 random
rows back and compares them with the Parquet index: 200/200 identical.

Measured values (medians; the files above have every run):

| Measurement | Result |
| --- | --- |
| HBase `get_row` (one dyad-day, Thrift) | p50 0.43 ms, p99 0.61 ms (2,000 gets) |
| HBase one dyad's month (prefix scan, busiest 50 dyads, about 24 rows) | p50 1.28 ms |
| HBase 100 dyad-days in one multi-get | p50 4.52 ms |
| Spark on Parquet, the same `get_row` / month scan | p50 121 ms / 91 ms |
| Strong scaling (all of October, 1.26 GB) | 28.6 s on 1 core; speedup 1.48 / 1.92 / 3.02 at 2 / 4 / 8 cores; Amdahl f = 0.298 |
| Weak scaling (3 files and 1 shuffle partition per core) | efficiency 0.86 / 0.88 / 1.15 at 2 / 4 / 8 cores |
| MapReduce vs Spark (Member 2's job, October, 3 runs each) | MR 46.3 s, Spark 20.9 s wall; outputs identical (9,484 rows) |

`scaling_runs_v1_fixed8.*` is the first version of the scaling study, with 8 shuffle partitions in the weak runs too.
That made weak-scaling efficiency go above 1, so the weak runs now use 1 shuffle partition per core. The files are
kept so the change can be explained. The header of `hadoop/scaling/run_scaling.sh` lists every setting, including the
one that could not be held fixed (heap per core).

## Things to know

- **Free Edition limits.** Streams run only with `availableNow`, no `cache()`, and `foreachBatch` captures no
  `spark` (it uses `batch_df.sparkSession`). The repo modules are pickled into the batch function by value. If
  `spark.sql.shuffle.partitions` is blocked, notebook 08 records `blocked (...)` in `shuffle_conf` and carries on.
- **Maps.** The interactive choropleth needs plotly; without it the notebook draws only the static bubble maps. The
  bubble maps use `hadoop/lookups/country_centroids.tsv`. Countries without a centroid are listed in the output and
  left off that map only.
- **CAMEO → ISO-3.** Only ROM, TMP, MTN and IMY differ (`perf_charts.CAMEO_TO_ISO3`).
- **Team rule.** Sample mode only on Nov 28, Nov 29 and recording day.

## Not done / open

- Notebooks 07, 08 and 09 have not run on Databricks yet (only locally, cell by cell). Run them in sample mode once.
- The **Performance Analysis** and **References** sections (Andrew Lin's written parts) are not written. The results
  above are the inputs.
- Member 4's model (`m4_escalation_model_*`) is not wired into the stream. Member 4's handoff says it suits a weekly
  batch job better than the 15-minute stream.
