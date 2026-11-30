# CP422 final project: conflict and tone between countries in GDELT

<!-- AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this README. Reviewed by Nick Kunde-Lenny. -->

A big-data pipeline over the GDELT event database: it loads the daily event files, cleans them, builds a
country-pair ("dyad") tone index, analyses the network of countries, predicts conflict escalation, raises
streaming tone alerts and benchmarks the platform. It runs on Databricks (Spark, Delta Lake, Structured
Streaming, Spark ML) and on a local Hadoop cluster (HDFS, MapReduce, Pig, HBase).

**Submission notebook:** `notebooks/CP422_final_pipeline` (exported as `CP422_final_pipeline.ipynb`) runs the
whole Databricks pipeline with one Run All.

## Team

| Member | Part |
| --- | --- |
| Nick Kunde-Lenny | Platform: local Hadoop cluster, MapReduce ingestion, Databricks loader (part 01), settings (00) |
| Dhairya Patel | Typed schema, cleaning rules and audit (02); Pig conflict filter; MapReduce summary and MR-vs-Spark benchmark |
| Neel Patel | Dyad tone index and rolling windows (03), actor network (04), data skew and salting (05) |
| Romin Gandhi | Escalation prediction model, lead-lag, backtest, learning curve (06) |
| Andrew Lin | Structured Streaming alerts (07), benchmarks and charts (08), world maps (09), HBase serving, scaling study |

## Repository layout

| Path | What it is |
| --- | --- |
| `notebooks/CP422_final_pipeline.py` | **The submission notebook**: parts 00-09 in one notebook (Databricks source format) |
| `notebooks/00_config.py` … `09_world_maps.py` | The same parts as separate notebooks, one per owner; each runs on its own |
| `notebooks/*_common.py`, `perf_charts.py` | Python modules the notebooks import (reading, typing, cleaning, dyad SQL, model, streaming, charts) |
| `lookups/` | CAMEO country and event-code lookups, read by parts 02-05 |
| `hadoop/` | The local cluster (Docker), and the ingestion, Pig, MapReduce, HBase and scaling scripts (see `hadoop/README.md`) |
| `hadoop/output/` | Captured results of the cluster runs; parts 02 and 08 display them |
| `tests/` | Local tests that run the modules and notebooks cell by cell in Docker (Spark local mode + Delta) |
| `tools/` | `build_final_notebook.py` (rebuilds the submission notebook from the parts), `make_perf_charts.py`, `check_ai_citations.py`, `gdelt_to_parquet.py` |

## Running the notebook (Databricks)

1. **Get the code into Databricks as a Git folder** (Workspace → Create → Git folder, this repository's URL). The
   notebook imports the modules in `notebooks/` and reads `lookups/` and `hadoop/output/`, so it has to be opened
   from inside the repo, not uploaded as a single file.
2. Open `notebooks/CP422_final_pipeline` and attach **serverless** compute (Databricks Free Edition works).
3. Leave the widgets at their defaults (`sample_mode = true`) and press **Run All**. Part 01 creates the schema
   `workspace.gdelt` and the volume `workspace.gdelt.raw`, then downloads October 2026 from GDELT (about 200 MB).
   A full run takes about 1 to 1.5 hours.

Nothing needs installing: serverless compute already has PySpark, Delta Lake, pandas, numpy and matplotlib. The
interactive maps in part 09 use plotly when it is available and fall back to static maps when it isn't.

| Widget | Default | Effect |
| --- | --- | --- |
| `sample_mode` | `true` | `true`: October 2026 (3.2 million events). `false`: the full date range in `00_config` (much longer) |
| `run_full_load`, `force_reload`, `source` | `false`, `false`, `download` | Part 01: full-history load, reload loaded months, download vs uploaded Parquet |
| `events_source`, `recency_days` | `auto` | Parts 03-05: which events table to read; the recency window N |
| `timing_runs` | `3` | Part 05: timed runs per version |
| `reset_stream` | `true` | Part 07: replay the stream from the start |
| `bench_runs`, `keep_bench_files` | `3`, `false` | Part 08: timed runs per point; keep the benchmark files afterwards |

Every table is written to `workspace.gdelt` with a `_sample` or `_full` suffix, and CSV/PNG/HTML exports go to
`/Volumes/workspace/gdelt/raw/exports/`. Re-running is safe: tables are overwritten or merged, not appended.

## The Hadoop cluster

The cluster runs in Docker on one PC (a NameNode, 3 workers with DataNode + NodeManager, and HBase). Setup, start-up
and every job's command are in `hadoop/README.md`. In short:

```bash
cd hadoop && docker compose up -d --build                                  # HDFS, YARN, HBase
docker exec namenode bash /opt/cp422/ingest/run_ingest.sh 2026-10-01 2026-10-31   # MapReduce ingestion
docker exec namenode bash /opt/cp422/pig/run_pig.sh                        # Pig conflict filter
docker exec namenode bash /opt/cp422/summary/bench_mr_vs_spark.sh 3        # MapReduce vs Spark
docker exec namenode bash /opt/cp422/serving/run_serving.sh                # HBase serving + lookup times
docker exec namenode bash /opt/cp422/scaling/run_scaling.sh 3              # strong/weak scaling study
```

Each script writes its log and summary to `hadoop/output/`, which is committed, so the notebook can show the results
without the cluster.

## Tests

The tests run in the cluster's Docker image without the cluster (Spark local mode). The command for each is in its
file's docstring; for example:

```bash
docker run --rm -v "$PWD":/repo -w /repo cp422/hadoop-stack:1.0 spark-submit --master "local[4]" \
  --packages io.delta:delta-spark_2.12:3.2.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.hadoop.fs.defaultFS=file:/// --conf spark.eventLog.enabled=false tests/test_stream_local.py
```

| Test | Checks |
| --- | --- |
| `test_load_local.py` | Part 01's reader and month overwrite |
| `test_clean_local.py`, `test_clean_notebook_local.py`, `test_clean_member3_compat.py` | Part 02's cleaning rules, the notebook run twice, and agreement with part 03's rules |
| `test_dyads_local.py` | Part 03-05 dyad functions |
| `test_model_local.py` | Part 06 model helpers |
| `test_stream_local.py` | Part 07 streaming logic (idempotent batches, alerts) |
| `test_member5_notebooks_local.py` | Parts 07-09 run cell by cell (`FINAL_NOTEBOOK=1` runs them from the submission notebook) |
| `hadoop/summary/test_summary_local.sh` | The MapReduce summary job in a shell pipe and in Hadoop local mode |

## Generative AI use

Claude Code (Claude Opus 5.5, Anthropic) was used for the code only. Every code cell and source file carries a
comment of the form:

```
AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted <what>. Reviewed and tested by <member>.
```

`python tools/check_ai_citations.py` lists any notebook cell or script without one (it reports none).
