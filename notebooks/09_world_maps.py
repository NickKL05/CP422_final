# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · World maps of tone and conflict by country (Andrew Lin's task, completed by Nick Kunde-Lenny)
# MAGIC
# MAGIC AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this notebook (per-country measures, maps, exports). Reviewed and tested by Nick Kunde-Lenny.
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

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (the repo's standard widget cell). Reviewed and tested by Nick Kunde-Lenny.
# Declared here, not only in 00_config: a widget created inside a %run notebook does not appear in this notebook's
# parameter bar. Every top-level notebook in the repo starts with this cell.
dbutils.widgets.dropdown("sample_mode", "true", ["true", "false"], "SAMPLE_MODE")

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (settings, inputs, checks). Reviewed and tested by Nick Kunde-Lenny.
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

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (per-country aggregation). Reviewed and tested by Nick Kunde-Lenny.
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

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by Nick Kunde-Lenny.
cols = ["country", "name", "events", "tone", "tone_vs_world", "conflict_share", "goldstein_mean", "partners"]
print("most negative tone:")
display(mapped.nsmallest(10, "tone")[cols])
print("highest material-conflict share:")
display(mapped.nlargest(10, "conflict_share")[cols])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Maps

# COMMAND ----------

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (map calls and files). Reviewed and tested by Nick Kunde-Lenny.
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

# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell (exports). Reviewed and tested by Nick Kunde-Lenny.
(spark.createDataFrame(country_pd).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_MAP))
os.makedirs(EXPORT_DIR, exist_ok=True)
country_pd.to_csv(f"{EXPORT_DIR}/m5_country_map{SUFFIX}.csv", index=False)
print(f"wrote {T_MAP}, {EXPORT_DIR}/m5_country_map{SUFFIX}.csv, {interactive} HTML map(s) in {MAP_DIR} "
      f"and 2 PNG maps in {CHART_DIR}")
