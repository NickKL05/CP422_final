#!/usr/bin/env python3
"""Merge notebooks 00-09 into the single submission notebook notebooks/CP422_final_pipeline.py.

    python tools/build_final_notebook.py

The course asks for one notebook. The ten part notebooks stay in the repo (each owner's work, runnable on its own);
this script stitches them into one Databricks notebook that runs the whole pipeline top to bottom with Run All:

  * one sample_mode widget and one copy of 00_config at the top, instead of a widget + "%run ./00_config" per part;
  * every part's own widgets are declared through _dropdown(), which skips a widget that already exists;
  * before each part, spark.sql.shuffle.partitions is put back to its starting value, because notebook 03 changes
    it and, as separate notebooks, every part started from the default;
  * every other cell (markdown, code, AI citations) is copied unchanged, in order 01 -> 09.

The notebook must stay in notebooks/ next to the *_common.py modules, lookups/ and hadoop/output/, which it reads.
Re-run this script after editing any part notebook, then commit both.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script. Reviewed and tested by Nick Kunde-Lenny.
"""
import os
import re

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NB = os.path.join(REPO, "notebooks")
OUT = os.path.join(NB, "CP422_final_pipeline.py")
PARTS = ["01_load_gdelt", "02_clean_events", "03_dyad_tone_index", "04_actor_network", "05_skew_salting_ab",
         "06_escalation_model", "07_streaming_alerts", "08_benchmarks", "09_world_maps"]
SEP = "\n# COMMAND ----------\n"
HEADER = "# Databricks notebook source"
CITE = "# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this cell. Reviewed and tested by {}."

INTRO = """# MAGIC %md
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
# MAGIC (`python tools/check_ai_citations.py` lists any block without one)."""

WIDGET_CELL = CITE.format("Nick Kunde-Lenny") + """
# One sample_mode widget for the whole pipeline. Every part's own widgets are declared with _dropdown(), which keeps a
# widget that already exists, so Run All works the same the first time and on every re-run.
dbutils.widgets.dropdown("sample_mode", "true", ["true", "false"], "SAMPLE_MODE")


def _dropdown(name, default, choices, label):
    \"\"\"dbutils.widgets.dropdown, unless a widget with this name already exists.\"\"\"
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.dropdown(name, default, choices, label)"""

SHUFFLE_START = CITE.format("Nick Kunde-Lenny") + """
# Remember the starting shuffle setting: part 03 changes it, and each part should start from the same value it had
# as a separate notebook. On serverless the setting may be read-only, which is fine.
try:
    _SHUFFLE_DEFAULT = spark.conf.get("spark.sql.shuffle.partitions")
except Exception:
    _SHUFFLE_DEFAULT = None
print(f"spark.sql.shuffle.partitions at start: {_SHUFFLE_DEFAULT}")"""

SECTION_START = CITE.format("Nick Kunde-Lenny") + """
# Start part {part} from the same Spark settings it would have as a separate notebook.
if _SHUFFLE_DEFAULT is not None:
    try:
        spark.conf.set("spark.sql.shuffle.partitions", _SHUFFLE_DEFAULT)
    except Exception:
        pass"""


def cells(name):
    text = open(os.path.join(NB, name + ".py"), encoding="utf-8").read().replace("\r\n", "\n")
    assert text.startswith(HEADER), name
    return [c.strip("\n") for c in text[len(HEADER):].split("# COMMAND ----------")]


def is_markdown(cell):
    return all(ln.startswith("# MAGIC") for ln in cell.splitlines() if ln.strip())


def build():
    out = [INTRO, WIDGET_CELL]
    config = cells("00_config")
    out += config                       # its markdown + the settings cell (reads the widget declared above)
    out.append(SHUFFLE_START)
    for part in PARTS:
        cs = cells(part)
        title, widget, run = cs[0], cs[1], cs[2]
        assert is_markdown(title), part
        assert 'dbutils.widgets.dropdown("sample_mode"' in widget, (part, widget[:80])
        assert run.strip().endswith("# MAGIC %run ./00_config"), (part, run[-60:])
        out.append(title)
        out.append(SECTION_START.format(part=part[:2]))
        for c in cs[3:]:
            if not c.strip():
                continue
            if not is_markdown(c):
                c = c.replace("dbutils.widgets.dropdown(", "_dropdown(")
            out.append(c)
    text = HEADER + "\n" + SEP.join(out) + "\n"
    assert not re.search(r"(?m)^# MAGIC %run", text), "a %run cell is left"
    with open(OUT, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    n_code = sum(1 for c in out if not is_markdown(c))
    print(f"wrote {os.path.relpath(OUT, REPO)}: {len(out)} cells ({n_code} code), parts {PARTS[0][:2]}-{PARTS[-1][:2]}")


if __name__ == "__main__":
    build()
