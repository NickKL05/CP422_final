#!/usr/bin/env python3
"""Render the local cluster's performance results to PNG (Andrew Lin's task, completed by Nick Kunde-Lenny).

    python tools/make_perf_charts.py [--bench-dir hadoop/output/benchmark] [--out hadoop/output/benchmark/charts]
                                     [--databricks-dir <folder with notebook 08's CSV exports>]

Reads the CSVs that the cluster scripts write to hadoop/output/benchmark/ and draws, with notebooks/perf_charts.py:
  scaling.png          strong-scaling speedup with the Amdahl fit, and strong/weak efficiency (scaling_runs.csv)
  lookup_latency.png   HBase vs Spark lookup latency (hbase_lookup_latency.csv + spark_lookup_latency.csv)
  mr_vs_spark.png      Member 2's MapReduce vs Spark benchmark (mr_vs_spark.csv), if it has been run
With --databricks-dir, it also redraws notebook 08's charts from its exported m5_bench_summary_*.csv and
m5_bench_storage_*.csv (download them from the volume's exports/member5 folder).

Needs Python 3 with matplotlib; the scaling maths is in notebooks/bench_common.py (no other dependencies).

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script. Reviewed and tested by Nick Kunde-Lenny.
"""
import argparse
import glob
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "notebooks"))
import matplotlib  # noqa: E402

matplotlib.use("Agg")
import bench_common as bc  # noqa: E402
import perf_charts as pc  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bench-dir", default=os.path.join(REPO, "hadoop", "output", "benchmark"))
    ap.add_argument("--out", default=None, help="default: <bench-dir>/charts")
    ap.add_argument("--databricks-dir", default=None)
    args = ap.parse_args()
    out = args.out or os.path.join(args.bench_dir, "charts")
    made = []

    def csv(name, folder=args.bench_dir):
        path = os.path.join(folder, name)
        return bc.read_csv(path) if os.path.isfile(path) else None

    runs = csv("scaling_runs.csv")
    if runs:
        rows, fits = bc.scaling_table(runs)
        made.append(pc.save(pc.scaling_chart(rows, fits), os.path.join(out, "scaling.png")))
        print(f"scaling: {len(runs)} runs; Amdahl f (strong) = {fits.get('strong')}, Gustafson f (weak) = "
              f"{fits.get('weak')}")
    else:
        print("scaling_runs.csv not found: run hadoop/scaling/run_scaling.sh first")

    lookups = (csv("hbase_lookup_latency.csv") or []) + (csv("spark_lookup_latency.csv") or [])
    if lookups:
        made.append(pc.save(pc.lookup_latency_chart(lookups), os.path.join(out, "lookup_latency.png")))
    else:
        print("lookup latency CSVs not found: run hadoop/serving/run_serving.sh first")

    mr = csv("mr_vs_spark.csv")
    if mr:
        made.append(pc.save(pc.mr_vs_spark_chart(mr), os.path.join(out, "mr_vs_spark.png")))
    else:
        print("mr_vs_spark.csv not found: Member 2's hadoop/summary/bench_mr_vs_spark.sh has not been run")

    if args.databricks_dir:
        for summary_path in sorted(glob.glob(os.path.join(args.databricks_dir, "m5_bench_summary_*.csv"))):
            suffix = os.path.basename(summary_path)[len("m5_bench_summary"):-len(".csv")]
            summary = bc.read_csv(summary_path)
            storage = csv(f"m5_bench_storage{suffix}.csv", args.databricks_dir) or []
            made.append(pc.save(pc.size_chart(summary), os.path.join(out, f"runtime_vs_size{suffix}.png")))
            if storage:
                made.append(pc.save(pc.format_chart(summary, storage),
                                    os.path.join(out, f"csv_vs_parquet{suffix}.png")))
            if any(r["experiment"] == "partitions" for r in summary):
                made.append(pc.save(pc.partitions_chart(summary),
                                    os.path.join(out, f"shuffle_partitions{suffix}.png")))

    for path in made:
        print(f"wrote {os.path.relpath(path, REPO)}")
    if not made:
        sys.exit("no charts drawn")


if __name__ == "__main__":
    main()
