#!/usr/bin/env python3
"""Summarise scaling_runs.csv: medians, speedup, efficiency, Karp-Flatt metric, and the Amdahl and Gustafson fits.

    python3 scaling_summary.py scaling_runs.csv [scaling_summary.csv]

Runs in the namenode container (run_scaling.sh calls it) or from the repo root on any machine with Python 3. The
maths is in notebooks/bench_common.py, shared with notebook 08's charts.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script. Reviewed and tested by Nick Kunde-Lenny.
"""
import os
import sys

for p in ("/opt/repo/notebooks", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "notebooks")):
    if os.path.isfile(os.path.join(p, "bench_common.py")):
        sys.path.insert(0, p)
        break
import bench_common as bc  # noqa: E402

FIELDS = ["mode", "total_cores", "executors", "cores_per_executor", "runs", "median_seconds", "min_seconds",
          "max_seconds", "input_rows", "input_bytes", "speedup", "efficiency", "karp_flatt", "model_speedup"]


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    runs = bc.read_csv(sys.argv[1])
    bad = [r for r in runs if int(r["executors_registered"] or 0) < int(r["executors"])]
    rows, fits = bc.scaling_table(runs)
    if len(sys.argv) > 2:
        bc.write_csv(sys.argv[2], rows, FIELDS)

    print(f"Scaling study: {len(runs)} runs from {sys.argv[1]}")
    if bad:
        print(f"WARNING: {len(bad)} run(s) got fewer executors than requested: "
              + ", ".join(f"{r['mode']} {r['executors']}x{r['cores_per_executor']} run {r['run']}" for r in bad))
    for mode in ("strong", "weak"):
        sel = [r for r in rows if r["mode"] == mode]
        if not sel:
            continue
        f = fits.get(mode)
        law = "Amdahl" if mode == "strong" else "Gustafson"
        print(f"\n{mode} scaling ({'fixed input, 8 shuffle partitions' if mode == 'strong' else '3 files and 1 shuffle partition per core'}); "
              f"{law} serial fraction f = {f:.3f}" if f is not None else f"\n{mode} scaling")
        print(f"  {'cores':>5s} {'config':>6s} {'files MB':>9s} {'median s':>9s} {'min-max s':>13s} "
              f"{'speedup':>8s} {'eff.':>6s} {'Karp-F.':>8s} {law + ' S':>12s}")
        for r in sel:
            kf = "" if r["karp_flatt"] is None else f"{r['karp_flatt']:.3f}"
            ms = "" if r.get("model_speedup") is None else f"{r['model_speedup']:.2f}"
            mb = float(r["input_bytes"] or 0) / 1e6
            print(f"  {r['total_cores']:5d} {r['executors']}x{r['cores_per_executor']:<4d} {mb:9.0f} "
                  f"{r['median_seconds']:9.1f} {r['min_seconds']:6.1f}-{r['max_seconds']:<6.1f} "
                  f"{r['speedup']:8.2f} {r['efficiency']:6.2f} {kf:>8s} {ms:>12s}")
        if mode == "strong" and f:
            print(f"  Amdahl limit with this f: speedup <= 1/f = {1 / f:.1f}x however many cores are added")


if __name__ == "__main__":
    main()
