"""Timing and scaling helpers for Andrew Lin's performance work, completed by Nick Kunde-Lenny.

Used by notebook 08 (benchmarks and charts) and by the cluster jobs in hadoop/serving/ and hadoop/scaling/. The
namenode container mounts notebooks/ read-only at /opt/repo/notebooks. This is plain Python, with no Spark, NumPy or
pandas, so it runs inside the cluster containers unchanged.

Scaling models (n = executor cores; T(n) = median job seconds):
  strong scaling (fixed input):   speedup S(n) = T(1) / T(n), efficiency E(n) = S(n) / n
      Amdahl's law:  S(n) = 1 / (f + (1 - f) / n), where f is the serial fraction. f is fitted by least squares on
      the linear form 1/S = f + (1 - f)/n, which is y - x = f (1 - x) with x = 1/n and y = 1/S.
      The Karp-Flatt metric e(n) = (1/S - 1/n) / (1 - 1/n) is the serial fraction implied by each measured point. If
      e(n) grows with n, overhead (scheduling, shuffle, stragglers) grows with n, beyond a fixed serial part.
  weak scaling (input grows with n):  efficiency E_w(n) = T(1) / T(n), scaled speedup S_w(n) = n * E_w(n)
      Gustafson's law:  S_w(n) = n - f (n - 1), with f fitted by least squares the same way.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this module (percentiles, latency summaries, Amdahl and
Gustafson fits, Karp-Flatt metric, scaling table, CSV helpers). Reviewed and tested by Nick Kunde-Lenny.
"""
import csv
import math
import os
import statistics


# --- latency ----------------------------------------------------------------------------------------------------
def percentile(xs, p):
    """Nearest-rank percentile (p in 0..100): the smallest value with at least p% of the samples at or below it."""
    s = sorted(xs)
    if not s:
        return None
    k = max(1, math.ceil(p / 100.0 * len(s)))
    return s[min(k, len(s)) - 1]


def latency_summary(samples_ms):
    """n, p50/p95/p99, mean and max of a list of latencies in milliseconds."""
    if not samples_ms:
        return {"n": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "mean_ms": None, "max_ms": None}
    return {"n": len(samples_ms), "p50_ms": percentile(samples_ms, 50), "p95_ms": percentile(samples_ms, 95),
            "p99_ms": percentile(samples_ms, 99), "mean_ms": statistics.fmean(samples_ms), "max_ms": max(samples_ms)}


# --- scaling laws -----------------------------------------------------------------------------------------------
def amdahl_speedup(n, f):
    return 1.0 / (f + (1.0 - f) / n)


def gustafson_speedup(n, f):
    return n - f * (n - 1)


def _clamp01(x):
    return min(1.0, max(0.0, x))


def fit_amdahl(points):
    """Serial fraction f from measured strong-scaling points [(n, speedup), ...]; n = 1 carries no information."""
    pts = [(1.0 / n, 1.0 / s) for n, s in points if n > 1 and s > 0]
    den = sum((1 - x) ** 2 for x, _ in pts)
    return _clamp01(sum((y - x) * (1 - x) for x, y in pts) / den) if den else None


def fit_gustafson(points):
    """Serial fraction f from measured weak-scaling points [(n, scaled speedup), ...]."""
    pts = [(n, s) for n, s in points if n > 1]
    den = sum((n - 1) ** 2 for n, _ in pts)
    return _clamp01(sum((n - s) * (n - 1) for n, s in pts) / den) if den else None


def karp_flatt(n, speedup):
    return (1.0 / speedup - 1.0 / n) / (1.0 - 1.0 / n) if n > 1 and speedup else None


def scaling_table(runs):
    """Summarise scaling runs into one row per (mode, total cores), plus the fitted serial fractions.

    runs: dicts with mode ('strong' or 'weak'), total_cores, executors, cores_per_executor, job_seconds and,
    optionally, input_rows and input_bytes. A single-core configuration is required as the base. Returns (rows, fits)."""
    groups = {}
    for r in runs:
        groups.setdefault((r["mode"], int(r["total_cores"])), []).append(r)
    rows, fits = [], {}
    for mode in ("strong", "weak"):
        keys = sorted(n for m, n in groups if m == mode)
        if 1 not in keys:
            continue
        med = {n: statistics.median(float(r["job_seconds"]) for r in groups[(mode, n)]) for n in keys}
        t1 = med[1]
        pts = []
        for n in keys:
            g = groups[(mode, n)]
            secs = [float(r["job_seconds"]) for r in g]
            eff = t1 / med[n] if mode == "weak" else (t1 / med[n]) / n
            speed = t1 / med[n] if mode == "strong" else n * (t1 / med[n])
            pts.append((n, speed))
            rows.append({"mode": mode, "total_cores": n, "executors": int(g[0]["executors"]),
                         "cores_per_executor": int(g[0]["cores_per_executor"]), "runs": len(g),
                         "median_seconds": med[n], "min_seconds": min(secs), "max_seconds": max(secs),
                         "input_rows": g[0].get("input_rows"), "input_bytes": g[0].get("input_bytes"),
                         "speedup": speed, "efficiency": eff,
                         "karp_flatt": karp_flatt(n, speed) if mode == "strong" else None})
        f = fit_amdahl(pts) if mode == "strong" else fit_gustafson(pts)
        fits[mode] = f
        for row in rows:
            if row["mode"] == mode:
                n = row["total_cores"]
                row["model_speedup"] = (amdahl_speedup(n, f) if mode == "strong" else gustafson_speedup(n, f)) \
                    if f is not None else None
    return rows, fits


# --- CSV --------------------------------------------------------------------------------------------------------
def read_csv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def write_csv(path, rows, fields=None):
    """Write dicts as CSV (fields = the first row's keys by default). Floats keep full precision."""
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    fields = fields or (list(rows[0].keys()) if rows else [])
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in fields})
