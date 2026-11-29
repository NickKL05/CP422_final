#!/usr/bin/env python3
"""Lookup-time benchmark for the dyad tone index in HBase (Andrew Lin's task, completed by Nick Kunde-Lenny).

    docker exec namenode python3 /opt/cp422/serving/hbase_lookup_bench.py [--gets 2000]

The script runs in the namenode container and talks to the HBase Thrift server in the hbase container, the same path
a client application would use. It first lists every row key (a key-only scan) and runs 300 untimed gets as a
warm-up. Then it times each operation separately:
  get_row          one dyad-day, all 12 columns (a random existing key)
  get_one_column   one dyad-day, only d:tone_rolling7_wmean
  get_missing      a key that does not exist (a real dyad, a date outside the data)
  multi_get_100    100 random dyad-days in one call
  scan_dyad_7days  one dyad over 7 days: start row dyad#yyyyMMdd, stop row 7 days later
  scan_dyad_month  one dyad's whole curve: a row-prefix scan on "dyad#"
  scan_busy_dyad_month  the same scan for one of the 50 dyads with the most days (a full curve of about 24 rows)
Each timing covers the whole call, including reading every returned row.

Output in /opt/cp422/output/benchmark (hadoop/output/benchmark):
  hbase_lookup_latency.csv   one row per operation: n, p50/p95/p99, mean and max in ms, rows per call
  hbase_lookup_samples.csv   every timed call (engine, op, i, ms, rows), for the distribution chart
The summary is also printed. Percentiles are nearest-rank (bench_common.percentile).

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this benchmark (operation set, sampling, timing,
outputs). Reviewed and tested by Nick Kunde-Lenny.
"""
import argparse
import datetime as dt
import random
import sys
import time

sys.path.insert(0, "/opt/repo/notebooks")
import bench_common as bc  # noqa: E402
import happybase  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", default="hbase")
    ap.add_argument("--port", type=int, default=9090)
    ap.add_argument("--table", default="dyad_tone")
    ap.add_argument("--gets", type=int, default=2000)
    ap.add_argument("--misses", type=int, default=500)
    ap.add_argument("--multi", type=int, default=100, help="number of 100-key multi-gets")
    ap.add_argument("--scans", type=int, default=300)
    ap.add_argument("--seed", type=int, default=422)
    ap.add_argument("--out-dir", default="/opt/cp422/output/benchmark")
    args = ap.parse_args()
    rnd = random.Random(args.seed)

    conn = happybase.Connection(args.host, args.port, timeout=60_000)
    table = conn.table(args.table)
    t0 = time.perf_counter()
    keys = [k for k, _ in table.scan(filter=b"FirstKeyOnlyFilter() AND KeyOnlyFilter()", batch_size=5000)]
    print(f"{len(keys):,} row keys listed in {time.perf_counter() - t0:.1f}s")
    if not keys:
        sys.exit("the table is empty: run build_and_load.py first")
    dyads = sorted({k.split(b"#")[0] for k in keys})
    days_per_dyad = {}
    for k in keys:
        days_per_dyad[k.split(b"#")[0]] = days_per_dyad.get(k.split(b"#")[0], 0) + 1
    # Most dyads are sparse (a few days), so a random dyad's "month" is only a couple of rows. The busiest 50 dyads
    # have a full curve (about 24 days), which is the read a dashboard of the main dyads would make.
    busy = sorted(days_per_dyad, key=lambda d: (-days_per_dyad[d], d))[:50]

    def seven_days(k):
        dyad, day = k.split(b"#")
        stop = dt.datetime.strptime(day.decode(), "%Y%m%d") + dt.timedelta(days=7)
        return k, dyad + b"#" + stop.strftime("%Y%m%d").encode()

    for k in rnd.sample(keys, min(300, len(keys))):           # warm-up: connections, region location, block cache
        table.row(k)

    ops = {
        "get_row": (args.gets, lambda: table.row(rnd.choice(keys))),
        "get_one_column": (args.gets, lambda: table.row(rnd.choice(keys), columns=[b"d:tone_rolling7_wmean"])),
        "get_missing": (args.misses, lambda: table.row(rnd.choice(dyads) + b"#20200101")),
        "multi_get_100": (args.multi, lambda: table.rows(rnd.sample(keys, 100))),
        "scan_dyad_7days": (args.scans, lambda: list(table.scan(*seven_days(rnd.choice(keys))))),
        "scan_dyad_month": (args.scans, lambda: list(table.scan(row_prefix=rnd.choice(dyads) + b"#"))),
        "scan_busy_dyad_month": (args.scans, lambda: list(table.scan(row_prefix=rnd.choice(busy) + b"#"))),
    }
    samples, summary = [], []
    for op, (n, call) in ops.items():
        ms, rows = [], []
        for i in range(n):
            t1 = time.perf_counter()
            res = call()
            ms.append((time.perf_counter() - t1) * 1000)
            rows.append(len(res) if isinstance(res, list) else int(bool(res)))
            samples.append({"engine": "hbase_thrift", "op": op, "i": i, "ms": ms[-1], "rows": rows[-1]})
        s = {"engine": "hbase_thrift", "op": op, **bc.latency_summary(ms), "rows_per_op_median": bc.percentile(rows, 50)}
        summary.append(s)
        print(f"{op:16s} n={s['n']:5d}  p50 {s['p50_ms']:7.2f} ms  p95 {s['p95_ms']:7.2f} ms  "
              f"p99 {s['p99_ms']:7.2f} ms  max {s['max_ms']:8.2f} ms  rows/call {s['rows_per_op_median']}")
    bc.write_csv(f"{args.out_dir}/hbase_lookup_samples.csv", samples, ["engine", "op", "i", "ms", "rows"])
    bc.write_csv(f"{args.out_dir}/hbase_lookup_latency.csv", summary,
                 ["engine", "op", "n", "p50_ms", "p95_ms", "p99_ms", "mean_ms", "max_ms", "rows_per_op_median"])
    misses_ok = all(s["rows"] == 0 for s in samples if s["op"] == "get_missing")
    hits_ok = all(s["rows"] == 1 for s in samples if s["op"] in ("get_row", "get_one_column"))
    print(f"checks: every get_row/get_one_column returned a row: {hits_ok}; every get_missing returned none: {misses_ok}")
    print(f"wrote {args.out_dir}/hbase_lookup_latency.csv and hbase_lookup_samples.csv")
    conn.close()
    sys.exit(0 if hits_ok and misses_ok else 1)


if __name__ == "__main__":
    main()
