#!/usr/bin/env python3
"""Print one dyad's tone curve from HBase, as a client application would read it.

    docker exec namenode python3 /opt/cp422/serving/dyad_curve.py CHN_USA [20261001 20261031]

The dyad key is the two CAMEO codes in sorted order (CHN_USA, not USA_CHN). The dates are inclusive and default to the
whole table. The script issues a single range scan from dyad#start to dyad#(end + 1 day).

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script. Reviewed and tested by Nick Kunde-Lenny.
"""
import datetime as dt
import sys
import time

import happybase


def main():
    if len(sys.argv) not in (2, 4):
        sys.exit(__doc__)
    dyad = "_".join(sorted(sys.argv[1].upper().split("_")))
    start, end = (sys.argv[2], sys.argv[3]) if len(sys.argv) == 4 else ("00000000", "99991230")
    stop = (dt.datetime.strptime(end, "%Y%m%d") + dt.timedelta(days=1)).strftime("%Y%m%d")
    table = happybase.Connection("hbase", 9090, timeout=60_000).table("dyad_tone")
    t0 = time.perf_counter()
    rows = list(table.scan(row_start=f"{dyad}#{start}".encode(), row_stop=f"{dyad}#{stop}".encode()))
    ms = (time.perf_counter() - t0) * 1000
    print(f"{dyad}: {len(rows)} days from HBase in {ms:.1f} ms (scan {dyad}#{start} .. {dyad}#{stop})")
    print(f"{'date':10s} {'events':>7s} {'conflict':>8s} {'tone_day':>9s} {'tone_7d':>8s}")
    for key, cols in rows:
        get = lambda c: cols.get(b"d:" + c.encode(), b"").decode()  # noqa: E731
        print(f"{key.decode().split('#')[1]:10s} {get('n_events'):>7s} {get('material_conflict_events'):>8s} "
              f"{float(get('tone_wmean_day')):9.3f} {float(get('tone_rolling7_wmean')):8.3f}")


if __name__ == "__main__":
    main()
