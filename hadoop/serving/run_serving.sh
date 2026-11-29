#!/usr/bin/env bash
# Serving layer end to end (Andrew Lin's task, completed by Nick Kunde-Lenny). Run INSIDE the namenode container, with the
# cluster and HBase up and nothing else running:
#   docker exec namenode bash /opt/cp422/serving/run_serving.sh
#
#   1. build_and_load.py (Spark on YARN): Member 3's daily dyad tone index from the October files in HDFS, then
#      Parquet in HDFS, the HBase table dyad_tone (key dyad#yyyyMMdd), the load checks and Spark's lookup times
#   2. hbase_lookup_bench.py: HBase lookup times over Thrift (gets, multi-gets, range and prefix scans)
#   3. dyad_curve.py CHN_USA: one curve read back, as a client would
# Output: hadoop/output/serving/ (logs, load_summary.txt, the example curve) and hadoop/output/benchmark/ (CSVs).
#
# Executors: 3 x 2 cores x 640m heap + 384m overhead = 1 GB containers. One fits next to the 1 GB Spark AM on a
# 2 GB worker; the default 768m executor would not.
#
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script. Reviewed and tested by Nick Kunde-Lenny.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
OUT=/opt/cp422/output/serving
mkdir -p "$OUT" /opt/cp422/output/benchmark
nc -z hbase 9090 || { echo "HBase Thrift (hbase:9090) is not reachable; is the hbase container up?" >&2; exit 1; }
[ -f /opt/repo/notebooks/dyad_common.py ] || { echo "/opt/repo/notebooks is not mounted (docker compose up -d)" >&2; exit 1; }

echo "== 1/3 build the index on YARN and load HBase"
spark-submit \
  --master yarn --deploy-mode client \
  --num-executors 3 --executor-cores 2 --executor-memory 640m \
  --conf spark.executor.memoryOverhead=384m --conf spark.dynamicAllocation.enabled=false \
  --py-files /opt/repo/notebooks/dyad_common.py,/opt/repo/notebooks/gdelt_common.py,/opt/repo/notebooks/bench_common.py \
  "$HERE/build_and_load.py" "$@" 2>&1 | grep -v -E '^\s*$|WARN (NativeCodeLoader|Client|Utils|DomainSocketFactory)' \
  | tee "$OUT/build_and_load.log"

echo "== 2/3 HBase lookup benchmark"
python3 "$HERE/hbase_lookup_bench.py" 2>&1 | tee "$OUT/hbase_lookup_bench.log"

echo "== 3/3 one curve read back"
python3 "$HERE/dyad_curve.py" CHN_USA 20261001 20261031 2>&1 | tee "$OUT/dyad_curve_CHN_USA.txt"
