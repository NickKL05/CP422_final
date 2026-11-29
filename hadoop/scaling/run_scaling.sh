#!/usr/bin/env bash
# Strong and weak scaling of Spark on the local YARN cluster, over executor cores 1, 2, 4 and 8 (Andrew Lin's task,
# completed by Nick Kunde-Lenny). Run INSIDE the namenode container, with nothing else running on the cluster:
#   docker exec namenode bash /opt/cp422/scaling/run_scaling.sh [runs=3]
#
# Workload: Member 2's events-per-country-per-day job, hadoop/summary/summary_spark.py, unchanged. It is the same job
# that the MR-vs-Spark benchmark times. Its job_seconds starts once the session is up and every executor has
# registered (minRegisteredResourcesRatio=1.0 below), so the curves measure the parallel work, not YARN start-up.
#   strong: the whole of October (31 daily files, 1.2 GB) in every configuration
#   weak:   3 daily files per core (1 core: 3 files ... 8 cores: 24 files)
# Configurations (executors x cores per executor). Each executor is 512m heap + 384m overhead, a 1 GB container:
#   1x1, 1x2, 1x4 on one worker; 2x4 on two workers. A worker has 4 vcores, and the Spark AM takes one vcore on a
#   third worker.
# Settings held fixed in every run:
#   * spark.sql.files.maxPartitionBytes=16m, so October gives about 80 input tasks. With the 128 MB default, Spark
#     packs it into about 15 tasks, and 8 cores would sit idle in the last wave.
#   * dynamic allocation off, adaptive partition coalescing off.
# Shuffle partitions (the reduce tasks, and the output files they write to HDFS):
#   strong: 8 in every configuration, because the whole job is held fixed;
#   weak:   1 per core, so the work PER CORE is the same in every stage: about 8 input tasks per core (3 files of
#           about 40 MB in 16 MB splits) and 1 reduce task per core. A fixed 8 partitions (the first version of this
#           study, kept as scaling_runs_v1_fixed8.csv) makes 1 core run 8 reduce tasks and write 8 HDFS files one after
#           another while 8 cores do them in parallel, which showed up as a weak-scaling efficiency above 1.
# Not held fixed, because a worker has 2 GB for YARN: heap per core is 512 MB (1x1), 256 MB (1x2), 128 MB (1x4 and
# 2x4). A 4-core executor with 512 MB per core would need a 2.4 GB container. Keep this in mind when reading the
# 4- and 8-core points.
# Order: one untimed warm-up read of the input, then RUNS rounds. Each round runs every (mode, configuration) once,
# and even rounds reverse the configuration order, so a slow period on the host doesn't always hit the same one.
#
# Output (hadoop/output/benchmark/): scaling_runs.csv (one row per run), and scaling_summary.csv and
# scaling_summary.txt from scaling_summary.py (medians, speedup, efficiency, Karp-Flatt, Amdahl and Gustafson fits).
# Spark logs go to hadoop/output/scaling/logs/.
#
# AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this script (configurations, fixed settings, run
# order, CSV). Reviewed and tested by Nick Kunde-Lenny.
set -euo pipefail

RUNS="${1:-3}"
HERE="$(cd "$(dirname "$0")" && pwd)"
JOB=/opt/cp422/summary/summary_spark.py
SRC=/gdelt/raw/events/year=2026/month=10
OUT_DIR=/opt/cp422/output/benchmark
LOG_DIR=/opt/cp422/output/scaling/logs
CSV="$OUT_DIR/scaling_runs.csv"
FILES_PER_CORE=3
STRONG_SHUFFLE_PARTITIONS=8
CONFIGS=(1x1 1x2 1x4 2x4)
mkdir -p "$OUT_DIR" "$LOG_DIR"

mapfile -t ALL < <(hdfs dfs -ls -C "$SRC" | grep '\.export\.CSV$' | sort)
[ "${#ALL[@]}" -ge 24 ] || { echo "need at least 24 daily files in $SRC, found ${#ALL[@]}" >&2; exit 1; }

now() { date +%s.%N; }
elapsed() { awk -v s="$1" -v e="$2" 'BEGIN{printf "%.2f", e - s}'; }
field() { echo "$1" | tr ' ' '\n' | awk -F= -v k="$2" '$1 == k && !seen { print $2; seen = 1 }'; }
first_files_glob() {  # the month's first N files as one Hadoop glob: /dir/{a,b,c}
  echo "$SRC/{$(printf '%s\n' "${ALL[@]:0:$1}" | xargs -n1 basename | paste -sd, -)}"
}

run_one() {  # mode config round
  local mode=$1 cfg=$2 round=$3 e c n files input bytes tag log t0 t1 R reg sp
  e=${cfg%x*}; c=${cfg#*x}; n=$((e * c))
  if [ "$mode" = strong ]; then files=${#ALL[@]}; input="$SRC/*.export.CSV"; sp=$STRONG_SHUFFLE_PARTITIONS
  else files=$((FILES_PER_CORE * n)); input=$(first_files_glob "$files"); sp=$n; fi
  bytes=$(hdfs dfs -du "$input" | awk '{s += $1} END {print s}')
  tag="${mode}_${cfg}_r${round}"
  log="$LOG_DIR/$tag.log"
  hdfs dfs -rm -r -f -skipTrash "/gdelt/scaling/$tag" >/dev/null 2>&1 || true
  t0=$(now)
  spark-submit --master yarn --deploy-mode client \
    --num-executors "$e" --executor-cores "$c" --executor-memory 512m \
    --conf spark.executor.memoryOverhead=384m --conf spark.dynamicAllocation.enabled=false \
    --conf spark.sql.files.maxPartitionBytes=16m --conf spark.sql.adaptive.coalescePartitions.enabled=false \
    --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
    --conf spark.scheduler.maxRegisteredResourcesWaitingTime=120s \
    "$JOB" "$input" "/gdelt/scaling/$tag" --shuffle-partitions "$sp" --app-name "cp422-scaling-$tag" > "$log" 2>&1 \
    || { tail -n 30 "$log"; echo "run $tag FAILED (log: $log)" >&2; exit 1; }
  t1=$(now)
  R=$(grep '^RESULT ' "$log" | tail -n 1)
  reg=$(grep -c 'Registered executor' "$log" || true)
  hdfs dfs -rm -r -f -skipTrash "/gdelt/scaling/$tag" >/dev/null 2>&1 || true
  echo "$(date -u +%FT%TZ),$mode,$e,$c,$n,$round,$files,$bytes,$(field "$R" input_rows),$(field "$R" job_seconds),$(elapsed "$t0" "$t1"),$reg,$sp" >> "$CSV"
  printf '%-6s %s round %d: %2d files %5.0f MB  %d shuffle partitions  job %6.1fs  wall %6.1fs  executors %s/%s\n' \
    "$mode" "$cfg" "$round" "$files" "$(awk -v b="$bytes" 'BEGIN{print b / 1e6}')" "$sp" \
    "$(field "$R" job_seconds)" "$(elapsed "$t0" "$t1")" "$reg" "$e"
  if [ "$reg" -lt "$e" ]; then echo "WARNING: $tag got $reg of $e executors; that run is not comparable" >&2; fi
}

echo "timestamp_utc,mode,executors,cores_per_executor,total_cores,run,input_files,input_bytes,input_rows,job_seconds,wall_seconds,executors_registered,shuffle_partitions" > "$CSV"
echo "== warm-up (untimed): reading $SRC once"
hdfs dfs -cat "$SRC/*.export.CSV" > /dev/null
START=$(now)
for round in $(seq 1 "$RUNS"); do
  if [ $((round % 2)) -eq 1 ]; then order=("${CONFIGS[@]}"); else order=(2x4 1x4 1x2 1x1); fi
  for mode in strong weak; do
    for cfg in "${order[@]}"; do run_one "$mode" "$cfg" "$round"; done
  done
done
echo "== $((RUNS * 8)) runs in $(elapsed "$START" "$(now)") s"
python3 "$HERE/scaling_summary.py" "$CSV" "$OUT_DIR/scaling_summary.csv" | tee "$OUT_DIR/scaling_summary.txt"
