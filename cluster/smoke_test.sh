#!/usr/bin/env bash
# D1 "done when": Hadoop and Spark both start and run a sample job without errors.
#
#     bash cluster/smoke_test.sh
#
# Runs four checks against the running cluster and prints PASS/FAIL for each:
#   1. HDFS        put, list, read back and fsck a file
#   2. MapReduce   the stock WordCount example on YARN
#   3. MapReduce   the stock Pi estimator on YARN
#   4. Spark       a PySpark job on YARN that writes and reads Parquet on HDFS
# A full log is kept at $BIGDATA_HOME/logs/smoke_test.log.

set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/env.sh"

LOG="$BIGDATA_HOME/logs/smoke_test.log"
mkdir -p "$(dirname "$LOG")"
: > "$LOG"
EXAMPLES="$(ls "$HADOOP_HOME"/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar | head -1)"
T=/tmp/d1_smoke_test
FAILS=0

step() { printf '\n[%s] %s\n' "$1" "$2" | tee -a "$LOG"; }
result() {
  if [[ $1 -eq 0 ]]; then echo "  PASS" | tee -a "$LOG"; else echo "  FAIL (see $LOG)" | tee -a "$LOG"; FAILS=$((FAILS+1)); fi
}

{
  echo "Smoke test $(date '+%Y-%m-%d %H:%M:%S')"
  java -version 2>&1 | head -1
  hadoop version | head -1
  spark-submit --version 2>&1 | grep -m1 -oE 'version [0-9.]+' | sed 's/^/Spark /'
  echo; jps | grep -v Jps | sort -k2
} | tee -a "$LOG"

step 1 "HDFS: put / ls / cat / fsck"
(
  set -e
  hdfs dfs -rm -r -f -skipTrash "$T" >/dev/null
  hdfs dfs -mkdir -p "$T/in"
  printf 'spark hadoop hdfs\nspark python sql\nhadoop mapreduce spark\n' > /tmp/d1_words.txt
  hdfs dfs -put -f /tmp/d1_words.txt "$T/in/words.txt"
  hdfs dfs -ls "$T/in"
  [[ "$(hdfs dfs -cat "$T/in/words.txt")" == "$(cat /tmp/d1_words.txt)" ]]
  hdfs fsck "$T/in/words.txt" -files -blocks | grep -E "Status|Total blocks|replication"
  hdfs fsck "$T/in/words.txt" | grep -q "is HEALTHY"
) >>"$LOG" 2>&1
result $?

step 2 "MapReduce on YARN: WordCount"
(
  set -e
  hadoop jar "$EXAMPLES" wordcount "$T/in" "$T/wc_out"
  hdfs dfs -cat "$T/wc_out/part-r-00000"
  [[ "$(hdfs dfs -cat "$T/wc_out/part-r-00000" | awk '$1=="spark"{print $2}')" == "3" ]]
) >>"$LOG" 2>&1
result $?
hdfs dfs -cat "$T/wc_out/part-r-00000" 2>/dev/null | sed 's/^/    /'

step 3 "MapReduce on YARN: Pi estimator (2 maps x 1000 samples)"
(
  set -e
  hadoop jar "$EXAMPLES" pi 2 1000 | tee /dev/stderr | grep -q "Estimated value of Pi is 3.1"
) >>"$LOG" 2>&1
result $?
grep "Estimated value of Pi" "$LOG" | sed 's/^/    /'

step 4 "Spark on YARN: PySpark Parquet round-trip on HDFS"
spark-submit "$HERE/spark_smoke_test.py" >>"$LOG" 2>&1
result $?
grep -E "^Spark [0-9]|Wrote and re-read|SPARK SMOKE TEST" "$LOG" | sed 's/^/    /'

hdfs dfs -rm -r -f -skipTrash "$T" >/dev/null 2>&1
rm -f /tmp/d1_words.txt

echo
if [[ $FAILS -eq 0 ]]; then
  echo "ALL 4 CHECKS PASSED — Hadoop and Spark are up. Log: $LOG"
else
  echo "$FAILS CHECK(S) FAILED. Log: $LOG"
  exit 1
fi
