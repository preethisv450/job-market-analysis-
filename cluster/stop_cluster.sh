#!/usr/bin/env bash
# Stop every daemon started by start_cluster.sh. HDFS and MongoDB data are kept.
#
#     bash cluster/stop_cluster.sh

set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/env.sh"

# Kafka first: a clean shutdown writes its log end offsets and skips recovery next start.
kpid="$(jps | awk '$2 == "Kafka" {print $1}')"
if [[ -n "$kpid" ]]; then
  kill "$kpid"
  for _ in $(seq 30); do kill -0 "$kpid" 2>/dev/null || break; sleep 1; done
  kill -0 "$kpid" 2>/dev/null && echo "  kafka still stopping" || echo "  stopped kafka"
fi

jps | grep -qw HistoryServer && SPARK_PID_DIR="$HADOOP_PID_DIR" "$SPARK_HOME/sbin/stop-history-server.sh" >/dev/null \
  && echo "  stopped spark history server"
mapred --daemon stop historyserver   2>/dev/null && echo "  stopped historyserver"
yarn   --daemon stop nodemanager     2>/dev/null && echo "  stopped nodemanager"
yarn   --daemon stop resourcemanager 2>/dev/null && echo "  stopped resourcemanager"
hdfs   --daemon stop datanode        2>/dev/null && echo "  stopped datanode"
hdfs   --daemon stop namenode        2>/dev/null && echo "  stopped namenode"

# mongod shuts down cleanly on SIGTERM (`mongod --shutdown` is Linux-only).
MONGO_PID="$HADOOP_PID_DIR/mongod.pid"
if [[ -f "$MONGO_PID" ]] && kill -0 "$(cat "$MONGO_PID")" 2>/dev/null; then
  pid="$(cat "$MONGO_PID")"; kill "$pid"
  for _ in $(seq 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  kill -0 "$pid" 2>/dev/null && echo "  mongod still stopping" || { echo "  stopped mongod"; rm -f "$MONGO_PID"; }
fi

left="$(jps | grep -E 'NameNode|DataNode|ResourceManager|NodeManager|JobHistoryServer' || true)"
[[ -n "$left" ]] && { echo "Still running:"; echo "$left"; } || echo "All Hadoop daemons stopped."
