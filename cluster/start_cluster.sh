#!/usr/bin/env bash
# Start HDFS (NameNode, DataNode), YARN (ResourceManager, NodeManager) and MongoDB.
#
#     bash cluster/start_cluster.sh
#
# Starts each daemon directly with `--daemon start` instead of start-dfs.sh,
# because start-dfs.sh needs passwordless SSH to localhost, which on macOS
# means turning on Remote Login (an admin setting). One machine, no SSH needed.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/env.sh"

if [[ ! -d "$BIGDATA_HOME/data/namenode/current" ]]; then
  echo "NameNode not formatted yet. Run: bash cluster/setup_cluster.sh" >&2
  exit 1
fi

start() {  # start <hdfs|yarn|mapred> <daemon> <JPS class name>
  if jps | grep -qw "$3"; then
    echo "  $2 already running"
  else
    "$1" --daemon start "$2" && echo "  started $2"
  fi
}

echo "HDFS"
start hdfs namenode NameNode
start hdfs datanode DataNode
echo "YARN"
start yarn resourcemanager ResourceManager
start yarn nodemanager NodeManager
echo "History"
start mapred historyserver JobHistoryServer
# Spark History Server: the Spark UI of finished applications, from their event logs
# (spark.eventLog.* in spark-defaults.conf). D17 compares runs with it.
if jps | grep -qw HistoryServer; then
  echo "  spark history server already running"
else
  mkdir -p "$BIGDATA_HOME/logs/spark-events"
  SPARK_DAEMON_MEMORY=512m SPARK_PID_DIR="$HADOOP_PID_DIR" \
    "$SPARK_HOME/sbin/start-history-server.sh" >/dev/null && echo "  started spark history server"
fi

echo "MongoDB"
MONGO_PID="$HADOOP_PID_DIR/mongod.pid"
if [[ ! -x "$MONGO_HOME/bin/mongod" ]]; then
  echo "  not installed (needed from D9): bash cluster/setup_cluster.sh"
elif [[ -f "$MONGO_PID" ]] && kill -0 "$(cat "$MONGO_PID")" 2>/dev/null; then
  echo "  mongod already running"
else
  mkdir -p "$BIGDATA_HOME/data/mongodb" "$BIGDATA_HOME/logs/mongodb"
  # Listens on this machine only. The cache is capped at 1 GB: by default
  # WiredTiger takes half the RAM, which YARN's containers need.
  "$MONGO_HOME/bin/mongod" --dbpath "$BIGDATA_HOME/data/mongodb" \
      --bind_ip 127.0.0.1 --port 27017 --wiredTigerCacheSizeGB 1 \
      --logpath "$BIGDATA_HOME/logs/mongodb/mongod.log" --logappend \
      --pidfilepath "$MONGO_PID" --fork >/dev/null && echo "  started mongod"
fi

echo "Kafka"
if [[ ! -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]]; then
  echo "  not installed (optional, D16): bash cluster/setup_cluster.sh"
elif jps | grep -qw Kafka; then
  echo "  kafka already running"
else
  # 512 MB is plenty for one broker and leaves the memory to YARN.
  KAFKA_HEAP_OPTS="-Xms512m -Xmx512m" LOG_DIR="$BIGDATA_HOME/logs/kafka" \
    "$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_CONF_DIR/server.properties"
  for _ in $(seq 30); do
    "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server "$KAFKA_BROKERS" >/dev/null 2>&1 && break
    sleep 1
  done
  jps | grep -qw Kafka && echo "  started kafka ($KAFKA_BROKERS)" || echo "  kafka did not start: see $BIGDATA_HOME/logs/kafka/server.log"
fi

echo
echo "Waiting for HDFS to leave safe mode..."
hdfs dfsadmin -safemode wait >/dev/null
# Home and shared folders the project expects (see src/config.py).
hdfs dfs -mkdir -p "/user/$USER" /user/hive/warehouse /tmp
hdfs dfs -chmod 1777 /tmp

echo
jps | grep -vE 'Jps|^$' | sort -k2
[[ -f "$MONGO_PID" ]] && kill -0 "$(cat "$MONGO_PID")" 2>/dev/null && echo "$(cat "$MONGO_PID") mongod"
echo
echo "Web UIs:"
echo "  HDFS NameNode      http://localhost:9870"
echo "  YARN ResourceMgr   http://localhost:8088"
echo "  MR Job History     http://localhost:19888"
echo "  Spark History      http://localhost:18080  (Spark UI of finished jobs)"
echo "  MongoDB            $MONGO_URI  (database jobmarket)"
jps | grep -qw Kafka && echo "  Kafka broker       $KAFKA_BROKERS" || true
