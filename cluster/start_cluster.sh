#!/usr/bin/env bash
# Start HDFS (NameNode, DataNode) and YARN (ResourceManager, NodeManager).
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

echo
echo "Waiting for HDFS to leave safe mode..."
hdfs dfsadmin -safemode wait >/dev/null
# Home and shared folders the project expects (see src/config.py).
hdfs dfs -mkdir -p "/user/$USER" /user/hive/warehouse /tmp
hdfs dfs -chmod 1777 /tmp

echo
jps | grep -vE 'Jps|^$' | sort -k2
echo
echo "Web UIs:"
echo "  HDFS NameNode      http://localhost:9870"
echo "  YARN ResourceMgr   http://localhost:8088"
echo "  MR Job History     http://localhost:19888"
