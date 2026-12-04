#!/usr/bin/env bash
# Stop every Hadoop daemon started by start_cluster.sh. HDFS data is kept.
#
#     bash cluster/stop_cluster.sh

set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/env.sh"

mapred --daemon stop historyserver   2>/dev/null && echo "  stopped historyserver"
yarn   --daemon stop nodemanager     2>/dev/null && echo "  stopped nodemanager"
yarn   --daemon stop resourcemanager 2>/dev/null && echo "  stopped resourcemanager"
hdfs   --daemon stop datanode        2>/dev/null && echo "  stopped datanode"
hdfs   --daemon stop namenode        2>/dev/null && echo "  stopped namenode"

left="$(jps | grep -E 'NameNode|DataNode|ResourceManager|NodeManager|JobHistoryServer' || true)"
[[ -n "$left" ]] && { echo "Still running:"; echo "$left"; } || echo "All Hadoop daemons stopped."
