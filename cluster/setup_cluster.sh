#!/usr/bin/env bash
# D1 — Install and configure a single-node Hadoop + Spark cluster. No admin rights, no Docker.
#
#     bash cluster/setup_cluster.sh            # install (if needed) and configure
#     bash cluster/setup_cluster.sh --reformat # also wipe HDFS and re-format the NameNode
#
# Installs into $BIGDATA_HOME (default ~/bigdata):
#   Java 11 (Eclipse Temurin)   Hadoop 3.4.3   Spark 3.5.10 (built for Hadoop 3)
# Every download is checked against its official checksum before it is unpacked.
# Safe to re-run: finished steps are skipped. Works on macOS (Apple Silicon or Intel),
# Linux and WSL.

set -euo pipefail

HADOOP_VERSION=3.4.3
SPARK_VERSION=3.5.10
JAVA_MAJOR=11

REPO_CLUSTER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "$REPO_CLUSTER_DIR/env.sh"

REFORMAT=0
[[ "${1:-}" == "--reformat" ]] && REFORMAT=1

DL="$BIGDATA_HOME/downloads"
mkdir -p "$DL"

log() { printf '\n==> %s\n' "$*"; }

verify() {  # verify <file> <algo 256|512> <expected-hex>
  local actual
  actual="$(shasum -a "$2" "$1" | cut -d' ' -f1)"
  if [[ "$actual" != "$3" ]]; then
    echo "CHECKSUM MISMATCH for $1 — deleting it. Re-run to download again." >&2
    rm -f "$1"
    exit 1
  fi
  echo "    checksum OK: $(basename "$1")"
}

# ---------------------------------------------------------------- Java ----
if [[ ! -x "$JAVA_HOME/bin/java" ]]; then
  log "Installing Java $JAVA_MAJOR"
  case "$(uname -s)" in Darwin) os=mac ;; Linux) os=linux ;; *) echo "Unsupported OS"; exit 1 ;; esac
  case "$(uname -m)" in arm64|aarch64) arch=aarch64 ;; x86_64|amd64) arch=x64 ;; *) echo "Unsupported CPU"; exit 1 ;; esac
  meta="$(curl -fsS "https://api.adoptium.net/v3/assets/latest/$JAVA_MAJOR/hotspot?architecture=$arch&image_type=jdk&os=$os&vendor=eclipse")"
  url="$(python3 -c 'import sys,json; print(json.load(sys.stdin)[0]["binary"]["package"]["link"])' <<<"$meta")"
  sum="$(python3 -c 'import sys,json; print(json.load(sys.stdin)[0]["binary"]["package"]["checksum"])' <<<"$meta")"
  curl -fL# -o "$DL/jdk.tar.gz" "$url"
  verify "$DL/jdk.tar.gz" 256 "$sum"
  dir="$(tar -tzf "$DL/jdk.tar.gz" | head -1 | cut -d/ -f1)"
  tar -xzf "$DL/jdk.tar.gz" -C "$BIGDATA_HOME"
  if [[ -d "$BIGDATA_HOME/$dir/Contents/Home" ]]; then
    ln -sfn "$BIGDATA_HOME/$dir/Contents/Home" "$BIGDATA_HOME/java"   # macOS bundle layout
  else
    ln -sfn "$BIGDATA_HOME/$dir" "$BIGDATA_HOME/java"
  fi
else
  log "Java already installed"
fi
"$JAVA_HOME/bin/java" -version 2>&1 | head -1

# -------------------------------------------------------------- Hadoop ----
apache_get() {  # apache_get <path under /dist> <file>
  [[ -f "$DL/$2" ]] || curl -fL# -o "$DL/$2" "https://dlcdn.apache.org/$1/$2"
  local sum
  sum="$(curl -fsS "https://downloads.apache.org/$1/$2.sha512" | tr -d ' \n' | grep -oiE '[0-9a-f]{128}' | tr 'A-F' 'a-f')"
  verify "$DL/$2" 512 "$sum"
}

if [[ ! -x "$BIGDATA_HOME/hadoop-$HADOOP_VERSION/bin/hadoop" ]]; then
  log "Installing Hadoop $HADOOP_VERSION"
  apache_get "hadoop/common/hadoop-$HADOOP_VERSION" "hadoop-$HADOOP_VERSION.tar.gz"
  tar -xzf "$DL/hadoop-$HADOOP_VERSION.tar.gz" -C "$BIGDATA_HOME"
else
  log "Hadoop $HADOOP_VERSION already installed"
fi
ln -sfn "hadoop-$HADOOP_VERSION" "$BIGDATA_HOME/hadoop"

# --------------------------------------------------------------- Spark ----
SPARK_DIR="spark-$SPARK_VERSION-bin-hadoop3"
if [[ ! -x "$BIGDATA_HOME/$SPARK_DIR/bin/spark-submit" ]]; then
  log "Installing Spark $SPARK_VERSION"
  apache_get "spark/spark-$SPARK_VERSION" "$SPARK_DIR.tgz"
  tar -xzf "$DL/$SPARK_DIR.tgz" -C "$BIGDATA_HOME"
else
  log "Spark $SPARK_VERSION already installed"
fi
ln -sfn "$SPARK_DIR" "$BIGDATA_HOME/spark"

# ----------------------------------------------------------- Configure ----
log "Writing configuration to $BIGDATA_HOME/conf"
mkdir -p "$HADOOP_CONF_DIR" "$SPARK_CONF_DIR" \
         "$BIGDATA_HOME"/data/{namenode,datanode,tmp} \
         "$HADOOP_LOG_DIR" "$SPARK_LOG_DIR" "$BIGDATA_HOME/logs/spark-events" "$HADOOP_PID_DIR"

# Start from Hadoop's stock config (log4j, env scripts, etc.), then overlay ours.
cp -n "$HADOOP_HOME"/etc/hadoop/* "$HADOOP_CONF_DIR"/ 2>/dev/null || true

render() {  # render <template> <dest>: fill in machine-specific paths
  sed -e "s|@BIGDATA_HOME@|$BIGDATA_HOME|g" -e "s|@USER@|$USER|g" "$1" > "$2"
}
for f in core-site.xml hdfs-site.xml mapred-site.xml yarn-site.xml; do
  render "$REPO_CLUSTER_DIR/conf/hadoop/$f" "$HADOOP_CONF_DIR/$f"
done
render "$REPO_CLUSTER_DIR/conf/spark/spark-defaults.conf" "$SPARK_CONF_DIR/spark-defaults.conf"
cp "$SPARK_HOME/conf/log4j2.properties.template" "$SPARK_CONF_DIR/log4j2.properties"
# Quieter Spark console: warnings and errors only.
sed -i.bak 's/^rootLogger.level = info/rootLogger.level = warn/' "$SPARK_CONF_DIR/log4j2.properties" && rm -f "$SPARK_CONF_DIR/log4j2.properties.bak"

# Hadoop ships no native libraries for macOS and falls back to Java on its own;
# the warning it prints on every command is noise.
grep -q 'NativeCodeLoader' "$HADOOP_CONF_DIR/log4j.properties" || \
  echo 'log4j.logger.org.apache.hadoop.util.NativeCodeLoader=ERROR' >> "$HADOOP_CONF_DIR/log4j.properties"

# Daemons started by hdfs/yarn --daemon read JAVA_HOME from hadoop-env.sh, not the shell.
grep -q '# job-market-analysis' "$HADOOP_CONF_DIR/hadoop-env.sh" || cat >> "$HADOOP_CONF_DIR/hadoop-env.sh" <<EOF

# job-market-analysis
export JAVA_HOME="$JAVA_HOME"
export HADOOP_LOG_DIR="$HADOOP_LOG_DIR"
export HADOOP_PID_DIR="$HADOOP_PID_DIR"
EOF

cat > "$SPARK_CONF_DIR/spark-env.sh" <<EOF
export JAVA_HOME="$JAVA_HOME"
export HADOOP_CONF_DIR="$HADOOP_CONF_DIR"
export SPARK_LOG_DIR="$SPARK_LOG_DIR"
export PYSPARK_PYTHON="$PYSPARK_PYTHON"
EOF

# ------------------------------------------------------ Format NameNode ----
if [[ $REFORMAT -eq 1 ]]; then
  log "Wiping HDFS (--reformat)"
  bash "$REPO_CLUSTER_DIR/stop_cluster.sh" >/dev/null 2>&1 || true
  rm -rf "$BIGDATA_HOME"/data/{namenode,datanode,tmp}/*
fi
if [[ ! -d "$BIGDATA_HOME/data/namenode/current" ]]; then
  log "Formatting the NameNode (first run only)"
  hdfs namenode -format -nonInteractive -clusterId jobmarket 2>&1 | grep -E "successfully formatted|ERROR" || true
fi

log "Setup complete. Next:"
echo "    source cluster/env.sh"
echo "    bash cluster/start_cluster.sh"
echo "    bash cluster/smoke_test.sh"
