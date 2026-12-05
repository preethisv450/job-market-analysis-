#!/usr/bin/env bash
# D1 — Install and configure a single-node Hadoop + Spark cluster. No admin rights, no Docker.
#
#     bash cluster/setup_cluster.sh            # install (if needed) and configure
#     bash cluster/setup_cluster.sh --reformat # also wipe HDFS and re-format the NameNode
#
# Installs into $BIGDATA_HOME (default ~/bigdata):
#   Java 11 (Eclipse Temurin)   Hadoop 3.4.3   Spark 3.5.10 (built for Hadoop 3)
#   MongoDB 8.0.38 and the MongoDB Spark connector 10.7.0 (D9)
#   Kafka 3.9.1 in KRaft mode (no ZooKeeper) and Spark's Kafka connector (D16)
# Every download is checked against its official checksum before it is unpacked.
# Safe to re-run: finished steps are skipped. Works on macOS (Apple Silicon or Intel),
# Linux and WSL.

set -euo pipefail

HADOOP_VERSION=3.4.3
SPARK_VERSION=3.5.10
JAVA_MAJOR=11
MONGO_VERSION=8.0.38
MONGO_SPARK_VERSION=10.7.0     # Scala 2.12 build, for Spark 3.5
MONGO_DRIVER_VERSION=5.1.4     # the Java driver the connector is built against
KAFKA_VERSION=3.9.1            # D16; the last line whose broker runs on Java 11 (4.x needs 17)
KAFKA_CLIENTS_VERSION=3.4.1    # what Spark 3.5's Kafka connector is built against
COMMONS_POOL2_VERSION=2.11.1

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

# ------------------------------------------------------------- MongoDB ----
# The server runs from the tarball as the current user: no Homebrew, no admin.
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64)   mongo_pkg="osx/mongodb-macos-arm64-$MONGO_VERSION" ;;
  Darwin-x86_64)  mongo_pkg="osx/mongodb-macos-x86_64-$MONGO_VERSION" ;;
  Linux-x86_64)   mongo_pkg="linux/mongodb-linux-x86_64-ubuntu2204-$MONGO_VERSION" ;;   # also WSL
  Linux-aarch64)  mongo_pkg="linux/mongodb-linux-aarch64-ubuntu2204-$MONGO_VERSION" ;;
  *) echo "No MongoDB build for $(uname -s)-$(uname -m)"; exit 1 ;;
esac
mongo_tgz="$(basename "$mongo_pkg").tgz"
if [[ ! -x "$BIGDATA_HOME/mongodb/bin/mongod" ]] || \
   ! "$BIGDATA_HOME/mongodb/bin/mongod" --version | grep -q "v$MONGO_VERSION"; then
  log "Installing MongoDB $MONGO_VERSION"
  [[ -f "$DL/$mongo_tgz" ]] || curl -fL# -o "$DL/$mongo_tgz" "https://fastdl.mongodb.org/$mongo_pkg.tgz"
  verify "$DL/$mongo_tgz" 256 "$(curl -fsS "https://fastdl.mongodb.org/$mongo_pkg.tgz.sha256" | cut -d' ' -f1)"
  dir="$(tar -tzf "$DL/$mongo_tgz" | head -1 | cut -d/ -f1)"
  tar -xzf "$DL/$mongo_tgz" -C "$BIGDATA_HOME"
  ln -sfn "$dir" "$BIGDATA_HOME/mongodb"
else
  log "MongoDB $MONGO_VERSION already installed"
fi

# Spark's MongoDB connector and the Java driver it needs, from Maven Central.
# Plain jars passed with --jars, so Spark needs no internet at run time.
mkdir -p "$BIGDATA_HOME/jars" "$BIGDATA_HOME/jars-kafka"
maven_get() {  # maven_get <group path> <artifact> <version> [jar folder, default jars]
  local dir="$BIGDATA_HOME/${4:-jars}"
  local f="$2-$3.jar" url="https://repo1.maven.org/maven2/$1/$2/$3/$2-$3.jar"
  [[ -f "$dir/$f" ]] && return
  curl -fsSL -o "$dir/$f" "$url"
  verify "$dir/$f" 1 "$(curl -fsS "$url.sha1" | cut -c1-40)"
}
maven_get org/mongodb/spark mongo-spark-connector_2.12 "$MONGO_SPARK_VERSION"
for a in mongodb-driver-sync mongodb-driver-core bson bson-record-codec; do
  maven_get org/mongodb "$a" "$MONGO_DRIVER_VERSION"
done

# --------------------------------------------------------------- Kafka ----
# D16. Older releases leave the mirror for the Apache archive, same checksums.
if [[ ! -x "$BIGDATA_HOME/kafka_2.12-$KAFKA_VERSION/bin/kafka-server-start.sh" ]]; then
  log "Installing Kafka $KAFKA_VERSION"
  k="kafka_2.12-$KAFKA_VERSION.tgz"
  [[ -f "$DL/$k" ]] || curl -fL# -o "$DL/$k" "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$k"
  verify "$DL/$k" 512 "$(curl -fsS "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$k.sha512" \
                        | tr -d ' \n' | grep -oiE '[0-9a-f]{128}' | tr 'A-F' 'a-f')"
  tar -xzf "$DL/$k" -C "$BIGDATA_HOME"
else
  log "Kafka $KAFKA_VERSION already installed"
fi
ln -sfn "kafka_2.12-$KAFKA_VERSION" "$BIGDATA_HOME/kafka"
# Spark's Kafka source and the client it needs, kept apart from the MongoDB jars.
maven_get org/apache/spark spark-sql-kafka-0-10_2.12 "$SPARK_VERSION" jars-kafka
maven_get org/apache/spark spark-token-provider-kafka-0-10_2.12 "$SPARK_VERSION" jars-kafka
maven_get org/apache/kafka kafka-clients "$KAFKA_CLIENTS_VERSION" jars-kafka
maven_get org/apache/commons commons-pool2 "$COMMONS_POOL2_VERSION" jars-kafka

# ----------------------------------------------------------- Configure ----
log "Writing configuration to $BIGDATA_HOME/conf"
mkdir -p "$HADOOP_CONF_DIR" "$SPARK_CONF_DIR" \
         "$BIGDATA_HOME"/data/{namenode,datanode,tmp,mongodb} \
         "$HADOOP_LOG_DIR" "$SPARK_LOG_DIR" "$BIGDATA_HOME/logs/spark-events" "$HADOOP_PID_DIR" \
         "$BIGDATA_HOME/logs/mongodb"

# Start from Hadoop's stock config (log4j, env scripts, etc.), then overlay ours.
cp -n "$HADOOP_HOME"/etc/hadoop/* "$HADOOP_CONF_DIR"/ 2>/dev/null || true

render() {  # render <template> <dest>: fill in machine-specific paths
  sed -e "s|@BIGDATA_HOME@|$BIGDATA_HOME|g" -e "s|@USER@|$USER|g" "$1" > "$2"
}
for f in core-site.xml hdfs-site.xml mapred-site.xml yarn-site.xml; do
  render "$REPO_CLUSTER_DIR/conf/hadoop/$f" "$HADOOP_CONF_DIR/$f"
done
render "$REPO_CLUSTER_DIR/conf/spark/spark-defaults.conf" "$SPARK_CONF_DIR/spark-defaults.conf"
mkdir -p "$KAFKA_CONF_DIR" "$BIGDATA_HOME/data/kafka" "$BIGDATA_HOME/logs/kafka"
render "$REPO_CLUSTER_DIR/conf/kafka/server.properties" "$KAFKA_CONF_DIR/server.properties"
# KRaft: the broker is its own controller; its log directory is formatted once.
if [[ ! -f "$BIGDATA_HOME/data/kafka/meta.properties" ]]; then
  log "Formatting Kafka storage (first run only)"
  "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" \
      -c "$KAFKA_CONF_DIR/server.properties" | tail -1
fi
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
