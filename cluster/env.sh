# Source this in every terminal that runs Hadoop or Spark:
#
#     source cluster/env.sh
#
# Everything lives under $BIGDATA_HOME (default ~/bigdata), outside the repo,
# because the binaries are ~1.5 GB and the HDFS data directories must never
# be committed. Override BIGDATA_HOME before sourcing to put it elsewhere.

export BIGDATA_HOME="${BIGDATA_HOME:-$HOME/bigdata}"

export JAVA_HOME="$BIGDATA_HOME/java"
export HADOOP_HOME="$BIGDATA_HOME/hadoop"
export HADOOP_CONF_DIR="$BIGDATA_HOME/conf/hadoop"
export HADOOP_LOG_DIR="$BIGDATA_HOME/logs/hadoop"
export HADOOP_PID_DIR="$BIGDATA_HOME/run"
export HADOOP_MAPRED_HOME="$HADOOP_HOME"
export HADOOP_COMMON_HOME="$HADOOP_HOME"
export HADOOP_HDFS_HOME="$HADOOP_HOME"
export HADOOP_YARN_HOME="$HADOOP_HOME"

export SPARK_HOME="$BIGDATA_HOME/spark"
export SPARK_CONF_DIR="$BIGDATA_HOME/conf/spark"
export SPARK_LOG_DIR="$BIGDATA_HOME/logs/spark"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PYSPARK_PYTHON}"

# Put the bundled PySpark on the path so `python3 -c "import pyspark"` works
# without a separate pip install, and matches the cluster's Spark version.
_py4j="$(ls "$SPARK_HOME"/python/lib/py4j-*-src.zip 2>/dev/null | head -1)"
export PYTHONPATH="$SPARK_HOME/python:${_py4j}${PYTHONPATH:+:$PYTHONPATH}"
unset _py4j

# MongoDB (D9): the server, and Spark's MongoDB connector with the Java driver it
# needs. Pass the jars to Spark with: spark-submit --jars "$MONGO_SPARK_JARS" ...
export MONGO_HOME="$BIGDATA_HOME/mongodb"
export MONGO_URI="${MONGO_URI:-mongodb://localhost:27017}"
_jars="$(ls "$BIGDATA_HOME"/jars/*.jar 2>/dev/null | tr '\n' ',')"
export MONGO_SPARK_JARS="${_jars%,}"
unset _jars

# Kafka (D16), and Spark's Kafka connector: spark-submit --jars "$KAFKA_SPARK_JARS" ...
export KAFKA_HOME="$BIGDATA_HOME/kafka"
export KAFKA_CONF_DIR="$BIGDATA_HOME/conf/kafka"
export KAFKA_BROKERS="${KAFKA_BROKERS:-127.0.0.1:9092}"
# (|| true: before setup_cluster.sh has fetched them, the folder does not exist yet)
_jars="$(ls "$BIGDATA_HOME"/jars-kafka/*.jar 2>/dev/null | tr '\n' ',' || true)"
export KAFKA_SPARK_JARS="${_jars%,}"
unset _jars

case ":$PATH:" in
  *":$HADOOP_HOME/bin:"*) ;;
  *) export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH" ;;
esac
case ":$PATH:" in
  *":$MONGO_HOME/bin:"*) ;;
  *) export PATH="$MONGO_HOME/bin:$PATH" ;;
esac
