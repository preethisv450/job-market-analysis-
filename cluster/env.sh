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

case ":$PATH:" in
  *":$HADOOP_HOME/bin:"*) ;;
  *) export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH" ;;
esac
