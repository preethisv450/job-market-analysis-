"""
D1 sample Spark job: prove PySpark runs on YARN and can read and write HDFS.

    spark-submit cluster/spark_smoke_test.py

Writes a small DataFrame of fake postings to HDFS as Parquet, reads it back,
runs the same kind of aggregation the real pipeline does (skill counts via
explode + groupBy), and checks the answer. Exits non-zero on any mismatch.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession, functions as F

OUT = "hdfs:///tmp/d1_smoke_test/postings.parquet"

ROWS = [
    ("Data Engineer", "Bengaluru", ["Python", "Spark", "SQL"]),
    ("Data Analyst", "Pune", ["SQL", "Excel", "Python"]),
    ("Backend Developer", "Hyderabad", ["Java", "SQL"]),
    ("ML Engineer", "Bengaluru", ["Python", "Spark"]),
]
EXPECTED = {"Python": 3, "SQL": 3, "Spark": 2, "Java": 1, "Excel": 1}


def main() -> int:
    spark = SparkSession.builder.appName("d1-smoke-test").getOrCreate()
    sc = spark.sparkContext
    print(f"Spark {spark.version} | master={sc.master} | app id={sc.applicationId}")

    df = spark.createDataFrame(ROWS, ["title", "city", "skills"])
    df.write.mode("overwrite").parquet(OUT)
    back = spark.read.parquet(OUT)
    print(f"Wrote and re-read {back.count()} rows at {OUT}")

    counts = (
        back.select(F.explode("skills").alias("skill"))
        .groupBy("skill").count()
        .orderBy(F.desc("count"), "skill")
    )
    counts.show()
    got = {r["skill"]: r["count"] for r in counts.collect()}

    # A distributed computation large enough to use both executors.
    total = sc.parallelize(range(1, 1_000_001), 8).map(lambda x: x * 2).sum()

    spark.stop()

    ok = got == EXPECTED and total == 1_000_001_000_000
    print("SPARK SMOKE TEST:", "PASS" if ok else f"FAIL got={got} total={total}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
