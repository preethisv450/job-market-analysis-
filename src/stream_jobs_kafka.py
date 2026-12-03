"""
D16 (optional) — consume new postings from Kafka and refresh the analytics.

The timeline marks this optional and says to skip it if core work is
unfinished. That instruction is right: D17-D20 are graded deliverables and
this is not. Do it only if D1-D15 are genuinely done.

Producer side, to generate test traffic from the CSV:
    python3 src/stream_jobs_kafka.py produce --topic jobs-raw --rate 20

Consumer side, Structured Streaming into the same Parquet layout the batch
job writes, so the Hive table and the dashboard need no changes:
    spark-submit --master local[*] \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
        src/stream_jobs_kafka.py consume \
        --topic jobs-raw --output out/jobs_stream --checkpoint out/_ckpt

The --packages version must match your Spark and Scala build or the job fails
at startup with ClassNotFoundException. Check with: spark-submit --version

Design note for the report: this is append-only micro-batching into a separate
directory, not an update of the batch output. Mixing streaming writes into the
batch Parquet directory risks corrupting it mid-demo for no benefit, so the
dashboard reads batch results and the stream is shown as a live counter.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

def produce(args) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError:
        raise SystemExit("pip install kafka-python")

    import csv

    csv_path = Path(args.input)
    if not csv_path.exists():
        raise SystemExit(f"No CSV at {csv_path}")

    producer = KafkaProducer(
        bootstrap_servers=args.brokers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8") if k else None,
    )

    delay = 1.0 / args.rate if args.rate > 0 else 0
    sent = 0

    print(f"Producing from {csv_path} to topic '{args.topic}' at ~{args.rate}/s")
    print("Ctrl-C to stop.\n")

    try:
        with csv_path.open(encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                producer.send(args.topic, key=row.get("Uniq Id") or str(sent), value=row)
                sent += 1
                if sent % 100 == 0:
                    print(f"  sent {sent:,}")
                if delay:
                    time.sleep(delay)
                if args.limit and sent >= args.limit:
                    break
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"Sent {sent:,} messages to '{args.topic}'")


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

def consume(args) -> None:
    from pyspark.sql import SparkSession, functions as F, types as T

    sys.path.insert(0, str(REPO_ROOT / "src"))
    from parse_rules import parse_salary, parse_experience, experience_band
    from skills import extract_skills

    spark = (
        SparkSession.builder.appName("JobMarket-Stream-D16")
        .config("spark.sql.streaming.schemaInference", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    for module in ("config.py", "parse_rules.py", "skills.py"):
        path = REPO_ROOT / "src" / module
        if path.exists():
            try:
                spark.sparkContext.addPyFile(str(path))
            except Exception:
                pass

    # The incoming JSON shape. Declared rather than inferred, because a
    # streaming source cannot sample the data to infer a schema.
    posting_schema = T.StructType([
        T.StructField("Uniq Id", T.StringType()),
        T.StructField("Crawl Timestamp", T.StringType()),
        T.StructField("Job Title", T.StringType()),
        T.StructField("Job Salary", T.StringType()),
        T.StructField("Job Experience Required", T.StringType()),
        T.StructField("Key Skills", T.StringType()),
        T.StructField("Location", T.StringType()),
        T.StructField("Industry", T.StringType()),
        T.StructField("Company Name", T.StringType()),
    ])

    salary_schema = T.StructType([
        T.StructField("salary_min", T.DoubleType()),
        T.StructField("salary_max", T.DoubleType()),
        T.StructField("salary_mid", T.DoubleType()),
        T.StructField("salary_flag", T.StringType()),
    ])
    exp_schema = T.StructType([
        T.StructField("exp_min", T.DoubleType()),
        T.StructField("exp_max", T.DoubleType()),
        T.StructField("exp_mid", T.DoubleType()),
        T.StructField("exp_flag", T.StringType()),
    ])

    salary_udf = F.udf(lambda v: tuple(parse_salary(v).as_dict().values()), salary_schema)
    exp_udf = F.udf(lambda v: tuple(parse_experience(v).as_dict().values()), exp_schema)
    skills_udf = F.udf(extract_skills, T.ArrayType(T.StringType()))
    band_udf = F.udf(experience_band, T.StringType())

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.brokers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), posting_schema).alias("p"),
                   F.col("timestamp").alias("kafka_time"))
        .select("kafka_time", "p.*")
        .withColumnRenamed("Uniq Id", "job_id")
        .withColumnRenamed("Job Title", "job_title")
        .withColumnRenamed("Job Salary", "salary_raw")
        .withColumnRenamed("Job Experience Required", "experience_raw")
        .withColumnRenamed("Key Skills", "skills_raw")
        .withColumnRenamed("Location", "location")
        .withColumnRenamed("Company Name", "company")
        .withColumnRenamed("Industry", "industry")
        .filter(F.col("job_title").isNotNull())
    )

    enriched = (
        parsed.withColumn("sal", salary_udf(F.col("salary_raw")))
        .withColumn("exp", exp_udf(F.col("experience_raw")))
        .withColumn("skills", skills_udf(F.col("skills_raw")))
        .select(
            "kafka_time", "job_id", "job_title", "company", "location", "industry",
            "salary_raw", F.col("sal.salary_mid").alias("salary_mid"),
            F.col("sal.salary_flag").alias("salary_flag"),
            "experience_raw", F.col("exp.exp_mid").alias("exp_mid"),
            "skills", F.size("skills").alias("skill_count"),
        )
        .withColumn("exp_band", band_udf(F.col("exp_mid")))
    )

    Path(args.output).mkdir(parents=True, exist_ok=True)

    # Sink 1: append to Parquet, which is what a real refresh would feed on.
    parquet_query = (
        enriched.writeStream.format("parquet")
        .option("path", args.output)
        .option("checkpointLocation", f"{args.checkpoint}/parquet")
        .outputMode("append")
        .trigger(processingTime=f"{args.trigger} seconds")
        .start()
    )

    # Sink 2: a live skill count to the console, which is what you actually
    # show in the demo because it visibly moves.
    live_counts = (
        enriched.select(F.explode("skills").alias("skill"))
        .groupBy("skill").count()
        .orderBy(F.col("count").desc())
    )
    console_query = (
        live_counts.writeStream.format("console")
        .outputMode("complete")
        .option("numRows", 15)
        .option("truncate", False)
        .trigger(processingTime=f"{args.trigger} seconds")
        .start()
    )

    print(f"Streaming from '{args.topic}' into {args.output}")
    print(f"Micro-batch every {args.trigger}s. Ctrl-C to stop.\n")

    try:
        console_query.awaitTermination(args.duration if args.duration else None)
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        for q in (parquet_query, console_query):
            try:
                q.stop()
            except Exception:
                pass
        print(f"Stopped. Streamed rows are in {args.output}")
        print("To fold them into the batch results, re-run the Hive queries over "
              "both directories, or copy the files into the batch output and "
              "MSCK REPAIR the table.")
        spark.stop()


def main() -> None:
    ap = argparse.ArgumentParser(description="D16 optional Kafka streaming")
    sub = ap.add_subparsers(dest="mode", required=True)

    p = sub.add_parser("produce", help="replay the CSV into Kafka")
    p.add_argument("--brokers", default="localhost:9092")
    p.add_argument("--topic", default="jobs-raw")
    p.add_argument("--input", default=str(REPO_ROOT / "data" / "raw" / "jobs.csv"))
    p.add_argument("--rate", type=float, default=20.0, help="messages per second")
    p.add_argument("--limit", type=int, default=0, help="stop after N messages")
    p.set_defaults(func=produce)

    c = sub.add_parser("consume", help="Structured Streaming consumer")
    c.add_argument("--brokers", default="localhost:9092")
    c.add_argument("--topic", default="jobs-raw")
    c.add_argument("--output", default=str(REPO_ROOT / "out" / "jobs_stream"))
    c.add_argument("--checkpoint", default=str(REPO_ROOT / "out" / "_ckpt"))
    c.add_argument("--offsets", default="latest", choices=["latest", "earliest"])
    c.add_argument("--trigger", type=int, default=10, help="micro-batch seconds")
    c.add_argument("--duration", type=int, default=0, help="stop after N seconds")
    c.set_defaults(func=consume)

    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
