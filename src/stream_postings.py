"""
D16 (optional) — Kafka producer that simulates new postings, and a Spark Structured
Streaming consumer that cleans, prices and stores them as they arrive.

    source cluster/env.sh && bash cluster/start_cluster.sh       # starts Kafka too
    python3 src/stream_postings.py run                            # the whole D16 run, checked

or by hand, in two terminals (the demo):

    spark-submit --jars "$KAFKA_SPARK_JARS,$MONGO_SPARK_JARS" src/stream_postings.py consume
    python3 src/stream_postings.py produce --rate 20

Producer: replays rows of the raw CSV into the Kafka topic `jobs-new` (3 partitions,
key = jobId, value = the raw row as JSON plus the time it was sent). The dataset has no
live feed, so "new postings" are real postings replayed: by default the last rows of
the file. Because the batch pipeline has them too, every streamed posting can be
checked against what the batch made of it.

Consumer: reads the topic with Spark Structured Streaming and, for each micro-batch
(foreachBatch, so the batch code runs unchanged):
  1. cleans it with clean() from src/clean_jobs_spark.py, the D4-D5 rules;
  2. drops postings it has already stored (a re-sent message, or a re-post of a
     vacancy it has seen: same title, company, location, experience and pay);
  3. prices each posting with the saved D13 salary model;
  4. writes them to HDFS (/data/jobmarket/stream/postings/batch_id=N) and MongoDB
     (`stream_postings`, upserted by job_id), and updates `stream_batches` and
     the live summary `stream_live`.
The checkpoint in HDFS records which Kafka offsets each micro-batch covered, so a
restarted consumer carries on where it stopped. Both sinks are idempotent (a batch is
written to its own partition with overwrite; MongoDB documents are replaced by job_id),
so replaying a batch after a crash cannot duplicate anything.

`run` does a fresh, checked run: consumer live while 1,500 postings arrive, then
stopped; 500 more postings and 200 re-sent messages arrive while it is down; a
restarted consumer catches up from its checkpoint; `verify` checks the result.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import signal
import statistics
import subprocess
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

SRC = Path(__file__).resolve().parent
sys.path.insert(0, str(SRC))
from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, RAW_DIR, REPO_ROOT  # noqa: E402

TOPIC = "jobs-new"
PARTITIONS = 3
HDFS_STREAM = "/data/jobmarket/stream"
HDFS_POSTINGS = f"{HDFS_STREAM}/postings"
HDFS_CHECKPOINT = f"{HDFS_STREAM}/_checkpoint"
SALARY_MODEL = "/data/jobmarket/models/salary_model"           # D13
DB = "jobmarket"
COLLECTIONS = ["stream_postings", "stream_batches", "stream_live"]
RAW_COLUMNS = ["title", "jobId", "currency", "jobUploaded", "companyName", "tagsAndSkills",
               "experience", "salary", "location", "companyId", "ReviewsCount", "AggregateRating",
               "jobDescription", "minimumSalary", "maximumSalary", "minimumExperience",
               "maximumExperience"]
# The D16 run: how many postings arrive while the consumer is up, then while it is down.
LIVE, LATER, RESEND = 1500, 500, 200
STATE_FILE = OUT_DIR / "stream" / "run_state.json"


def brokers() -> str:
    return os.environ.get("KAFKA_BROKERS", "127.0.0.1:9092")


def mongo_uri() -> str:
    return os.environ.get("MONGO_URI", "mongodb://localhost:27017")


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

def load_slice(path: Path, count: int) -> tuple[list[dict], int]:
    """The last `count` rows of the raw CSV, as the D3 reader sees them (empty -> null)."""
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames != RAW_COLUMNS:
            raise SystemExit(f"Unexpected header in {path}: {reader.fieldnames}")
        tail: deque = deque(maxlen=count)
        total = 0
        for row in reader:
            tail.append({k: (v if v != "" else None) for k, v in row.items()})
            total += 1
    return list(tail), total - len(tail)


def send(rows: list[dict], rate: float, label: str = "") -> dict:
    """Send rows to the topic, keyed by jobId; returns counts and timing."""
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=brokers().split(","), acks="all", linger_ms=5,
                             key_serializer=lambda k: (k or "").encode("utf-8"),
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    acked, failed = [0], [0]
    delay = 1.0 / rate if rate > 0 else 0.0
    t0 = time.time()
    for i, row in enumerate(rows, 1):
        msg = {**row, "_produced_ms": int(time.time() * 1000)}
        fut = producer.send(TOPIC, key=row.get("jobId"), value=msg)
        fut.add_callback(lambda _md: acked.__setitem__(0, acked[0] + 1))
        fut.add_errback(lambda _e: failed.__setitem__(0, failed[0] + 1))
        if delay:
            time.sleep(max(0.0, t0 + i * delay - time.time()))
        if label and i % 250 == 0:
            print(f"  {label}: sent {i:,}", flush=True)
    producer.flush()
    producer.close()
    return {"sent": len(rows), "acked": acked[0], "failed": failed[0], "seconds": round(time.time() - t0, 1)}


def ensure_topic(fresh: bool) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic

    admin = KafkaAdminClient(bootstrap_servers=brokers().split(","))
    try:
        if fresh and TOPIC in admin.list_topics():
            admin.delete_topics([TOPIC])
            for _ in range(30):
                if TOPIC not in admin.list_topics():
                    break
                time.sleep(1)
        if TOPIC not in admin.list_topics():
            admin.create_topics([NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=1)])
            for _ in range(30):
                if TOPIC in admin.list_topics():
                    break
                time.sleep(1)
    finally:
        admin.close()


def end_offsets() -> dict[int, int]:
    from kafka import KafkaConsumer, TopicPartition

    c = KafkaConsumer(bootstrap_servers=brokers().split(","))
    try:
        tps = [TopicPartition(TOPIC, p) for p in sorted(c.partitions_for_topic(TOPIC) or [])]
        return {tp.partition: off for tp, off in c.end_offsets(tps).items()}
    finally:
        c.close()


def produce(args) -> int:
    ensure_topic(fresh=False)
    rows, start = load_slice(Path(args.input), args.limit)
    print(f"Producing {len(rows):,} postings (rows {start + 1:,}–{start + len(rows):,} of {args.input}) "
          f"to '{TOPIC}' at {args.rate or 'full'} /s")
    print(send(rows, args.rate, "producer"))
    return 0


# ---------------------------------------------------------------------------
# Consumer (spark-submit)
# ---------------------------------------------------------------------------

def consume(args) -> int:
    import pymongo
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession, functions as F, types as T

    from clean_jobs_spark import REPOST_KEY, clean, match_key, ship_helpers
    from ml_features import PIPELINE_INPUTS

    spark = (SparkSession.builder.appName(f"d16-stream-consumer-{args.run_label}")
             .config("spark.mongodb.write.connection.uri", mongo_uri())
             .config("spark.sql.shuffle.partitions", "4")     # micro-batches are small
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_helpers(spark)
    model = PipelineModel.load(f"hdfs://{SALARY_MODEL}")
    batch_ids = (spark.read.parquet(f"hdfs://{HDFS_CLEAN_DIR}").select("job_id")
                 .withColumn("in_batch", F.lit(True)).cache())
    batch_ids.count()
    # Warm-up: run the cleaning and the model once on a few raw rows before the stream starts,
    # so the executors' Python workers, the UDFs and the trees are loaded before the first
    # posting arrives (the first micro-batch otherwise takes ~30 s instead of ~4).
    from clean_jobs_spark import read_raw
    from ml_features import LANDING
    t_warm = time.time()
    # Aggregate the UDF and model outputs: a bare count() lets Spark skip computing them.
    sample, _ = clean(read_raw(spark, f"hdfs://{LANDING}").limit(400).repartition(4).cache())
    warm = sample.select("job_id", "job_title_norm", "company", "city", "exp_band",
                         F.col("exp_mid").alias("exp_mid_raw"), "skill_count", "skills", "salary_mid",
                         F.lit(None).cast("double").alias("reviews"), F.lit(None).cast("double").alias("rating"))
    (model.transform(warm.select(*PIPELINE_INPUTS).repartition(4))
          .agg(F.sum("prediction"), F.sum("skill_count"), F.count("salary_mid")).collect())
    print(f"warm-up {time.time() - t_warm:.1f} s", flush=True)

    mdb = pymongo.MongoClient(mongo_uri())[DB]
    mdb.stream_postings.create_index("job_id", unique=True)
    mdb.stream_postings.create_index("repost_key")
    mdb.stream_postings.create_index([("stored_at", -1)])

    schema = T.StructType([T.StructField(c, T.StringType()) for c in RAW_COLUMNS]
                          + [T.StructField("_produced_ms", T.LongType())])
    msgs = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", brokers())
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", args.max_per_batch)
            .option("failOnDataLoss", "false")
            .load()
            .select("partition", "offset", F.from_json(F.col("value").cast("string"), schema).alias("v"))
            .select("partition", "offset", "v.*"))
    repost_key = F.sha2(F.concat_ws("|", *[match_key(F.col(c)) for c in REPOST_KEY]), 256)
    state = {"last_data": None, "busy": False}

    def handle(df, batch_id: int) -> None:
        state["busy"] = True
        t0 = time.time()
        df = df.persist()
        received = df.count()
        if received == 0:  # recorded too, so every batch id the checkpoint used has a document
            mdb.stream_batches.replace_one({"_id": batch_id}, {
                "_id": batch_id, "run": args.run_label, "received": 0, "dropped_no_title": 0,
                "dropped_duplicate_in_batch": 0, "kept_after_cleaning": 0, "already_streamed": 0,
                "new_postings": 0, "in_batch_pipeline": 0, "offsets": {}, "latency_ms_median": None,
                "latency_ms_max": None, "seconds": round(time.time() - t0, 2),
                "processed_at": datetime.now(timezone.utc)}, upsert=True)
            df.unpersist()
            state["busy"] = False
            return
        offs = {str(r["partition"]): [r["lo"], r["hi"]] for r in
                df.groupBy("partition").agg(F.min("offset").alias("lo"), F.max("offset").alias("hi")).collect()}
        produced = [r[0] for r in df.select("_produced_ms").collect()]

        raw = df.select(*RAW_COLUMNS).persist()
        cleaned, stats = clean(raw)
        cleaned = cleaned.withColumn("repost_key", repost_key).persist()
        kept = cleaned.count()
        stage = {"read_and_clean": time.time() - t0}

        # Postings stored by an earlier micro-batch (a replay of this one is not "earlier").
        prior = list(mdb.stream_postings.find({"batch_id": {"$lt": batch_id}}, {"_id": 0, "job_id": 1, "repost_key": 1}))
        new = cleaned
        if prior:
            seen = spark.createDataFrame(prior, "job_id STRING, repost_key STRING")
            new = (new.join(F.broadcast(seen.select("job_id")), "job_id", "left_anti")
                      .join(F.broadcast(seen.select("repost_key")), "repost_key", "left_anti"))
        new = new.persist()
        n_new = new.count()
        stage["dedupe"] = time.time() - t0 - sum(stage.values())

        if n_new:
            extra = (df.select(F.trim("jobId").alias("job_id"), "partition", "offset", "_produced_ms",
                               F.col("ReviewsCount").cast("double").alias("reviews"),
                               F.col("AggregateRating").cast("double").alias("rating"))
                       .groupBy("job_id").agg(F.min(F.struct("offset", "partition", "_produced_ms",
                                                             "reviews", "rating")).alias("m"))
                       .select("job_id", "m.*"))
            inputs = (new.join(extra, "job_id", "left")
                         .select("job_id", "job_title_norm", "company", "city", "exp_band",
                                 F.col("exp_mid").alias("exp_mid_raw"), "skill_count", "skills",
                                 "salary_mid", "reviews", "rating").select(*PIPELINE_INPUTS))
            priced = model.transform(inputs).select(
                "job_id", F.round(F.exp("prediction"), -3).alias("predicted_salary"))
            out = (new.join(priced, "job_id", "left")
                      .join(extra.select("job_id", F.col("partition").alias("kafka_partition"),
                                         F.col("offset").alias("kafka_offset"),
                                         (F.col("_produced_ms") / 1000).cast("timestamp").alias("produced_at")),
                            "job_id", "left")
                      .join(F.broadcast(batch_ids), "job_id", "left")
                      .withColumn("in_batch", F.coalesce("in_batch", F.lit(False)))
                      .withColumn("batch_id", F.lit(batch_id).cast("long"))
                      .withColumn("run", F.lit(args.run_label))
                      .withColumn("stored_at", F.current_timestamp())).persist()
            (out.drop("batch_id").coalesce(1).write.mode("overwrite")
                .parquet(f"hdfs://{HDFS_POSTINGS}/batch_id={batch_id}"))
            stage["price_and_hdfs"] = time.time() - t0 - sum(stage.values())
            (out.coalesce(1).write.format("mongodb").mode("append")
                .option("database", DB).option("collection", "stream_postings")
                .option("operationType", "replace").option("idFieldList", "job_id")
                .option("upsertDocument", "true").save())
            in_batch = out.filter("in_batch").count()
            stage["mongodb"] = time.time() - t0 - sum(stage.values())
            out.unpersist()
        else:
            in_batch = 0

        now_ms = time.time() * 1000
        lat = [now_ms - p for p in produced if p]
        doc = {"_id": batch_id, "run": args.run_label, "received": received,
               "dropped_no_title": stats["rows_in"] - stats["after_title"],
               "dropped_duplicate_in_batch": stats["after_title"] - stats["after_id"],
               "kept_after_cleaning": kept, "already_streamed": kept - n_new, "new_postings": n_new,
               "in_batch_pipeline": in_batch, "offsets": offs,
               "latency_ms_median": round(statistics.median(lat)) if lat else None,
               "latency_ms_max": round(max(lat)) if lat else None,
               "seconds": round(time.time() - t0, 2),
               "stage_seconds": {k: round(v, 2) for k, v in stage.items()},
               "processed_at": datetime.now(timezone.utc)}
        mdb.stream_batches.replace_one({"_id": batch_id}, doc, upsert=True)
        refresh_live(mdb, batch_id)
        for d in (new, cleaned, raw, df):
            d.unpersist()
        state["last_data"] = time.time()
        state["busy"] = False
        print(f"  batch {batch_id}: {received} received, {n_new} new, stages {doc['stage_seconds']}, latency "
              f"{doc['latency_ms_median']} ms, {doc['seconds']} s", flush=True)

    writer = (msgs.writeStream.foreachBatch(handle)
              # A plain path (HDFS is the default file system): the streaming checkpoint
              # rejects hdfs:///... because the URI has no host part.
              .option("checkpointLocation", HDFS_CHECKPOINT))
    writer = (writer.trigger(availableNow=True) if args.available_now
              else writer.trigger(processingTime=f"{args.trigger} seconds"))
    query = writer.start()
    print(f"STREAM READY: {TOPIC} -> {HDFS_POSTINGS} + MongoDB, run {args.run_label}", flush=True)

    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.__setitem__("now", True))
    started = time.time()
    while query.isActive:
        time.sleep(1)
        idle = state["last_data"] is not None and time.time() - state["last_data"] > args.idle_stop
        if (stop["now"] or (args.idle_stop and idle) or time.time() - started > args.max_seconds) \
                and not state["busy"]:
            query.stop()
    query.awaitTermination()
    exc = query.exception()
    spark.stop()
    if exc:
        print(f"STREAM FAILED: {exc}", flush=True)
        return 1
    print("STREAM STOPPED", flush=True)
    return 0


def refresh_live(mdb, batch_id: int) -> None:
    """One small document the dashboard can poll: totals and top skills so far."""
    total = mdb.stream_postings.count_documents({})
    new = mdb.stream_postings.count_documents({"in_batch": False})
    preds = [d["predicted_salary"] for d in mdb.stream_postings.find(
        {"predicted_salary": {"$ne": None}}, {"predicted_salary": 1})]
    top = list(mdb.stream_postings.aggregate([
        {"$unwind": "$skills"}, {"$group": {"_id": "$skills", "n": {"$sum": 1}}},
        {"$sort": {"n": -1, "_id": 1}}, {"$limit": 10}]))
    by_city = list(mdb.stream_postings.aggregate([
        {"$match": {"city": {"$ne": None}}}, {"$group": {"_id": "$city", "n": {"$sum": 1}}},
        {"$sort": {"n": -1, "_id": 1}}, {"$limit": 5}]))
    mdb.stream_live.replace_one({"_id": "live"}, {
        "_id": "live", "postings": total, "not_in_batch": new, "last_batch": batch_id,
        "median_predicted_salary": statistics.median(preds) if preds else None,
        "top_skills": [{"skill": t["_id"], "postings": t["n"]} for t in top],
        "top_cities": [{"city": t["_id"], "postings": t["n"]} for t in by_city],
        "messages_received": sum(d["received"] for d in mdb.stream_batches.find({}, {"received": 1})),
        "updated_at": datetime.now(timezone.utc)}, upsert=True)


# ---------------------------------------------------------------------------
# The checked D16 run
# ---------------------------------------------------------------------------

def spark_cmd(*args: str) -> list[str]:
    jars = ",".join(j for j in (os.environ.get("KAFKA_SPARK_JARS"), os.environ.get("MONGO_SPARK_JARS")) if j)
    if not os.environ.get("KAFKA_SPARK_JARS"):
        raise SystemExit("KAFKA_SPARK_JARS is not set: source cluster/env.sh (and run cluster/setup_cluster.sh)")
    return ["spark-submit", "--jars", jars, str(SRC / "stream_postings.py"), *args]


def run(args) -> int:
    import pymongo

    log_dir = Path(args.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    try:
        offs = end_offsets()
    except Exception as exc:
        raise SystemExit(f"Kafka is not reachable at {brokers()} ({exc}). Run: bash cluster/start_cluster.sh")
    print(f"Kafka at {brokers()}; topic '{TOPIC}' had {sum(offs.values()) if offs else 0:,} messages")

    # A clean slate, so every count below is exact.
    ensure_topic(fresh=True)
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", HDFS_STREAM], capture_output=True)
    mdb = pymongo.MongoClient(mongo_uri())[DB]
    for c in COLLECTIONS:
        mdb.drop_collection(c)

    rows, start = load_slice(Path(args.input), LIVE + LATER)
    live, later = rows[:LIVE], rows[LIVE:]
    resend = random.Random(16).sample(live, RESEND)
    backlog = later + resend
    random.Random(17).shuffle(backlog)
    st = {"input": str(Path(args.input).relative_to(REPO_ROOT)), "slice_start": start, "slice_rows": len(rows),
          "live": len(live), "later": len(later), "resend": len(resend), "rate": args.rate,
          "started": datetime.now().isoformat(timespec="seconds")}

    def consumer(label: str, *extra: str) -> subprocess.Popen:
        log = open(log_dir / f"consumer_{label}.log", "w")
        return subprocess.Popen(spark_cmd("consume", "--run-label", label, *extra),
                                stdout=log, stderr=subprocess.STDOUT, text=True)

    def wait_line(label: str, text: str, proc: subprocess.Popen, timeout: int) -> None:
        path = log_dir / f"consumer_{label}.log"
        for _ in range(timeout):
            if text in path.read_text(errors="replace"):
                return
            if proc.poll() is not None:
                raise SystemExit(f"consumer {label} exited early; see {path}")
            time.sleep(1)
        proc.terminate()
        raise SystemExit(f"consumer {label}: no '{text}' after {timeout} s; see {path}")

    print(f"\n1. Consumer A up, {LIVE:,} postings arrive at {args.rate:g}/s")
    t = time.time()
    a = consumer("A", "--trigger", str(args.trigger), "--idle-stop", "15", "--max-per-batch", "300")
    wait_line("A", "STREAM READY", a, 300)
    st["consumer_a_startup_s"] = round(time.time() - t, 1)
    st["send_live"] = send(live, args.rate, "live")
    a.wait(timeout=900)
    st["consumer_a_exit"] = a.returncode
    if a.returncode:
        raise SystemExit(f"consumer A failed; see {log_dir / 'consumer_A.log'}")

    print(f"\n2. Consumer down: {LATER:,} new postings and {RESEND} re-sent messages arrive")
    st["send_later"] = send(backlog, 0, "backlog")
    st["end_offsets_before_b"] = end_offsets()

    print("\n3. Consumer B restarts from the checkpoint and catches up")
    b = consumer("B", "--available-now", "--max-per-batch", "300")
    b.wait(timeout=900)
    st["consumer_b_exit"] = b.returncode
    if b.returncode:
        raise SystemExit(f"consumer B failed; see {log_dir / 'consumer_B.log'}")
    st["end_offsets"] = end_offsets()
    st["resend_ids"] = sorted(r["jobId"] for r in resend)
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(st, indent=2))

    print("\n4. Checks")
    v = subprocess.run(spark_cmd("verify", "--doc", args.doc, "--input", args.input), text=True)
    return v.returncode


# ---------------------------------------------------------------------------
# Checks (spark-submit)
# ---------------------------------------------------------------------------

def verify(args) -> int:
    import pymongo
    from pyspark.sql import SparkSession, functions as F, types as T

    from clean_jobs_spark import REPOST_KEY, clean, match_key, ship_helpers

    st = json.loads(STATE_FILE.read_text())
    spark = SparkSession.builder.appName("d16-stream-verify").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ship_helpers(spark)
    mdb = pymongo.MongoClient(mongo_uri())[DB]
    run_info = {"app_id": spark.sparkContext.applicationId, "spark": spark.version}

    batches = sorted(mdb.stream_batches.find({}), key=lambda d: d["_id"])
    docs = list(mdb.stream_postings.find({}, {"_id": 0}))
    live_doc = mdb.stream_live.find_one({"_id": "live"}) or {}
    ends = {int(k): v for k, v in st["end_offsets"].items()}
    sent = st["send_live"]["sent"] + st["send_later"]["sent"]
    acked = st["send_live"]["acked"] + st["send_later"]["acked"]

    # Spark's own record of what it consumed: the last offsets file in the checkpoint.
    ls = subprocess.run(["hdfs", "dfs", "-ls", f"{HDFS_CHECKPOINT}/offsets"], capture_output=True, text=True).stdout
    last = max(int(p.rsplit("/", 1)[-1]) for p in ls.split() if "/" in p and p.rsplit("/", 1)[-1].isdigit())
    ck = subprocess.run(["hdfs", "dfs", "-cat", f"{HDFS_CHECKPOINT}/offsets/{last}"],
                        capture_output=True, text=True).stdout.strip().splitlines()[-1]
    ck_offsets = {int(k): v for k, v in json.loads(ck)[TOPIC].items()}

    received = sum(b["received"] for b in batches)
    a_batches = [b for b in batches if b["run"] == "A"]
    b_batches = [b for b in batches if b["run"] == "B"]
    b_received = sum(b["received"] for b in b_batches)
    a_end = {p: max((b["offsets"][str(p)][1] for b in a_batches if str(p) in b["offsets"]), default=-1)
             for p in ends}
    b_start = {p: min((b["offsets"][str(p)][0] for b in b_batches if str(p) in b["offsets"]), default=None)
               for p in ends}
    ids = [b["_id"] for b in batches]

    # What one batch clean of the same rows keeps: the reference for the stream.
    rows, _ = load_slice(Path(args.input), st["slice_rows"])
    raw = spark.createDataFrame(rows, T.StructType([T.StructField(c, T.StringType()) for c in RAW_COLUMNS])).cache()
    ref, _ = clean(raw)
    key = F.sha2(F.concat_ws("|", *[match_key(F.col(c)) for c in REPOST_KEY]), 256)
    ref = ref.withColumn("repost_key", key).cache()
    ref_ids = {r.job_id for r in ref.select("job_id").collect()}
    ref_keys = {r.repost_key for r in ref.select("repost_key").collect()}

    stream = spark.read.parquet(f"hdfs://{HDFS_POSTINGS}").cache()
    hdfs_rows = stream.count()
    hdfs_ids = stream.select("job_id").distinct().count()
    s_ids = {d["job_id"] for d in docs}
    s_keys = {d["repost_key"] for d in docs}
    b_dupes = sum(b["already_streamed"] for b in b_batches)

    batch = spark.read.parquet(f"hdfs://{HDFS_CLEAN_DIR}")
    cols = [c for c in batch.columns if c != "job_id"]
    both = stream.select("job_id", *cols).alias("s").join(batch.alias("b"), "job_id")
    n_both = both.count()
    diff_cols = {c: both.filter(~F.col(f"s.{c}").eqNullSafe(F.col(f"b.{c}"))).count() for c in cols}
    not_in = stream.join(batch.select("job_id"), "job_id", "left_anti")
    n_not_in = not_in.count()
    batch_keys = batch.select(key.alias("repost_key")).distinct()
    explained = not_in.join(batch_keys, "repost_key").count()

    preds = {d["job_id"]: d["predicted_salary"] for d in mdb.salary_predictions.find(
        {"job_id": {"$in": list(s_ids)}}, {"_id": 0, "job_id": 1, "predicted_salary": 1})}
    pred_diff = [d["job_id"] for d in docs if d["job_id"] in preds and d["predicted_salary"] != preds[d["job_id"]]]
    unique_idx = any(ix.get("unique") and list(ix["key"]) == ["job_id"]
                     for ix in mdb.stream_postings.list_indexes())
    lat = [b["latency_ms_median"] for b in a_batches if b["latency_ms_median"] is not None]
    spark.stop()

    checks = [
        ("Kafka holds every message the producer sent",
         acked == sent and sum(ends.values()) == sent and len(ends) == PARTITIONS,
         f"{sent:,} sent, {acked:,} acknowledged (acks=all); topic `{TOPIC}` ends at "
         + " + ".join(f"{ends[p]:,}" for p in sorted(ends)) + f" = {sum(ends.values()):,} across {len(ends)} partitions"),
        ("Every message consumed exactly once", received == sent and ck_offsets == ends
         and ids == list(range(len(ids))),
         f"{received:,} messages in {len(batches)} micro-batches (ids 0–{len(ids) - 1}, none repeated); "
         f"the checkpoint's last offsets equal the topic's end offsets"),
        ("A restarted consumer carries on from its checkpoint",
         b_received == st["send_later"]["sent"] == sum(ends.values()) - sum(a_end[p] + 1 for p in ends)
         and all(b_start[p] == a_end[p] + 1 for p in ends if b_start[p] is not None),
         f"consumer B read exactly the {b_received:,} messages sent while it was down, starting on each "
         "partition at the offset after consumer A's last ("
         + ", ".join(f"p{p}: {b_start[p]:,}" for p in sorted(ends) if b_start[p] is not None) + ")"),
        ("Re-sent messages and re-posts are stored once",
         len(docs) == len(s_ids) == len(s_keys) == hdfs_rows == hdfs_ids == len(ref_ids) and unique_idx,
         f"{len(docs):,} postings in `stream_postings` and in HDFS, each job_id and each vacancy once "
         f"(unique index on job_id); consumer B recognised {b_dupes} of its postings as already stored, "
         f"so the {st['resend']} re-sent messages added nothing"),
        ("The stream keeps the same postings as one batch clean of the same rows",
         s_keys == ref_keys and len(s_ids) == len(ref_ids),
         f"{len(ref_ids):,} postings from the {st['slice_rows']:,} rows either way, the same "
         f"{len(ref_keys):,} vacancies; {len(s_ids & ref_ids):,} with the same job_id"
         + (f", {len(s_ids - ref_ids)} kept as another copy of the same re-posted vacancy" if s_ids - ref_ids else "")),
        ("Cleaned values are identical to the D5 batch",
         not any(diff_cols.values()) and explained == n_not_in,
         f"{n_both:,} streamed postings are in the D5 Parquet, all {len(cols)} columns identical; "
         f"{n_not_in} are not, each a re-post whose kept copy lies outside the replayed rows"
         if not any(diff_cols.values()) else f"differ: { {k: v for k, v in diff_cols.items() if v} }"),
        ("Salary predictions equal D13's",
         not pred_diff and len(preds) > 0,
         f"{len(preds):,} streamed postings priced by the saved model exactly as in `salary_predictions`"
         if not pred_diff else f"{len(pred_diff)} differ, e.g. {pred_diff[:3]}"),
        ("Postings are live within seconds", bool(lat) and statistics.median(lat) <= 15000
         and live_doc.get("postings") == len(docs),
         f"while consumer A ran: median {statistics.median(lat) / 1000:.1f} s from send to stored "
         f"(micro-batch every {args.trigger} s); `stream_live` counts {live_doc.get('postings', 0):,}"
         if lat else "no latency recorded"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)
    facts = dict(st=st, batches=batches, docs=docs, live=live_doc, checks=checks, ok=ok, run=run_info,
                 ends=ends, a_end=a_end, b_start=b_start, n_both=n_both, n_not_in=n_not_in,
                 ref_ids=ref_ids, s_ids=s_ids, cols=cols)
    Path(args.doc).write_text(build_doc(facts, args), encoding="utf-8")
    print(f"\nD16 {'DONE' if ok else 'FAILED'}: {sent:,} messages through Kafka, {len(docs):,} postings "
          f"streamed into HDFS and MongoDB; report {args.doc}")
    return 0 if ok else 1


def build_doc(f, args) -> str:
    st, batches, docs, live = f["st"], f["batches"], f["docs"], f["live"]
    a_b = [b for b in batches if b["run"] == "A"]
    b_b = [b for b in batches if b["run"] == "B"]
    L: list[str] = []
    a = L.append
    passed = sum(c[1] for c in f["checks"])
    a("# D16 — Kafka stream of new postings (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/stream_postings.py`. "
      f"Status: **{'done' if f['ok'] else 'FAILED'}**, {passed}/{len(f['checks'])} checks passed.\n")
    a("Optional day, done. A Kafka producer sends job postings one by one; Spark Structured Streaming "
      "picks them up every few seconds, cleans them with the same D4–D5 code as the batch pipeline, "
      "prices them with the D13 salary model and stores them in HDFS and MongoDB.\n")
    a("```")
    a("raw CSV rows ──produce──▶ Kafka topic jobs-new (3 partitions, key = jobId)")
    a("                              │  Spark Structured Streaming, micro-batch every few seconds")
    a("                              ▼  checkpoint in HDFS: which offsets each batch covered")
    a("        foreachBatch: clean() (D4–D5) → drop already-stored → D13 model → predicted salary")
    a("                              │")
    a("          ┌───────────────────┴───────────────────┐")
    a("  HDFS /data/jobmarket/stream/postings     MongoDB stream_postings, stream_batches,")
    a("  (one partition per micro-batch)          stream_live (totals for the dashboard)")
    a("```\n")

    a("## The run\n")
    a("| | |")
    a("|---|---|")
    a(f"| Kafka | 3.9.1, one broker in KRaft mode (no ZooKeeper) on `{brokers()}`, topic `{TOPIC}` with "
      f"{PARTITIONS} partitions |")
    a(f"| Spark | {f['run']['spark']} Structured Streaming on YARN, Kafka source `spark-sql-kafka-0-10` |")
    a(f"| Postings | the last {st['slice_rows']:,} rows of `{st['input']}` (rows {st['slice_start'] + 1:,}–"
      f"{st['slice_start'] + st['slice_rows']:,}), replayed: the dataset has no live feed |")
    a(f"| 1. Live | consumer A up; {st['live']:,} postings sent at {st['rate']:g}/s in "
      f"{st['send_live']['seconds']:.0f} s; {len(a_b)} micro-batches; A stops after 15 s without data |")
    a(f"| 2. Consumer down | {st['later']:,} new postings and {st['resend']} re-sent ones (a producer retry) "
      "wait in Kafka |")
    a(f"| 3. Restart | consumer B starts from the checkpoint, catches up in {len(b_b)} micro-batches "
      "(`availableNow`) and stops |")
    a(f"| Stored | **{len(docs):,} postings** in `stream_postings` and in HDFS, each with a predicted salary |")
    a("")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in f["checks"]:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Micro-batches\n")
    a("| Batch | Run | Received | Kept by cleaning | Already stored | New | Send → stored (median) | Time |")
    a("|---|---|---|---|---|---|---|---|")
    for b in batches:
        lat = "—" if b["run"] == "B" or b["latency_ms_median"] is None else f"{b['latency_ms_median'] / 1000:.1f} s"
        a(f"| {b['_id']} | {b['run']} | {b['received']:,} | {b['kept_after_cleaning']:,} | "
          f"{b['already_streamed']:,} | {b['new_postings']:,} | {lat} | {b['seconds']:.1f} s |")
    a("")
    a("Consumer B's latency is not shown: its messages waited in Kafka while it was down, which is the "
      "point of step 2. The batch time is Spark's work per micro-batch (cleaning, the salary model, "
      "two writes); the latency adds the wait for the next trigger.\n")

    a("## Design\n")
    a("**Same code as the batch.** `foreachBatch` hands each micro-batch to ordinary DataFrame code, so "
      "the stream calls `clean()` from `src/clean_jobs_spark.py` unchanged. A streaming DataFrame "
      "cannot run its window functions (the re-post de-duplication), so this is not just convenient: "
      f"it is what keeps one set of rules. Checks 5–7 show the result is the batch's, column for column.\n")
    a("**Exactly once, end to end.** Kafka keeps the messages; Spark's checkpoint in HDFS records the "
      "offsets of every micro-batch before it runs, so after a stop or a crash the next consumer "
      "starts where the last one finished (check 3). A micro-batch that was interrupted is replayed "
      "with the same id and the same offsets, and both sinks are idempotent: HDFS gets one directory "
      "per batch id, written with overwrite, and MongoDB documents are replaced by `job_id`. "
      "Replaying a batch rewrites the same postings; it cannot add them twice.\n")
    a("**Duplicates.** A producer that retries can send a message twice, and job boards re-post "
      "vacancies under new IDs. Each micro-batch is checked against what earlier batches stored, by "
      "`job_id` and by the D4 re-post key (title, company, location, experience, pay), so the first "
      "copy to arrive is kept. The batch pipeline keeps the copy with the smallest ID instead; when "
      "a re-post's copies arrive in different micro-batches the two can keep different copies of the "
      "same vacancy, which check 5 allows for and counts.\n")
    a(f"**Partitions and keys.** The key is `jobId`, so a re-sent message lands in the same partition "
      f"as the original. {PARTITIONS} partitions let up to {PARTITIONS} Spark tasks read in parallel; "
      "`maxOffsetsPerTrigger=300` caps a micro-batch so a backlog is worked off in steady steps "
      "instead of one large batch.\n")
    a("**Start-up cost, and a cluster-wide fix.** The first runs had a median latency of 30–60 s. "
      "Spark's event log showed one pattern: the first Python task on each executor took about 22 s, "
      "then 0.1 s. A small test job reproduced it, and it disappeared with "
      "`PYTHONDONTWRITEBYTECODE=1` in the executors' environment (21–22 s → 3.2–3.6 s, three runs "
      "each): the executors' Python workers were spending that time on `.pyc` caches. It is now in "
      "`cluster/conf/spark/spark-defaults.conf`, so every job that runs Python on the executors "
      "starts faster, not just this one. The consumer also runs the cleaning and the model once on "
      "a few rows before the stream starts, aggregating their outputs (a bare `count()` lets Spark "
      "skip both), so the first posting does not pay the warm-up.\n")
    a("**Postings already in the batch.** Every replayed posting is also in the D5 Parquet, so "
      "`in_batch` is true for almost all of them. With a real feed, `in_batch: false` would mark the "
      "genuinely new ones; here it is what makes checks 6 and 7 possible.\n")

    if live:
        a("## Live summary for the dashboard\n")
        a("`stream_live` is one document, rewritten after every micro-batch:\n")
        a("```json")
        show = {k: v for k, v in live.items() if k not in ("updated_at",)}
        show["top_skills"] = show.get("top_skills", [])[:5]
        a(json.dumps(show, indent=2, default=str))
        a("```\n")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh     # starts Kafka too")
    a("python3 src/stream_postings.py run                         # this report")
    a("```\n")
    a("For the demo, two terminals:\n")
    a("```bash")
    a('spark-submit --jars "$KAFKA_SPARK_JARS,$MONGO_SPARK_JARS" src/stream_postings.py consume --idle-stop 0')
    a("python3 src/stream_postings.py produce --limit 300 --rate 10")
    a("```\n")
    a("The consumer prints a line per micro-batch; `db.stream_live.findOne()` in MongoDB moves with it.\n")

    a("## Hand-off\n")
    a("- **Nishanth (dashboard):** `stream_live` is ready for a small \"live\" panel: postings streamed, "
      "top skills and cities so far, median predicted salary. `stream_postings` has one document per "
      "posting with `predicted_salary` and `stored_at` (indexed) for a \"latest postings\" table.")
    a("- **Preethi:** `src/stream_jobs_kafka.py` reads columns from a different dataset (`Uniq Id`, "
      "`Job Title`, `Key Skills`), so on ours every message parses to nulls and is dropped. This job "
      "replaces it; the old file can go once she agrees.")
    a("- **Install:** `bash cluster/setup_cluster.sh` fetches Kafka and the connector jars, checked "
      "against their checksums; `start_cluster.sh` and `stop_cluster.sh` start and stop the broker; "
      "`pip3 install --user kafka-python` for the producer.")
    return "\n".join(L) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description="D16 Kafka stream of new postings")
    sub = ap.add_subparsers(dest="mode", required=True)
    default_input = str(RAW_DIR / "jobs.csv")

    p = sub.add_parser("produce", help="send postings from the raw CSV to Kafka")
    p.add_argument("--input", default=default_input)
    p.add_argument("--limit", type=int, default=LIVE + LATER, help="send the last N rows of the file")
    p.add_argument("--rate", type=float, default=20.0, help="messages per second; 0 = as fast as possible")

    c = sub.add_parser("consume", help="Spark Structured Streaming consumer (spark-submit)")
    c.add_argument("--run-label", default="demo")
    c.add_argument("--trigger", type=int, default=5, help="micro-batch interval, seconds")
    c.add_argument("--max-per-batch", type=int, default=300)
    c.add_argument("--available-now", action="store_true", help="process what is in Kafka, then stop")
    c.add_argument("--idle-stop", type=int, default=0, help="stop after N seconds without data; 0 = never")
    c.add_argument("--max-seconds", type=int, default=3600)

    r = sub.add_parser("run", help="the checked D16 run")
    r.add_argument("--input", default=default_input)
    # 20/s keeps the consumer ahead (300 per 5 s batch caps it at 60/s); 100/s built a backlog.
    r.add_argument("--rate", type=float, default=20.0)
    r.add_argument("--trigger", type=int, default=5)
    r.add_argument("--log-dir", default=str(OUT_DIR / "stream"))
    r.add_argument("--doc", default=str(DOCS_DIR / "d16-kafka-stream.md"))

    v = sub.add_parser("verify", help="check a finished run (spark-submit)")
    v.add_argument("--input", default=default_input)
    v.add_argument("--trigger", type=int, default=5)
    v.add_argument("--doc", default=str(DOCS_DIR / "d16-kafka-stream.md"))

    args = ap.parse_args()
    return {"produce": produce, "consume": consume, "run": run, "verify": verify}[args.mode](args)


if __name__ == "__main__":
    sys.exit(main())
