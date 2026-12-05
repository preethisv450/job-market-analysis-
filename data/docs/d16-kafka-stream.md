# D16 — Kafka stream of new postings (Pragna)

Generated 05 December 2026, 12:54 by `src/stream_postings.py`. Status: **done**, 8/8 checks passed.

Optional day, done. A Kafka producer sends job postings one by one; Spark Structured Streaming picks them up every few seconds, cleans them with the same D4–D5 code as the batch pipeline, prices them with the D13 salary model and stores them in HDFS and MongoDB.

```
raw CSV rows ──produce──▶ Kafka topic jobs-new (3 partitions, key = jobId)
                              │  Spark Structured Streaming, micro-batch every few seconds
                              ▼  checkpoint in HDFS: which offsets each batch covered
        foreachBatch: clean() (D4–D5) → drop already-stored → D13 model → predicted salary
                              │
          ┌───────────────────┴───────────────────┐
  HDFS /data/jobmarket/stream/postings     MongoDB stream_postings, stream_batches,
  (one partition per micro-batch)          stream_live (totals for the dashboard)
```

## The run

| | |
|---|---|
| Kafka | 3.9.1, one broker in KRaft mode (no ZooKeeper) on `127.0.0.1:9092`, topic `jobs-new` with 3 partitions |
| Spark | 3.5.10 Structured Streaming on YARN, Kafka source `spark-sql-kafka-0-10` |
| Postings | the last 2,000 rows of `data/raw/jobs.csv` (rows 95,930–97,929), replayed: the dataset has no live feed |
| 1. Live | consumer A up; 1,500 postings sent at 20/s in 75 s; 15 micro-batches; A stops after 15 s without data |
| 2. Consumer down | 500 new postings and 200 re-sent ones (a producer retry) wait in Kafka |
| 3. Restart | consumer B starts from the checkpoint, catches up in 3 micro-batches (`availableNow`) and stops |
| Stored | **1,940 postings** in `stream_postings` and in HDFS, each with a predicted salary |

## Checks

| Check | Result | Detail |
|---|---|---|
| Kafka holds every message the producer sent | PASS | 2,200 sent, 2,200 acknowledged (acks=all); topic `jobs-new` ends at 729 + 739 + 732 = 2,200 across 3 partitions |
| Every message consumed exactly once | PASS | 2,200 messages in 18 micro-batches (ids 0–17, none repeated); the checkpoint's last offsets equal the topic's end offsets |
| A restarted consumer carries on from its checkpoint | PASS | consumer B read exactly the 700 messages sent while it was down, starting on each partition at the offset after consumer A's last (p0: 489, p1: 496, p2: 515) |
| Re-sent messages and re-posts are stored once | PASS | 1,940 postings in `stream_postings` and in HDFS, each job_id and each vacancy once (unique index on job_id); consumer B recognised 212 of its postings as already stored, so the 200 re-sent messages added nothing |
| The stream keeps the same postings as one batch clean of the same rows | PASS | 1,940 postings from the 2,000 rows either way, the same 1,940 vacancies; 1,923 with the same job_id, 17 kept as another copy of the same re-posted vacancy |
| Cleaned values are identical to the D5 batch | PASS | 1,877 streamed postings are in the D5 Parquet, all 22 columns identical; 63 are not, each a re-post whose kept copy lies outside the replayed rows |
| Salary predictions equal D13's | PASS | 1,877 streamed postings priced by the saved model exactly as in `salary_predictions` |
| Postings are live within seconds | PASS | while consumer A ran: median 7.1 s from send to stored (micro-batch every 5 s); `stream_live` counts 1,940 |

## Micro-batches

| Batch | Run | Received | Kept by cleaning | Already stored | New | Send → stored (median) | Time |
|---|---|---|---|---|---|---|---|
| 0 | A | 0 | 0 | 0 | 0 | — | 0.1 s |
| 1 | A | 25 | 25 | 0 | 25 | 13.9 s | 13.3 s |
| 2 | A | 277 | 271 | 0 | 271 | 15.8 s | 8.4 s |
| 3 | A | 178 | 172 | 1 | 171 | 9.2 s | 4.3 s |
| 4 | A | 96 | 88 | 0 | 88 | 8.6 s | 5.7 s |
| 5 | A | 125 | 122 | 0 | 122 | 7.2 s | 4.0 s |
| 6 | A | 90 | 86 | 2 | 84 | 8.0 s | 5.7 s |
| 7 | A | 116 | 116 | 3 | 113 | 7.0 s | 4.0 s |
| 8 | A | 83 | 82 | 0 | 82 | 6.6 s | 4.5 s |
| 9 | A | 91 | 90 | 1 | 89 | 6.1 s | 3.8 s |
| 10 | A | 85 | 85 | 1 | 84 | 5.8 s | 3.6 s |
| 11 | A | 74 | 74 | 1 | 73 | 6.7 s | 4.3 s |
| 12 | A | 97 | 97 | 1 | 96 | 6.1 s | 3.6 s |
| 13 | A | 87 | 87 | 1 | 86 | 6.1 s | 3.9 s |
| 14 | A | 76 | 73 | 0 | 73 | 7.5 s | 4.3 s |
| 15 | B | 299 | 296 | 85 | 211 | — | 14.3 s |
| 16 | B | 298 | 296 | 90 | 206 | — | 7.8 s |
| 17 | B | 103 | 103 | 37 | 66 | — | 4.5 s |

Consumer B's latency is not shown: its messages waited in Kafka while it was down, which is the point of step 2. The batch time is Spark's work per micro-batch (cleaning, the salary model, two writes); the latency adds the wait for the next trigger.

## Design

**Same code as the batch.** `foreachBatch` hands each micro-batch to ordinary DataFrame code, so the stream calls `clean()` from `src/clean_jobs_spark.py` unchanged. A streaming DataFrame cannot run its window functions (the re-post de-duplication), so this is not just convenient: it is what keeps one set of rules. Checks 5–7 show the result is the batch's, column for column.

**Exactly once, end to end.** Kafka keeps the messages; Spark's checkpoint in HDFS records the offsets of every micro-batch before it runs, so after a stop or a crash the next consumer starts where the last one finished (check 3). A micro-batch that was interrupted is replayed with the same id and the same offsets, and both sinks are idempotent: HDFS gets one directory per batch id, written with overwrite, and MongoDB documents are replaced by `job_id`. Replaying a batch rewrites the same postings; it cannot add them twice.

**Duplicates.** A producer that retries can send a message twice, and job boards re-post vacancies under new IDs. Each micro-batch is checked against what earlier batches stored, by `job_id` and by the D4 re-post key (title, company, location, experience, pay), so the first copy to arrive is kept. The batch pipeline keeps the copy with the smallest ID instead; when a re-post's copies arrive in different micro-batches the two can keep different copies of the same vacancy, which check 5 allows for and counts.

**Partitions and keys.** The key is `jobId`, so a re-sent message lands in the same partition as the original. 3 partitions let up to 3 Spark tasks read in parallel; `maxOffsetsPerTrigger=300` caps a micro-batch so a backlog is worked off in steady steps instead of one large batch.

**Start-up cost, and a cluster-wide fix.** The first runs had a median latency of 30–60 s. Spark's event log showed one pattern: the first Python task on each executor took about 22 s, then 0.1 s. A small test job reproduced it, and it disappeared with `PYTHONDONTWRITEBYTECODE=1` in the executors' environment (21–22 s → 3.2–3.6 s, three runs each): the executors' Python workers were spending that time on `.pyc` caches. It is now in `cluster/conf/spark/spark-defaults.conf`, so every job that runs Python on the executors starts faster, not just this one. The consumer also runs the cleaning and the model once on a few rows before the stream starts, aggregating their outputs (a bare `count()` lets Spark skip both), so the first posting does not pay the warm-up.

**Postings already in the batch.** Every replayed posting is also in the D5 Parquet, so `in_batch` is true for almost all of them. With a real feed, `in_batch: false` would mark the genuinely new ones; here it is what makes checks 6 and 7 possible.

## Live summary for the dashboard

`stream_live` is one document, rewritten after every micro-batch:

```json
{
  "_id": "live",
  "postings": 1940,
  "not_in_batch": 63,
  "last_batch": 17,
  "median_predicted_salary": 575000.0,
  "top_skills": [
    {
      "skill": "Sales",
      "postings": 313
    },
    {
      "skill": "Customer Service",
      "postings": 211
    },
    {
      "skill": "Business Development",
      "postings": 162
    },
    {
      "skill": "Python",
      "postings": 141
    },
    {
      "skill": "Banking",
      "postings": 138
    }
  ],
  "top_cities": [
    {
      "city": "Bengaluru",
      "postings": 954
    },
    {
      "city": "Chennai",
      "postings": 165
    },
    {
      "city": "Hyderabad",
      "postings": 152
    },
    {
      "city": "Gurgaon",
      "postings": 93
    },
    {
      "city": "Bangalore Rural",
      "postings": 70
    }
  ],
  "messages_received": 2200
}
```

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh     # starts Kafka too
python3 src/stream_postings.py run                         # this report
```

For the demo, two terminals:

```bash
spark-submit --jars "$KAFKA_SPARK_JARS,$MONGO_SPARK_JARS" src/stream_postings.py consume --idle-stop 0
python3 src/stream_postings.py produce --limit 300 --rate 10
```

The consumer prints a line per micro-batch; `db.stream_live.findOne()` in MongoDB moves with it.

## Hand-off

- **Nishanth (dashboard):** `stream_live` is ready for a small "live" panel: postings streamed, top skills and cities so far, median predicted salary. `stream_postings` has one document per posting with `predicted_salary` and `stored_at` (indexed) for a "latest postings" table.
- **Preethi:** `src/stream_jobs_kafka.py` reads columns from a different dataset (`Uniq Id`, `Job Title`, `Key Skills`), so on ours every message parses to nulls and is dropped. This job replaces it; the old file can go once she agrees.
- **Install:** `bash cluster/setup_cluster.sh` fetches Kafka and the connector jars, checked against their checksums; `start_cluster.sh` and `stop_cluster.sh` start and stop the broker; `pip3 install --user kafka-python` for the producer.
