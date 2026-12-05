# D18 — Architecture and pipeline documentation (Pragna)

Generated 05 December 2026, 23:23 by `src/architecture.py`, which draws the diagram and checks this document against the running cluster.

![Pipeline architecture](architecture/architecture.svg)

*Figure 1: pipeline architecture.* Editable in draw.io: [`architecture/architecture.drawio`](architecture/architecture.drawio) (open it at https://app.diagrams.net or in the draw.io desktop app); PNG for the report: [`architecture/architecture.png`](architecture/architecture.png).

**Checked against the system: all 7 of 7 checks pass.**

| Check | Result | Detail |
|---|---|---|
| Every pipeline step is in the diagram | PASS | 16 steps of src/run_pipeline.py, each mapped to a box |
| Every script named exists | PASS | 16 scripts |
| Every arrow joins two boxes | PASS | 17 arrows |
| Every HDFS path exists | PASS | 16 of 16 present |
| Every MongoDB collection in the doc exists and is filled | PASS | 27 of 27 filled, 247,982 documents |
| No undocumented collections | PASS | every collection in `jobmarket` is listed |
| Every collection the dashboard reads is in MongoDB | PASS | 17 of 17 present |

## In one paragraph

A Kaggle dataset of 97,930 Indian job postings is landed in HDFS, cleaned once by a Spark job into a Parquet table that Hive also describes, and every analysis reads that table: MapReduce counts, Spark SQL analytics, a Spark ML salary model and a skill co-occurrence graph. Their results go into MongoDB through the MongoDB Spark connector, and a Streamlit dashboard reads MongoDB. One command, `bash run_pipeline.sh`, runs it all in order on a single-node Hadoop/YARN cluster on a laptop, checks each stage, and fingerprints the results so two runs can be compared. Optionally, Kafka feeds new postings to a Spark Structured Streaming job that cleans and prices them with the same code and the saved model.

## The stages

Each stage is the script that did that day's work, run unchanged by `src/run_pipeline.py`. Times are from the last complete run, `run_20261205_213921` (26.4 min in all).

| # | Day | Stage | Engine | Script | Reads | Writes | Time |
|---|---|---|---|---|---|---|---:|
| 1 | D1 | Start HDFS, YARN, history server and MongoDB | Hadoop | `cluster/start_cluster.sh` | — | HDFS, YARN, history servers, MongoDB, Kafka running | 9 s |
| 2 | D2 | Land the raw CSV and its Hive-safe copy in HDFS | HDFS | `src/hdfs_load.py` | data/raw/jobs.csv | landing/jobs.csv, warehouse/jobs_raw | 21 s |
| 3 | D3 | Read both copies with Spark, check schema and row count *(check)* | Spark on YARN | `src/spark_read_check.py` | both HDFS copies | check only: schema, row counts, same postings | 31 s |
| 4 | D4–D5 | Clean, parse, canonical skills, write Parquet | Spark on YARN | `src/clean_jobs_spark.py` | landing/jobs.csv | warehouse/jobs_clean (Parquet) | 59 s |
| 5 | D4 | Audit every cleaning step *(check)* | Spark on YARN | `src/clean_audit.py` | landing/jobs.csv | check only: every cleaning rule | 74 s |
| 6 | D5 | Check the Parquet against the Hive schema *(check)* | Spark on YARN | `src/parquet_check.py` | jobs_clean | check only: rows, schema vs Hive DDL, skills | 47 s |
| 7 | D6 | MapReduce skill counts | MapReduce on YARN | `src/mr_skill_counts.py` | jobs_raw + clean job IDs | warehouse/mr_skill_counts | 160 s |
| 8 | D7 | MapReduce role, city and role x city counts | MapReduce on YARN | `src/mr_role_city_counts.py` | jobs_raw + clean job IDs | warehouse/mr_role, mr_city, mr_role_city_counts | 192 s |
| 9 | D8 | Salary mean and median by city | Spark on YARN | `src/location_salary_spark.py` | jobs_clean | warehouse/res_location_salary | 30 s |
| 10 | D9 | Spark SQL results, then everything into MongoDB | Spark + MongoDB | `src/load_mongo_spark.py` | jobs_clean (Spark SQL), mr_*, res_location_salary | 16 MongoDB collections + meta | 81 s |
| 11 | D11 | ML features and the train/test split | Spark on YARN | `src/ml_features.py` | jobs_clean + landing (company ratings) | /data/jobmarket/ml/{train,test,skills_vocab} | 47 s |
| 12 | D12 | Fit and save the ML feature pipeline | Spark ML on YARN | `src/ml_pipeline.py` | ml/train | models/feature_pipeline | 51 s |
| 13 | D13 | Choose and save the salary model, predictions into MongoDB | Spark ML + MongoDB | `src/salary_model.py` | ml/train, ml/test, feature_pipeline | models/salary_model; salary_predictions, model_metrics, model_run, feature_importance | 690 s |
| 14 | D14 | Skill co-occurrence pairs with counts and lift | Spark on YARN | `src/skill_pairs_spark.py` | jobs_clean | warehouse/skill_pairs | 36 s |
| 15 | D15 | Skill graph with PageRank and clusters into MongoDB | Spark + MongoDB | `src/skill_graph_export.py` | skill_pairs | skill_nodes, skill_edges, skill_clusters, graph_run (MongoDB + HDFS) | 56 s |
| 16 | D16 | Kafka stream of new postings into HDFS and MongoDB *(optional, `--stream`)* | Kafka + Spark Streaming | `src/stream_postings.py` | Kafka jobs-new | stream/postings; stream_postings, stream_batches, stream_live | – |

Steps marked *check* only verify and stop the run if anything is wrong, so nothing downstream is built on bad data. `bash run_pipeline.sh --quick` skips them and the raw-row comparison jobs for a faster demo run; `--from <step>` resumes after a fix; `--stream` adds the D16 Kafka step.

## Where the data lives

### HDFS

| Path | Day | Holds | Size | Files |
|---|---|---|---:|---:|
| `/data/jobmarket/landing/jobs.csv` | D2 | the raw CSV as downloaded (multi-line text fields kept) | 80.2 MB | 1 |
| `/user/hive/warehouse/jobs_raw` | D2 | Hive-safe copy: one line per posting, no descriptions | 26.3 MB | 1 |
| `/user/hive/warehouse/jobs_clean` | D4–D5 | cleaned postings, Parquet, the Hive `jobs_clean` table | 5.6 MB | 9 |
| `/data/jobmarket/mr` | D6–D7 | MapReduce working sets and raw-row counts | 27.8 MB | 14 |
| `/user/hive/warehouse/mr_skill_counts` | D6 | MapReduce skill counts | 1.9 KB | 3 |
| `/user/hive/warehouse/mr_role_counts` | D7 | MapReduce role counts | 1.9 MB | 3 |
| `/user/hive/warehouse/mr_city_counts` | D7 | MapReduce city counts | 14.0 KB | 3 |
| `/user/hive/warehouse/mr_role_city_counts` | D7 | MapReduce role × city counts | 3.0 MB | 3 |
| `/user/hive/warehouse/res_location_salary` | D8 | salary mean and median by city | 45.8 KB | 2 |
| `/data/jobmarket/ml` | D11 | ML train/test sets and the skills vocabulary | 1.8 MB | 14 |
| `/data/jobmarket/models/feature_pipeline` | D12 | the fitted feature pipeline | 17.3 KB | 22 |
| `/data/jobmarket/models/salary_model` | D13 | the chosen salary model | 7.0 MB | 28 |
| `/user/hive/warehouse/skill_pairs` | D14 | every skill pair with counts and lift | 89.7 KB | 2 |
| `/user/hive/warehouse/skill_nodes` | D15 | skills with PageRank and cluster | 6.3 KB | 2 |
| `/user/hive/warehouse/skill_clusters` | D15 | the skill clusters | 3.7 KB | 2 |
| `/data/jobmarket/stream/postings` | D16 | streamed postings, one folder per micro-batch | 495.4 KB | 34 |

Hive: `src/hive_ddl.sql` declares `jobs_raw` and `jobs_clean` as external tables over these folders, and Preethi's `src/hive_queries.sql` holds the analytics. On this cluster there is no Hive server: the same SQL runs through Spark SQL (`src/run_queries_local.py`, inside step D9), and `src/parquet_check.py` (D5) checks the Parquet schema against the Hive DDL column by column, so the tables stay valid for Hive.

### MongoDB `jobmarket` (127.0.0.1:27017)

| Collection | Documents | Day | Written by | Dashboard reads it |
|---|---:|---|---|---|
| `top_skills` | 138 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `skill_premium` | 119 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `city_demand` | 1,271 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `salary_by_role` | 324 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `role_city_salary` | 75 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `exp_vs_salary` | 6 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `salary_by_exp_year` | 26 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `top_companies` | 50 | D9 | `load_mongo_spark.py` (Spark SQL) |  |
| `headline` | 1 | D9 | `load_mongo_spark.py` (Spark SQL) | yes |
| `location_salary` | 1,271 | D9 | `load_mongo_spark.py` (D8 Spark) | yes |
| `mr_skill_counts` | 138 | D9 | `load_mongo_spark.py` (D6 MapReduce) | yes |
| `mr_role_counts` | 52,327 | D9 | `load_mongo_spark.py` (D7 MapReduce) |  |
| `mr_city_counts` | 1,271 | D9 | `load_mongo_spark.py` (D7 MapReduce) |  |
| `mr_role_city_counts` | 72,405 | D9 | `load_mongo_spark.py` (D7 MapReduce) |  |
| `meta` | 1 | D9 | `load_mongo_spark.py` |  |
| `salary_predictions` | 88,089 | D13 | `salary_model.py` | yes |
| `model_metrics` | 3 | D13 | `salary_model.py` | yes |
| `model_run` | 1 | D13 | `salary_model.py` |  |
| `feature_importance` | 446 | D13 | `salary_model.py` | yes |
| `skill_nodes` | 137 | D15 | `skill_graph_export.py` | yes |
| `skill_edges` | 3,135 | D15 | `skill_graph_export.py` | yes |
| `skill_clusters` | 3 | D15 | `skill_graph_export.py` | yes |
| `graph_run` | 1 | D15 | `skill_graph_export.py` |  |
| `stream_postings` | 1,940 | D16 | `stream_postings.py` |  |
| `stream_batches` | 18 | D16 | `stream_postings.py` |  |
| `stream_live` | 1 | D16 | `stream_postings.py` |  |
| `skill_city_exp_counts` | 24,785 | D9 | `load_mongo_spark.py` (Spark, for the dashboard filters) | yes |

Every batch collection is replaced whole on each run (never appended), so a re-run leaves no stale rows; D9 reads each one back and compares it with its source. The stream collections are upserted by job ID, so a replayed micro-batch writes nothing twice. The dashboard falls back to the CSVs in `data/docs/results/` when MongoDB is not running, so it opens on any laptop.

## The cluster

| Component | Version | Role | Address |
|---|---|---|---|
| HDFS NameNode + DataNode | Hadoop 3.4.3 | storage, replication 1 | http://localhost:9870 |
| YARN ResourceManager + NodeManager | Hadoop 3.4.3 | runs Spark and MapReduce, 6 GB and 4 vcores | http://localhost:8088 |
| MapReduce JobHistory | Hadoop 3.4.3 | counters of finished MapReduce jobs | http://localhost:19888 |
| Spark | 3.5.10 | on YARN, client mode, 2 executors × 2 cores × 2 GB | job UI http://localhost:4040 |
| Spark History Server | 3.5.10 | Spark UI of finished jobs (D17) | http://localhost:18080 |
| MongoDB | 8.0.38 | serving store for the dashboard, 1 GB cache | mongodb://localhost:27017 |
| MongoDB Spark connector | 10.7.0 | Spark reads and writes MongoDB | — |
| Kafka (optional) | 3.9.1, KRaft | new postings for the D16 stream | 127.0.0.1:9092 |
| Streamlit | 1.50 | the dashboard (Nishanth) | http://localhost:8501 |
| Java / Python | Temurin 11 / 3.9 | Hadoop and Spark / PySpark, mappers, dashboard | — |

Everything is a native install in `~/bigdata` (D1 chose no Docker); `cluster/setup_cluster.sh` installs it and `cluster/README.md` explains each setting. Memory is shared out on purpose: YARN gets 6 GB, MongoDB's cache 1 GB, Kafka 512 MB, leaving the rest of the 16 GB for macOS and the Spark driver.

## Running it

```bash
source cluster/env.sh                  # Java, Hadoop, Spark, MongoDB and Kafka paths
bash cluster/start_cluster.sh          # HDFS, YARN, history servers, MongoDB, Kafka
bash run_pipeline.sh                   # everything, with every check (about 26 minutes)
bash run_pipeline.sh --quick           # without the check-only steps
bash run_pipeline.sh --stream          # also the D16 Kafka stream
python3 -m streamlit run src/dashboard/app.py    # http://localhost:8501
bash cluster/stop_cluster.sh           # stop everything; HDFS and MongoDB data are kept
```

Each run writes `out/pipeline/run_<timestamp>/`: one log per step, each step's report, and `summary.json` with timings and a content fingerprint of every result. Re-runs give identical fingerprints (D10, D17).

## Design decisions

- **One cleaning, one contract.** Raw text becomes numbers in exactly one place, `clean()` in `src/clean_jobs_spark.py`. Every batch job reads its Parquet output, and the D16 stream calls the same function, so a posting means the same thing in Hive, MapReduce, the model, the graph and the dashboard.
- **Rules shared across engines.** The title and city rules live in `src/normalise.py` and the skills dictionary in `src/skills.py`; the Spark job and the MapReduce mappers import the same files, and D6–D7 compare every MapReduce count with Spark's count over the same Parquet.
- **HDFS for processing, MongoDB for serving.** HDFS holds every dataset the jobs read and write; MongoDB holds only the small result collections the dashboard queries, written whole and checked.
- **Checks are pipeline steps.** The D3–D5 audits run inside the pipeline and stop it on a failure, and each result is fingerprinted, so a change that alters any number shows up.
- **Single node, real services.** HDFS, YARN, MapReduce, Spark and MongoDB run as their real daemons on one machine, so the code is the code a cluster would run; only replication (1) and sizes differ.
- **Tuned where measured.** D17 tuned partitioning and caching in the stages the Spark event logs showed were slow, with results identical before and after (`data/docs/d17-performance.md`).

## Who owns what

| Part | Owner |
|---|---|
| Cluster, HDFS, Spark cleaning, MapReduce, ML features and model pipeline, skill pairs and graph export, MongoDB loading, pipeline, tuning, Kafka stream | Pragna |
| Parsing rules, skills dictionary, Hive DDL and queries, model choice, graph analysis, report | Preethi |
| MongoDB collection design, dashboard | Nishanth |

## Hand-off

- **Preethi:** Figure 1 for section 5 of the report: `data/docs/architecture/architecture.png` (or the SVG). The ASCII block there predates the cluster: the landing path is `/data/jobmarket/landing`, the MapReduce and Kafka paths are missing, and the skill graph is computed with PageRank in Spark (`src/skill_graph_export.py`); the diagram shows what runs.
- **Nishanth:** the collection table above is the full list in MongoDB, with which ones the dashboard reads. His two D2 requests are delivered: `skill_city_exp_counts` (D9, checked against `top_skills`) and `data/samples/salary_predictions_sample.csv` (D13).
- **D19:** a fresh end-to-end run follows the *Running it* commands above from an empty HDFS and MongoDB.
