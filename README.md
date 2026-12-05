# Job Market & Skill Demand Analytics

Big Data Analytics project analysing Indian technology job postings: which
skills are in demand, where hiring happens, how pay relates to experience,
what salary can be predicted from a posting, and how skills cluster together.

Pipeline: **HDFS → Spark cleaning → Hive analytics → Spark MLlib → GraphX →
MongoDB → Streamlit dashboard**

Team: Preethi (analytics, ML, report) · Pragna (data engineering) ·
Nishanth (dashboard, visualisation)

See **RUNBOOK.md** for the day-by-day commands (D1 to D20). This file is the
quick reference.

![Pipeline architecture](data/docs/architecture/architecture.svg)

How it fits together, stage by stage, with every HDFS path and MongoDB collection:
**[data/docs/d18-architecture.md](data/docs/d18-architecture.md)**. The diagram is editable
in draw.io: `data/docs/architecture/architecture.drawio`.

---

## Setup

```bash
git clone <your-repo-url> job-market-analysis
cd job-market-analysis

python3 -m venv .venv
source .venv/bin/activate              # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

If pip refuses to install into the system Python on a lab machine:

```bash
pip install --break-system-packages -r requirements.txt
```

Put the dataset at `data/raw/jobs.csv`, or point at it anywhere:

```bash
export JOBS_CSV=/path/to/your/dataset.csv
```

No dataset yet? Generate a realistic stand-in so the pipeline runs today:

```bash
python3 src/make_sample_data.py --rows 5000
```

## Check the dataset is understood before anything else

```bash
python3 src/config.py
```

This prints how each of your CSV's headers maps to the canonical names the
code uses. If a column shows `(not found)` and you need it, add its real
header to `COLUMN_ALIASES` in `src/config.py`. That one file is what lets the
whole pipeline work on a different job-market CSV without edits anywhere else.

## Run the whole thing locally

Each step prints what it produced and where.

```bash
# D1-D2  understand and document the data
python3 src/make_data_dictionary.py           # -> data/docs/data-dictionary.md
python3 src/profile_data.py                   # -> data/docs/data-quality-notes.md

# D4-D5  verify the parsing rules, export the skills dictionary
python3 src/test_parse_rules.py               # 37 assertions, must pass
python3 src/skills.py --export-dictionary     # -> data/docs/skills-dictionary.csv

# D5  clean raw CSV into Parquet
python3 src/clean_jobs_spark.py \
    --input data/raw/jobs.csv --output out/jobs_clean --local

# D6-D8  the batch analytics (same SQL as Hive, run by Spark SQL)
python3 src/run_queries_local.py              # -> out/results/*.csv

# D10  findings note
python3 src/generate_findings.py              # -> data/docs/findings-d10.md

# D11-D13  salary model and comparison
python3 src/train_salary.py --input out/jobs_clean --local
python3 src/train_salary.py --input out/jobs_clean --local --tune   # slower, D12

# D14-D15  skill network
python3 src/skill_graph.py --input out/jobs_clean --local

# D18-D19  build the report with real numbers in place
python3 src/generate_report.py                # -> report/final-report.md

# dashboard
python3 src/load_results.py                   # into MongoDB (optional)
streamlit run src/dashboard/app.py
```

## Run on the cluster

No cluster yet? `cluster/README.md` sets up single-node Hadoop 3.4 + Spark 3.5
on YARN in about ten minutes, no admin rights or Docker needed:

```bash
bash cluster/setup_cluster.sh && source cluster/env.sh
bash cluster/start_cluster.sh && bash cluster/smoke_test.sh
```

The whole batch pipeline, raw CSV to HDFS to Spark and MapReduce on YARN to
MongoDB, is one command (D10, details in `data/docs/d10-pipeline.md`):

```bash
bash run_pipeline.sh            # every step, with the D3-D5 checks as gates
bash run_pipeline.sh --quick    # faster demo run
```

Or step by step:

```bash
# load the raw file into HDFS
hdfs dfs -mkdir -p /user/hive/warehouse/jobs_raw
hdfs dfs -put -f data/raw/jobs.csv /user/hive/warehouse/jobs_raw/

# create the Hive tables and check the row count
hive -f src/hive_ddl.sql

# clean on YARN
spark-submit --master yarn --deploy-mode client \
    --num-executors 4 --executor-memory 2G \
    --py-files src/config.py,src/parse_rules.py,src/skills.py \
    src/clean_jobs_spark.py \
    --input hdfs:///user/hive/warehouse/jobs_raw \
    --output hdfs:///user/hive/warehouse/jobs_clean

# register the cleaned Parquet, then run the analytics
hive -e "USE jobmarket; MSCK REPAIR TABLE jobs_clean; SELECT COUNT(*) FROM jobs_clean;"
hive -f src/hive_queries.sql

# model and graph
spark-submit --master yarn --deploy-mode client \
    --py-files src/config.py,src/parse_rules.py,src/skills.py \
    src/train_salary.py --input hdfs:///user/hive/warehouse/jobs_clean --tune

spark-submit --master yarn --deploy-mode client \
    --py-files src/config.py,src/parse_rules.py,src/skills.py \
    src/skill_graph.py --input hdfs:///user/hive/warehouse/jobs_clean
```

`--py-files` is not optional on the cluster: without it the executors cannot
import `parse_rules` and the job fails on its first task.

## Dashboard

Four views, all on the pipeline's results in MongoDB, with the committed
copies in `data/docs/results/` as a fallback so it opens on any laptop.
Full guide: [`data/docs/dashboard/user-guide.md`](data/docs/dashboard/user-guide.md).

```bash
python src/load_results.py --results data/docs/results   # once: results into MongoDB
streamlit run src/dashboard/app.py                       # http://localhost:8501
```

| | |
|---|---|
| ![Skills](data/docs/dashboard/screenshots/1-skills.png) | ![Locations, Pune picked](data/docs/dashboard/screenshots/2-locations-pune.png) |
| **Skills**: most demanded, demand against pay, best paid | **Locations**: postings and pay by city (Pune picked) |
| ![Salary, 6-10 years picked](data/docs/dashboard/screenshots/3-salary-6-10.png) | ![Skill graph](data/docs/dashboard/screenshots/4-skill-graph.png) |
| **Salary**: by experience and role, the model, Predict | **Skill graph**: interactive network, PageRank, clusters |

Before a demo, three checks say the numbers on screen are the pipeline's:

```bash
python src/dashboard/check_mongo.py      # 17 of 17 collections present and well-formed
python src/dashboard/audit.py            # 20 of 20: collections agree, screen agrees
python src/dashboard/test_dashboard.py   # every chart checked against its collection
```

## Repository layout

| Path | Day | What it is |
|------|-----|------------|
| `src/config.py` | — | Column mapping and paths. Change here when the dataset changes. |
| `src/make_sample_data.py` | — | Generates realistic test data. |
| `src/make_data_dictionary.py` | D1 | Writes the data dictionary. |
| `src/profile_data.py` | D2 | Missing values, duplicates, salary and experience formats. |
| `src/hdfs_load.py` | D2 | Pragna: raw CSV and Hive-safe copy into HDFS, verified, blocks and replication report. |
| `src/spark_read_check.py` | D3 | Pragna: Spark on YARN reads both HDFS copies; schema and row-count checks. |
| `src/hive_ddl.sql` | D3, D5 | External tables over raw CSV and cleaned Parquet, with row-count checks. |
| `src/parse_rules.py` | D4 | Salary and experience parsing rules. |
| `src/test_parse_rules.py` | D4 | 37 assertions over those rules. |
| `src/skills.py` | D5 | Skills dictionary, canonicalisation, co-occurrence pairs. |
| `src/clean_jobs_spark.py` | D5 | Raw to cleaned Parquet. |
| `src/normalise.py` | D4, D7 | Title and city rules, shared by Spark and MapReduce. |
| `src/clean_audit.py` | D4 | Pragna: checks every cleaning step on YARN. |
| `src/parquet_check.py` | D5 | Pragna: the Parquet against the Hive schema, skills coverage. |
| `src/mapreduce/` | D6-D7 | Pragna: Hadoop Streaming mappers and reducers. |
| `src/mr_skill_counts.py` | D6 | Pragna: MapReduce skill counts on YARN, checked against Spark. |
| `src/mr_role_city_counts.py` | D7 | Pragna: MapReduce role, city and role x city counts. |
| `src/location_salary_spark.py` | D8 | Pragna: salary mean and median by city in Spark. |
| `src/load_mongo_spark.py` | D9 | Pragna: all results into MongoDB with the Spark connector, checked there. |
| `src/run_pipeline.py`, `run_pipeline.sh` | D10 | Pragna: the whole pipeline in one repeatable run. |
| `src/hive_queries.sql` | D6-D9 | Batch analytics and the reconciliation join. |
| `src/run_queries_local.py` | D6-D8 | Runs that same SQL via Spark SQL, no cluster needed. |
| `src/reconcile_counts.py` | D9 | Hive versus MapReduce counts, with likely causes. |
| `src/generate_findings.py` | D10 | Findings note from the real results. |
| `src/train_salary.py` | D11-D13 | LR, RF and GBT; comparison; saves the chosen model. |
| `src/ml_features.py` | D11 | Pragna: ML features and a fixed train/test split on YARN. |
| `src/ml_pipeline.py` | D12 | Pragna: the fitted feature pipeline (indexer, one-hot, assembler), saved. |
| `src/salary_model.py` | D13 | Pragna: chooses and saves the salary model; predictions into MongoDB. |
| `src/skill_pairs_spark.py` | D14 | Pragna: skill co-occurrence pairs with counts and lift, into HDFS. |
| `src/skill_graph.py` | D14-D15 | Graph, PageRank, clusters, written insights. |
| `src/skill_graph_export.py` | D15 | Pragna: the skill graph with PageRank and clusters into MongoDB. |
| `src/scala/SkillGraphX.scala` | D14 | The GraphX implementation in Scala. |
| `src/stream_jobs_kafka.py` | D16 | Optional Kafka producer and streaming consumer. |
| `src/stream_postings.py` | D16 | Pragna: Kafka producer and Spark Structured Streaming consumer into HDFS and MongoDB. |
| `src/spark_profile.py` | D17 | Pragna: reads Spark event logs, the numbers behind the Spark UI. |
| `src/perf_tuning.py` | D17 | Pragna: partitioning and caching, before and after timings. |
| `src/architecture.py` | D18 | Pragna: the architecture diagram (draw.io, SVG, PNG) and pipeline doc, checked against the cluster. |
| `src/load_results.py` | — | Results into MongoDB for the dashboard. |
| `src/dashboard/app.py` | D3 | Nishanth: dashboard entry point: sidebar, filters, headline, views. |
| `src/dashboard/views/` | D3-D15 | Nishanth: Skills, Locations, Salary (with Predict), Skill graph. |
| `src/dashboard/store.py` | D3, D5 | Nishanth: data access, MongoDB first, result files second. |
| `src/dashboard/charts.py` | D4-D14 | Nishanth: every Plotly chart and the PyVis network. |
| `src/dashboard/filters.py` | D8 | Nishanth: role, city and experience filters. |
| `src/dashboard/predict.py` | D11-D13 | Nishanth: Predict Salary form checks and estimate. |
| `src/dashboard/check_mongo.py` | D2 | Nishanth: the dashboard's collections, checked in MongoDB. |
| `src/dashboard/test_dashboard.py` | D3-D15 | Nishanth: every view and chart checked against its data. |
| `src/dashboard/audit.py` | D10 | Nishanth: collections agree with each other and with the screen. |
| `src/dashboard/walkthrough.py` | D17 | Nishanth: the user-test tasks, done by script. |
| `src/generate_report.py` | D18-D19 | Builds the report with real numbers. |
| `package_submission.sh` | D20 | Checks every deliverable, then zips the submission. |

## Decisions worth knowing before reading the code

**Undisclosed salary is NULL, never zero.** Roughly a third to a half of
postings do not state pay. Filling zero would drag every average down and
teach the model a value that does not exist. The consequence is that salary
results describe the disclosing subset, which is stated wherever they appear.

**Salary is normalised to annual rupees.** `2,00,000 - 4,00,000 PA.`,
`10 - 15 LPA`, `Rs 3.5 - 6 Lakhs P.A.` and `50,000 /month` all become the same
kind of number. The rules are in one file and tested.

**Skills are canonicalised before counting.** `JS`, `Java Script` and
`javascript` are one skill, and `Java` is a different one. Aliases are matched
longest-first so `Java` cannot match inside `JavaScript`. Without this step
every count and graph node splits across spellings.

**The model trains on log(salary).** Advertised pay is right-skewed, so on the
rupee scale a few senior roles dominate the error. Metrics are reported back
in rupees so they stay readable.

**Skill pairs are ranked by lift, not frequency.** Frequency just re-lists the
popular skills, because common skills pair with everything. Lift asks whether
two skills co-occur more than their individual popularity predicts, which is
what "these go together" actually means.

**The dashboard never queries Hive.** Results are precomputed into small
collections, so pages load instantly in front of examiners.

## Troubleshooting

| Symptom | Cause and fix |
|---------|---------------|
| `ModuleNotFoundError: No module named 'parse_rules'` | Spark executors cannot see the helpers. Add `--py-files src/config.py,src/parse_rules.py,src/skills.py`. |
| `OutOfMemoryError` during PageRank | Iterative plans grow without bound. The code calls `localCheckpoint()` each iteration; if you edited that out, put it back. |
| Hive `jobs_raw` row count is wrong | `skip.header.line.count` or the SERDE separator is off, or the HDFS directory holds more than one file. |
| `SELECT * FROM jobs_clean` returns nothing | Parquet was written outside Hive. Run `MSCK REPAIR TABLE jobs_clean;`. |
| Every salary is NULL | The salary column was not recognised. Run `python3 src/config.py` and check the mapping. |
| Model R² looks implausibly high (> 0.95) | You are probably still on `make_sample_data.py` output, which has a deterministic salary formula. Real data gives much lower R². |
| Dashboard shows "No results found" | Run the cleaning job and `run_queries_local.py` first. |
| `pip` refuses to install | Add `--break-system-packages`, or use a virtualenv. |

## Licence and data

Code is coursework, free to reuse with attribution. The dataset keeps its
original licence; cite it in the report's references with its source URL and
access date.
