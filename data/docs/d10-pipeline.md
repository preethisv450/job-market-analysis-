# D10 — The whole pipeline in one repeatable run (Pragna)

Generated 05 December 2026, 01:22 by `src/run_pipeline.py` from run `run_20261205_005951`. Status: **done**, 10/10 steps, 18.3 minutes.

One command takes the raw CSV through HDFS, Spark and MapReduce on YARN into MongoDB, where the dashboard reads it:

```bash
bash run_pipeline.sh
```

```
data/raw/jobs.csv ──D2──> HDFS landing + Hive-safe copy
                           │ D3  Spark reads both, checks schema and rows
                           │ D4–D5  Spark cleans ──> Parquet (jobs_clean)  ◄─ audited (D4), schema-checked (D5)
                           ├─ D6–D7  MapReduce: skill, role, city counts ──> warehouse TSV
                           ├─ D8  Spark: salary by city ──> res_location_salary Parquet
                           └─ D9  Spark SQL results + all of the above ──> MongoDB jobmarket ──> dashboard
```

## The run

| # | Day | Step | Engine | Time | Result |
|---|---|---|---|---|---|
| 1 | D1 | Start HDFS, YARN, history server and MongoDB | Hadoop | 7 s | ok |
| 2 | D2 | Land the raw CSV and its Hive-safe copy in HDFS | HDFS | 47 s | ok |
| 3 | D3 | Read both copies with Spark, check schema and row count (check) | Spark on YARN | 71 s | ok |
| 4 | D4–D5 | Clean, parse, canonical skills, write Parquet | Spark on YARN | 144 s | ok |
| 5 | D4 | Audit every cleaning step (check) | Spark on YARN | 144 s | ok |
| 6 | D5 | Check the Parquet against the Hive schema (check) | Spark on YARN | 58 s | ok |
| 7 | D6 | MapReduce skill counts | MapReduce on YARN | 226 s | ok |
| 8 | D7 | MapReduce role, city and role x city counts | MapReduce on YARN | 250 s | ok |
| 9 | D8 | Salary mean and median by city | Spark on YARN | 39 s | ok |
| 10 | D9 | Spark SQL results, then everything into MongoDB | Spark + MongoDB | 114 s | ok |
| | | **Total** | | **18.3 min** | |

Every step is the script that did that day's work, unchanged, so the pipeline and the day-by-day evidence cannot drift apart. Steps marked *check* only verify: they re-run the D3–D5 audits as gates, so a bad input stops the run before anything reaches MongoDB. `--quick` skips them, and the raw-row comparison jobs in D6–D7, for a faster demo run.

## What came out

| | |
|---|---|
| Cleaned postings | 88,089 |
| Companies | 18,559 |
| Cities | 1,271 |
| Distinct roles | 52,327 |
| Postings with a salary | 32,968 |
| Median salary (INR a year) | 420,000 |
| Results fingerprinted | 14 tables, 129,422 rows |

## Repeatable

This run's results were compared with the previous complete run, `run_20261205_004143`: every result table is hashed by content (rows sorted, so part-file order and timestamps do not count).

**14 of 14 results identical**.

| Result | Rows | Fingerprint | Same as previous run |
|---|---|---|---|
| `HDFS /user/hive/warehouse/mr_skill_counts` | 138 | `8833b70c117aaf97` | yes |
| `HDFS /user/hive/warehouse/mr_role_counts` | 52,327 | `e31b231a05998b03` | yes |
| `HDFS /user/hive/warehouse/mr_city_counts` | 1,271 | `855b2d599163972e` | yes |
| `HDFS /user/hive/warehouse/mr_role_city_counts` | 72,405 | `276805eb6e0a0623` | yes |
| `out/results/res_city_demand.csv` | 1,271 | `a28d5aa8b2c906f0` | yes |
| `out/results/res_exp_vs_salary.csv` | 6 | `fff71ff88d509648` | yes |
| `out/results/res_headline.csv` | 1 | `21533d79a4d0921b` | yes |
| `out/results/res_location_salary.csv` | 1,271 | `8dc431c98c2f491d` | yes |
| `out/results/res_role_city_salary.csv` | 75 | `19b76653e36252b5` | yes |
| `out/results/res_salary_by_exp_year.csv` | 26 | `bd114bb9d70d240c` | yes |
| `out/results/res_salary_by_role.csv` | 324 | `7e52797ec87cf052` | yes |
| `out/results/res_skill_premium.csv` | 119 | `71e194964f1395f9` | yes |
| `out/results/res_top_companies.csv` | 50 | `4b905d75e3371d35` | yes |
| `out/results/res_top_skills.csv` | 138 | `3d29a9e8e49900e7` | yes |

Identical output from a fresh run means nothing depends on leftovers from the last one: every step overwrites its outputs (HDFS directories, Parquet, MongoDB collections) instead of appending, and the cleaning keeps the same row whenever it has a choice.

## On the dashboard

The D10 milestone is the dashboard showing real data. After this run, Nishanth's Streamlit dashboard (`src/dashboard/app.py`) reports *reading from MongoDB* and shows the pipeline's numbers: 88,089 postings, 1,271 cities, median salary ₹4.2 L. Its three batch-analytics tabs all draw from the collections this run loaded:

| Tab | Charts | Collections |
|---|---|---|
| Skills in demand | most demanded skills, highest-paying skills, demand against pay | `top_skills`, `skill_premium` |
| Locations & roles | postings and median salary by city, salary by role | `city_demand`, `salary_by_role` |
| Experience & salary | salary by experience band and by year of experience | `exp_vs_salary`, `salary_by_exp_year` |

Checking it found one problem, fixed in `src/load_mongo_spark.py`: the dashboard's tables show documents in the order MongoDB stored them, and the connector's parallel write had interleaved partitions, so the city table opened on 9-posting towns instead of Bengaluru. Each collection is now written by one task in its ranked order. Re-running from D9 (`--from d9`) gave the same 14 results, identical, in the right order.

The dashboard caches each collection for 5 minutes (`st.cache_data(ttl=300)`), so after a pipeline run it shows the new data within 5 minutes, or at once after a restart:

```bash
python3 -m streamlit run src/dashboard/app.py    # http://localhost:8501
```

## Using it

| Command | Does |
|---|---|
| `bash run_pipeline.sh` | Everything, with every check (the D10 run above) |
| `bash run_pipeline.sh --quick` | Skips the check-only steps and the raw-row jobs |
| `bash run_pipeline.sh --from d6` | Resumes at a step after a failure is fixed |
| `bash run_pipeline.sh --list` | Lists the step ids |

Each run writes `out/pipeline/run_<timestamp>/`: a log per step (the full command and its output), each step's report, and `summary.json` with timings and fingerprints. On a failure the run stops at that step, prints the end of its log, and says how to resume.

## Hand-off

- **Nishanth (dashboard):** after `bash run_pipeline.sh`, MongoDB `jobmarket` holds every batch collection the dashboard reads: one command before the demo refreshes them all.
- **Preethi:** her Spark SQL queries run inside step D9 on the fresh Parquet each time, so the dashboard's tables always match the cleaned data.
- **Next (D11):** ML features and the train/test split read the same Parquet this pipeline writes.
