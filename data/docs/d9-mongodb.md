# D9 — Results into MongoDB (Pragna)

Generated 05 December 2026, 23:21 by `src/load_mongo_spark.py`. Status: **done**, 8/8 checks passed.

Spark writes every batch result, from MapReduce, Spark and Spark SQL, into MongoDB through the **MongoDB Spark connector**. The dashboard reads these small collections instead of running Hive queries while the examiners wait.

## MongoDB on the cluster

| | |
|---|---|
| Server | MongoDB 8.0.38, from the official tarball in `~/bigdata/mongodb`, run as the current user (no Homebrew, no admin, no Docker) |
| Address | `mongodb://localhost:27017`, database `jobmarket`, listening on 127.0.0.1 only |
| Data and log | `~/bigdata/data/mongodb`, `~/bigdata/logs/mongodb/mongod.log` |
| Memory | WiredTiger cache capped at 1 GB (`--wiredTigerCacheSizeGB 1`); by default it takes half the RAM, which YARN's containers need |
| Start and stop | `cluster/start_cluster.sh` and `stop_cluster.sh`, with Hadoop |
| Install | `cluster/setup_cluster.sh` downloads it and checks its SHA-256 |
| Spark connector | `mongo-spark-connector_2.12` 10.7.0 with the MongoDB Java driver 5.1.4, five jars in `~/bigdata/jars`, passed with `--jars "$MONGO_SPARK_JARS"` |
| This run | Spark 3.5.10 on `yarn`, application `application_1796410176245_0131`, 72 s in total |

## Collections

One collection per result table, named as `src/load_results.py` names them, so Nishanth's dashboard needs no change. Each run **replaces** the collections (`mode("overwrite")`), so re-running never leaves duplicates; every document carries `_loaded_at` (2026-12-05 17:51:02 UTC for this run).

| Collection | Documents | Source | Fields | Index |
|---|---|---|---|---|
| `mr_city_counts` | 1,271 | MapReduce (D6-D7): `/user/hive/warehouse/mr_city_counts` | `city`, `posting_count` | posting_count descending |
| `mr_role_city_counts` | 72,405 | MapReduce (D6-D7): `/user/hive/warehouse/mr_role_city_counts` | `role`, `city`, `posting_count` | posting_count descending |
| `mr_role_counts` | 52,327 | MapReduce (D6-D7): `/user/hive/warehouse/mr_role_counts` | `role`, `posting_count` | posting_count descending |
| `mr_skill_counts` | 138 | MapReduce (D6-D7): `/user/hive/warehouse/mr_skill_counts` | `skill`, `posting_count` | posting_count descending |
| `location_salary` | 1,271 | Spark (D8): `/user/hive/warehouse/res_location_salary` | `city`, `posting_count`, `pct_of_postings`, `salary_sample_size`, `pct_disclosed`, `avg_salary` … | median_salary descending |
| `skill_city_exp_counts` | 24,785 | Spark (D9, for the dashboard's filters): `/user/hive/warehouse/jobs_clean` | `skill`, `city`, `exp_band`, `posting_count`, `salary_sample_size`, `avg_salary` | skill; city + exp_band |
| `city_demand` | 1,271 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_city_demand.csv` | `city`, `posting_count`, `pct_of_postings`, `avg_salary`, `median_salary`, `salary_sample_size` … | posting_count descending |
| `exp_vs_salary` | 6 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_exp_vs_salary.csv` | `exp_band`, `posting_count`, `salary_sample_size`, `avg_salary`, `median_salary`, `p25_salary` … | — |
| `feature_importance` | 446 | Spark SQL (Preethi's D6-D8 queries): `out/results/feature_importance.csv` | `feature`, `importance`, `model` | — |
| `headline` | 1 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_headline.csv` | `total_postings`, `total_companies`, `total_cities`, `distinct_roles`, `postings_with_salary`, `pct_salary_disclosed` … | — |
| `role_city_salary` | 75 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_role_city_salary.csv` | `role`, `city`, `posting_count`, `avg_salary` | — |
| `salary_by_exp_year` | 26 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_salary_by_exp_year.csv` | `years_experience`, `posting_count`, `avg_salary`, `median_salary` | — |
| `salary_by_role` | 324 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_salary_by_role.csv` | `role`, `posting_count`, `salary_sample_size`, `avg_salary`, `p25_salary`, `median_salary` … | avg_salary descending |
| `skill_premium` | 119 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_skill_premium.csv` | `skill`, `n`, `avg_salary`, `premium_vs_overall`, `premium_pct` | avg_salary descending |
| `top_companies` | 50 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_top_companies.csv` | `company`, `posting_count`, `avg_salary`, `cities` | — |
| `top_skills` | 138 | Spark SQL (Preethi's D6-D8 queries): `out/results/res_top_skills.csv` | `skill`, `posting_count`, `pct_of_postings`, `avg_salary`, `salary_sample_size`, `avg_experience_required` | posting_count descending |
| `meta` | 1 | this job | `_id: "last_load"`, `loaded_at`, `collections`, `sources` | — |

Preethi's Spark SQL tables were re-computed for this load: her `src/run_queries_local.py` ran the queries in `src/hive_queries.sql` over the current D5 Parquet (20 s). Her committed copies in `data/docs/results/` still come from the older 88,171-row cleaning.

### What a document looks like

`location_salary`:

```json
{"city": "Bengaluru", "posting_count": 15648, "pct_of_postings": 17.76, "salary_sample_size": 3744, "pct_disclosed": 23.9, "avg_salary": 884175.0, "median_salary": 462500.0, "median_salary_approx": 462500.0, "p25_salary": 325000.0, "p75_salary": 1080000.0, "min_salary": 50000.0, "max_salary": 25000000.0, "stddev_salary": 1070312.0, "mean_to_median": 1.91, "avg_experience": 6.33, "hiring_companies": 3456, "reliable": true}
```

`mr_role_city_counts`:

```json
{"role": "Senior Software Engineer", "city": "Bengaluru", "posting_count": 83}
```

`top_skills`:

```json
{"skill": "Sales", "posting_count": 15440, "pct_of_postings": 20.08, "avg_salary": 520847, "salary_sample_size": 8037, "avg_experience_required": 4.56}
```

## How the connector writes

```python
df.withColumn("_loaded_at", lit(now))
  .write.format("mongodb").mode("overwrite")
  .option("database", "jobmarket").option("collection", name).save()
```

The connector inserts rows in batches over one connection per partition; `overwrite` drops the collection first. Each table is written as **one partition, in its ranked order**: MongoDB returns documents in the order they were stored when a reader does not sort, and the dashboard's tables do not sort, so a parallel write that interleaved partitions put 9-posting towns at the top of the city table (found when checking the dashboard in D10). The largest collection is 72k documents, so one writer costs nothing. The connector only reads and writes documents, so the indexes and the `meta` document go through the MongoDB Java driver it ships with, called from the Spark driver.

## Checks

All checks read the database itself, not the files that were loaded.

| Check | Result | Detail |
|---|---|---|
| SQL results re-run on the current data | PASS | headline.total_postings = 88,089 = D5 Parquet rows |
| Every collection holds exactly its source rows | PASS | 16 collections, 154,653 documents, all from this run |
| Every value survives the round trip | PASS | read back through the connector and compared row by row with the source: 0 differences |
| The dashboard's batch collections are all there | PASS | 7 of 7: headline, top_skills, skill_premium, city_demand, salary_by_role, exp_vs_salary, salary_by_exp_year |
| Skill counts: Spark SQL = MapReduce, in MongoDB | PASS | top_skills vs mr_skill_counts: 138 of 138 skills identical |
| City and role counts: Spark SQL = MapReduce, in MongoDB | PASS | city_demand vs mr_city_counts: 1271 of 1271 cities; salary_by_role vs mr_role_counts: 324 of 324 roles |
| City salaries: Spark (D8) = Spark SQL, in MongoDB | PASS | location_salary vs city_demand: posting_count and avg_salary identical in 1271 of 1271 cities |
| Skills by city and band add up to top_skills, in MongoDB | PASS | skill_city_exp_counts (24,785 documents) summed over city and band: posting_count and salary_sample_size equal top_skills for 138 of 138 skills, average pay within ₹1 |

Checks 5–7 are the D9 reconciliation done on the data the dashboard will show: three different engines (Hadoop MapReduce, Spark DataFrames and Spark SQL) computed these numbers independently from the same cleaned postings, and they agree exactly.

## Dashboard coverage

`src/dashboard/app.py` reads 14 collections. The 7 batch-analytics ones are filled. Not yet in MongoDB: `industry_demand`. The skill graph and salary model collections come with D11–D15; until then the dashboard's graph and model tabs show a "run this step" warning. `industry_demand` stays empty: its query exists, but this dataset has no industry column, so it returns no rows and the dashboard hides that section.

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit --jars "$MONGO_SPARK_JARS" src/load_mongo_spark.py
```

Look inside with Spark (no extra tools needed):

```bash
pyspark --jars "$MONGO_SPARK_JARS" --conf spark.mongodb.read.connection.uri=$MONGO_URI
>>> spark.read.format("mongodb").option("database", "jobmarket") \
...     .option("collection", "location_salary").load().orderBy("median_salary", ascending=False).show()
```

## Hand-off

- **Nishanth (dashboard):** everything is in `mongodb://localhost:27017`, database `jobmarket`, under the names the dashboard already uses, plus `location_salary` (D8: exact median, quartiles, `reliable` flag) and the four `mr_*` count collections. The dashboard needs `pymongo` to connect (`pip3 install --user pymongo`); without it, it falls back to the CSVs in `out/results/`.
- **Preethi:** her tables in MongoDB are already re-computed on the 88,089-row data. Re-run `python3 src/run_queries_local.py` and commit `data/docs/results/` so the repo matches. Her D9 reconciliation (Hive vs MapReduce skill counts) is check 5: all match.
- **D10:** one `spark-submit` sequence runs the whole pipeline, HDFS to Spark to MongoDB.
