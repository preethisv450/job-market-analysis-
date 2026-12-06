# D19 — A fresh end-to-end run from scratch (Pragna)

Generated 06 December 2026, 10:57 by `src/fresh_run.py`. Code: `b9340c5 D18: architecture diagram and pipeline docs; deliver skill_city_exp_counts and predictions sample` (branch `feature/pragna-d18-architecture`). **NOT all 4 of 5 checks pass.**

## What "from scratch" meant

1. **Code:** a new `git clone` of the committed code (167 tracked files) into `~/bigdata/tmp/d19 fresh clone/`, a path with a space in it like the team's checkouts. Only the git-ignored Kaggle file `data/raw/jobs.csv` was copied in; no `out/`, no caches, nothing from this laptop's working copy.
2. **Cluster:** stopped, set up again from the clone's `cluster/setup_cluster.sh` (1 s, nothing downloaded: every component was already installed and checksummed), and started with its `start_cluster.sh` (39 s). Running: DataNode, HistoryServer, JobHistoryServer, Kafka, NameNode, NodeManager, ResourceManager, and MongoDB.
3. **Data:** every HDFS folder the project writes (`/data/jobmarket`, `/user/hive/warehouse`) and all 27 MongoDB collections were moved into a backup, so the pipeline started from an empty HDFS and an empty `jobmarket` database. The raw file was landed again by D2.
4. **Run:** `bash run_pipeline.sh --stream` in the clone: all 16 steps, including the D16 Kafka stream.

## Result

| Check | Result | Detail |
|---|---|---|
| Every pipeline step passes, from the clean clone | PASS | 16 of 16 steps, 29.2 min |
| Every result identical to the last run on the old data | PASS | 18 of 18 results identical to `run_20261205_213921`; new since then: out/results/skill_city_exp_counts.csv |
| MongoDB rebuilt: the same collections, the same counts | PASS | 27 collections, 247,984 documents; every count equal to before except stream_batches 18 → 19, feature_importance 446 → 447, which vary between any two runs (below); the same model chosen (Random Forest) with the same settings |
| The run changes no tracked file | **FAIL** | changed: ['M data/docs/d10-pipeline.md'] |
| The dashboard's collections pass Nishanth's check | PASS | 19 of 19 collections pass `src/dashboard/check_mongo.py` |

## The run, step by step

Pipeline run `run_20261206_102653` in the clone, 29.2 minutes. The last column is the same step in `run_20261205_213921` (the D17 tuned run, on the data that was there before).

| # | Day | Step | Time | Result | Previous run |
|---|---|---|---:|---|---:|
| 1 | D1 | Start HDFS, YARN, history server and MongoDB | 4 s | ok | 9 s |
| 2 | D2 | Land the raw CSV and its Hive-safe copy in HDFS | 21 s | ok | 21 s |
| 3 | D3 | Read both copies with Spark, check schema and row count | 35 s | ok | 31 s |
| 4 | D4–D5 | Clean, parse, canonical skills, write Parquet | 61 s | ok | 59 s |
| 5 | D4 | Audit every cleaning step | 71 s | ok | 74 s |
| 6 | D5 | Check the Parquet against the Hive schema | 46 s | ok | 47 s |
| 7 | D6 | MapReduce skill counts | 159 s | ok | 160 s |
| 8 | D7 | MapReduce role, city and role x city counts | 199 s | ok | 192 s |
| 9 | D8 | Salary mean and median by city | 30 s | ok | 30 s |
| 10 | D9 | Spark SQL results, then everything into MongoDB | 76 s | ok | 81 s |
| 11 | D11 | ML features and the train/test split | 40 s | ok | 47 s |
| 12 | D12 | Fit and save the ML feature pipeline | 47 s | ok | 51 s |
| 13 | D13 | Choose and save the salary model, predictions into MongoDB | 611 s | ok | 690 s |
| 14 | D14 | Skill co-occurrence pairs with counts and lift | 34 s | ok | 36 s |
| 15 | D15 | Skill graph with PageRank and clusters into MongoDB | 55 s | ok | 56 s |
| 16 | D16 | Kafka stream of new postings into HDFS and MongoDB | 264 s | ok | – |

## Same results as before

Every result the pipeline produces is fingerprinted by content (rows sorted, so file order does not count). The fresh run against the last run on the old data:

| Result | Rows | Same as before |
|---|---:|---|
| `HDFS /user/hive/warehouse/mr_skill_counts` | 138 | yes |
| `HDFS /user/hive/warehouse/mr_role_counts` | 52,327 | yes |
| `HDFS /user/hive/warehouse/mr_city_counts` | 1,271 | yes |
| `HDFS /user/hive/warehouse/mr_role_city_counts` | 72,405 | yes |
| `out/results/res_city_demand.csv` | 1,271 | yes |
| `out/results/res_exp_vs_salary.csv` | 6 | yes |
| `out/results/res_headline.csv` | 1 | yes |
| `out/results/res_location_salary.csv` | 1,271 | yes |
| `out/results/res_role_city_salary.csv` | 75 | yes |
| `out/results/res_salary_by_exp_year.csv` | 26 | yes |
| `out/results/res_salary_by_role.csv` | 324 | yes |
| `out/results/res_skill_premium.csv` | 119 | yes |
| `out/results/res_top_companies.csv` | 50 | yes |
| `out/results/res_top_skills.csv` | 138 | yes |
| `out/results/skill_city_exp_counts.csv` | 24,785 | new since then |
| `out/skill_pairs.csv` | 3,135 | yes |
| `out/graph/skill_clusters.csv` | 3 | yes |
| `out/graph/skill_edges.csv` | 3,135 | yes |
| `out/graph/skill_nodes.csv` | 137 | yes |

MongoDB, collection by collection, before (moved to the backup) and after (rebuilt by the fresh run):

| Collection | Before | After |
|---|---:|---:|
| `city_demand` | 1,271 | 1,271 |
| `exp_vs_salary` | 6 | 6 |
| `feature_importance` | 446 | 447 |
| `graph_run` | 1 | 1 |
| `headline` | 1 | 1 |
| `location_salary` | 1,271 | 1,271 |
| `meta` | 1 | 1 |
| `model_metrics` | 3 | 3 |
| `model_run` | 1 | 1 |
| `mr_city_counts` | 1,271 | 1,271 |
| `mr_role_city_counts` | 72,405 | 72,405 |
| `mr_role_counts` | 52,327 | 52,327 |
| `mr_skill_counts` | 138 | 138 |
| `role_city_salary` | 75 | 75 |
| `salary_by_exp_year` | 26 | 26 |
| `salary_by_role` | 324 | 324 |
| `salary_predictions` | 88,089 | 88,089 |
| `skill_city_exp_counts` | 24,785 | 24,785 |
| `skill_clusters` | 3 | 3 |
| `skill_edges` | 3,135 | 3,135 |
| `skill_nodes` | 137 | 137 |
| `skill_premium` | 119 | 119 |
| `stream_batches` | 18 | 19 |
| `stream_live` | 1 | 1 |
| `stream_postings` | 1,940 | 1,940 |
| `top_companies` | 50 | 50 |
| `top_skills` | 138 | 138 |

## Problems found, and what was done

**1. A full pipeline run changed a committed file.** The check *the run changes no tracked file* failed: `bash run_pipeline.sh` rewrote `data/docs/d10-pipeline.md` at the end of every complete run, so any demo run left the working copy modified (and a later commit would quietly replace the D10 evidence).

*Done:* `src/run_pipeline.py` now writes each run's report into its own folder, `out/pipeline/run_<time>/pipeline.md`, like every step's report; `--doc data/docs/d10-pipeline.md` updates the committed one on purpose. Every other output of the run went to `out/`, HDFS or MongoDB, as the check showed. Not yet confirmed by a second full run (the laptop was at 8% battery): the next full run, or D20's rehearsal, shows it with `git status`.

**2. The MongoDB check was too strict.** It wanted every collection's size equal to before. Two differ between any two good runs: `stream_batches` (18 → 19: the same 2,200 messages arrived in one more micro-batch; `stream_postings` holds the same 1,940 postings) and `feature_importance` (446 → 447: the forest is not bit-identical between runs, so seven features with importance near 0.000001 came and went; the random forest was chosen again with the same settings, test R² 0.5819 against 0.5813).

*Done:* The check now leaves those two counts out, says why, and compares the stored postings and the chosen model and its settings instead. Re-checked on this run's data with `--recheck`: it passes.

## The backup

The data that was there before is kept, not deleted: HDFS `/backup/backup_d19_20261206_102603/` and MongoDB database `backup_d19_20261206_102603`. To put it back:

```bash
python3 src/fresh_run.py --restore backup_d19_20261206_102603
```

Since the fresh run rebuilt the same results, the backup is not needed. Removing it frees about 170 MB of HDFS and is a separate decision.

## Reproduce

```bash
source cluster/env.sh
git status                      # must be clean: the run clones the committed code
python3 src/fresh_run.py        # about 35 minutes
```

## Hand-off

- **D20 (rehearsal):** the commands that brought everything up here are the demo's: `bash cluster/start_cluster.sh`, then `python3 -m streamlit run src/dashboard/app.py`. A full `bash run_pipeline.sh` is not needed before the demo: the data is in HDFS and MongoDB.
- **Preethi and Nishanth:** a fresh clone plus the Kaggle CSV is enough to rebuild everything they read; nothing depends on files that live only on this laptop.
