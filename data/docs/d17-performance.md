# D17 — Performance tuning: partitioning and caching (Pragna)

Generated 05 December 2026, 22:08 by `src/perf_tuning.py`. Before: pipeline run `run_20261205_203353`; after: `run_20261205_213921`.

**Results**

- **Controlled measurement, the cleaning job (D4–D5): 90 s → 62 s (-32%),** median of 3 runs per set-up, set-ups interleaved, the same rows written in every set-up.
- **Whole pipeline, one run each: 41.4 → 26.4 minutes (-36%); the Spark steps 31.8 → 20.0 minutes (-37%).** This overstates the gain: the MapReduce steps, which D17 did not change, also ran 36% faster in the after run (548 → 352 s), so the laptop itself was faster then. The stage-level numbers below show which part is the tuning.
- **Every result is identical:** 18 of 18 result tables have the same content fingerprint before and after. The salary model chosen and its settings are the same.

The D17 task: tune performance with partitioning and caching, and compare run times. The method:

1. **Measure first.** A full pipeline run as it stood after D16, with the cluster settings it had then,
   and every Spark application's event log read back (the Spark UI's data) to see where the time goes.
2. **Change only what the measurements point at**, keeping the old behaviour behind a switch so
   each change can be timed on its own.
3. **Time each change alone** (the cleaning job and D13's tree models, several runs each), then the whole
   pipeline again, and **check that every result is identical**.

## Before and after, step by step

Seconds per step, the mean of 1 run before and 1 after (range in brackets).

| Step | Day | Engine | Before | After | Change |
|---|---|---|---:|---:|---:|
| Start HDFS, YARN, history server and MongoDB | D1 | Hadoop | 4 | 9 | +102% |
| Land the raw CSV and its Hive-safe copy in HDFS | D2 | HDFS | 24 | 21 | -10% |
| Read both copies with Spark, check schema and row count (check) | D3 | Spark on YARN | 50 | 31 | -39% |
| Clean, parse, canonical skills, write Parquet | D4–D5 | Spark on YARN | 111 | 59 | -47% |
| Audit every cleaning step (check) | D4 | Spark on YARN | 143 | 74 | -48% |
| Check the Parquet against the Hive schema (check) | D5 | Spark on YARN | 70 | 47 | -33% |
| MapReduce skill counts | D6 | MapReduce on YARN | 238 | 160 | -33% |
| MapReduce role, city and role x city counts | D7 | MapReduce on YARN | 310 | 192 | -38% |
| Salary mean and median by city | D8 | Spark on YARN | 67 | 30 | -54% |
| Spark SQL results, then everything into MongoDB | D9 | Spark + MongoDB | 158 | 81 | -49% |
| ML features and the train/test split | D11 | Spark on YARN | 71 | 47 | -34% |
| Fit and save the ML feature pipeline | D12 | Spark ML on YARN | 134 | 51 | -62% |
| Choose and save the salary model, predictions into MongoDB | D13 | Spark ML + MongoDB | 958 | 690 | -28% |
| Skill co-occurrence pairs with counts and lift | D14 | Spark on YARN | 37 | 36 | -4% |
| Skill graph with PageRank and clusters into MongoDB | D15 | Spark + MongoDB | 110 | 56 | -49% |
| **Whole pipeline** | | | **2483** | **1584** | **-36%** |

The Spark steps together went from 1908 s to 1202 s (-37%). The MapReduce steps (D6–D7) and the HDFS load (D2) were not changed: all 8 MapReduce jobs took 35–40% less time in the after run, which is the laptop running faster at that time, not the tuning. For the steps the D10 runs also timed, before any tuning, those runs took D4–D5 117 and 144 s, the audit 133 and 144 s, D9 136 and 114 s: the after times (59, 74 and 81 s) are well below all of them. D1 takes a few seconds longer because it now also starts the Spark History Server. One caveat on the before run: a short Python timing test ran on the same laptop during its D4 audit step, so that one step's before time may be a few seconds high (it took 133 and 144 s in the two D10 runs, 143 s here).

## What the Spark UI showed

Every Spark application writes an event log (`spark.eventLog.enabled`), which is what the Spark UI and the History Server display. `src/spark_profile.py` reads the same logs, so the numbers below can be compared run against run. Per pipeline step, summed over its Spark applications:

| Step | Apps | Executors up after | Stages | Tasks | Task time | Shuffle written | Slowest stage, before → after |
|---|---:|---:|---:|---:|---:|---:|---|
| Read both copies with Spark, check schema and row count | 1 | 15 → 13 s | 29 → 29 | 45 → 45 | 21 → 10 s | 55 → 55 MB | 3 s, 1 task → 3 s, 1 task |
| Clean, parse, canonical skills, write Parquet | 1 | 16 → 14 s | 35 → 33 | 93 → 190 | 270 → 119 s | 148 → 65 MB | 63 s, 5 tasks → 25 s, 8 tasks |
| Audit every cleaning step | 1 | 16 → 13 s | 141 → 140 | 829 → 656 | 342 → 140 s | 190 → 126 MB | 71 s, 16 tasks → 27 s, 8 tasks |
| Check the Parquet against the Hive schema | 1 | 17 → 14 s | 70 → 68 | 226 → 312 | 61 → 32 s | 137 → 70 MB | 4 s, 4 tasks → 3 s, 4 tasks |
| MapReduce skill counts | 1 | 1 → 1 s | 7 → 7 | 28 → 28 | 22 → 10 s | 0 → 0 MB | 2 s, 8 tasks → 1 s, 8 tasks |
| MapReduce role, city and role x city counts | 1 | 1 → 1 s | 28 → 28 | 121 → 121 | 34 → 24 s | 12 → 12 MB | 2 s, 8 tasks → 1 s, 8 tasks |
| Salary mean and median by city | 1 | 31 → 13 s | 25 → 25 | 84 → 84 | 45 → 18 s | 4 → 4 MB | 8 s, 4 tasks → 3 s, 4 tasks |
| Spark SQL results, then everything into MongoDB | 2 | 18 → 16 s | 243 → 243 | 854 → 854 | 298 → 81 s | 51 → 51 MB | 42 s, 4 tasks → 2 s, 4 tasks |
| ML features and the train/test split | 1 | 18 → 15 s | 119 → 119 | 530 → 530 | 58 → 34 s | 10 → 10 MB | 3 s, 4 tasks → 2 s, 4 tasks |
| Fit and save the ML feature pipeline | 1 | 18 → 15 s | 113 → 113 | 240 → 240 | 145 → 35 s | 10 → 10 MB | 30 s, 4 tasks → 2 s, 4 tasks |
| Choose and save the salary model, predictions into MongoDB | 1 | 19 → 14 s | 11482 → 11508 | 45625 → 45729 | 2233 → 1655 s | 4303 → 4298 MB | 37 s, 4 tasks → 9 s, 4 tasks |
| Skill co-occurrence pairs with counts and lift | 1 | 14 → 14 s | 56 → 56 | 165 → 165 | 25 → 23 s | 1 → 1 MB | 3 s, 4 tasks → 2 s, 4 tasks |
| Skill graph with PageRank and clusters into MongoDB | 1 | 15 → 15 s | 113 → 113 | 1687 → 1687 | 78 → 26 s | 2 → 2 MB | 27 s, 1 task → 4 s, 1 task |

What the event logs showed in the before run:

- **One stage per job holds most of the work, and it was badly split.** In the cleaning job (D4–D5) the
  stage that runs the Python parsing functions (salary, experience, skills) took 63 of the job's 108 s.
  Spark's adaptive execution had packed the 88,089 rows into **5 uneven partitions** (11,000 to 22,000
  rows) for the cluster's **4 cores**: four tasks ran 52–59 s side by side, then the fifth ran alone for
  another 12 s while three cores sat idle.
- **Every Spark job paid 20–40 s before its first Python task did any work.** The first Python task on
  each executor spent that time writing `.pyc` caches (the D16 finding). Visible in the before run as a
  42 s stage in D9 that turns a small Python list into a table, two 30 s single-task stages in D12, a
  30 s first task in D13 and two 26–28 s single-task stages in D15.
- **The cleaning steps redid each other's work.** `clean()` counts the rows after each step (untitled,
  identical, re-posted, repeated ID) for the D4 report. Each count, and then the write, re-ran every
  earlier de-duplication shuffle from the raw rows, and three pipeline steps run `clean()` (the job,
  its audit, the Parquet check).
- **D13 is the largest step, at 16 of the 41 minutes.** Cross-validating Preethi's grids
  means 11,482 small stages; the executors' cores were busy about 60% of that time, waiting on the
  driver between tree levels.
- **Things that looked like candidates but were not the problem:** reading the raw CSV runs as one
  task (multi-line CSV cannot be split), but takes only 1–3 s; every Spark job waits 14–18 s for YARN
  to start its executors, which no setting inside the job changes; and the MapReduce steps (D6–D7)
  spend their time in the Python mappers themselves (16 s per map task in D6's first job).

## The cleaning job, one change at a time

`python3 src/perf_tuning.py bench` ran `src/clean_jobs_spark.py` on the full raw file 3 times in each set-up, the set-ups interleaved so any drift in the laptop's speed hits all of them alike. Each set-up adds one change to the one above it. Times are medians; all runs in brackets.

| Set-up | Job time | Slowest stage (the UDF stage) | Its longest task | Stages | Task time | Shuffle written |
|---|---:|---:|---:|---:|---:|---:|
| As at D16: no tuning | **90 s** (85, 94, 90)  | 50 s in 5 tasks | 46 s | 35 | 212 s | 148 MB |
| + no .pyc writing on executors | **69 s** (66, 78, 69) -24% | 29 s in 5 tasks | 24 s | 35 | 125 s | 148 MB |
| + 8 even partitions before parsing | **64 s** (60, 70, 64) -29% | 27 s in 8 tasks | 16 s | 35 | 130 s | 144 MB |
| + each cleaning step cached | **62 s** (59, 62, 62) -32% | 27 s in 8 tasks | 16 s | 33 | 128 s | 65 MB |

**Same output in every set-up:** yes. Each set-up's Parquet was compared row for row, all 23 columns, with the production table (`/user/hive/warehouse/jobs_clean`, 88,089 rows), both ways (`exceptAll`):

| Set-up | Rows | Files | Rows not in production | Production rows missing |
|---|---:|---:|---:|---:|
| As at D16: no tuning | 88,089 | 8 | 0 | 0 |
| + no .pyc writing on executors | 88,089 | 8 | 0 | 0 |
| + 8 even partitions before parsing | 88,089 | 8 | 0 | 0 |
| + each cleaning step cached | 88,089 | 8 | 0 | 0 |

How to read it:

- **`.pyc`** (`spark.executorEnv.PYTHONDONTWRITEBYTECODE 1` in `spark-defaults.conf`): the executors'
  Python workers no longer write bytecode caches, so each one starts in about 1 s instead of ~20 s.
  The parsing stage's four first tasks lose that wait.
- **Partitioning** (`clean(parse_partitions=8)`): the de-duplicated rows are spread evenly over 8
  partitions just before the parsing UDFs, so the tasks get equal shares (11,009 to 11,014 rows each)
  and run in two even waves on the 4 cores. Each of those 8 tasks also writes its own Parquet file, so the job's final shuffle
  (`repartition(8)` before the write, as D5 had it) is no longer needed.
- **Caching** (`clean(cache_steps=True)`): each cleaning step's result is cached while its count is
  taken; the next step starts from it and the previous one is released. The job then runs each
  de-duplication shuffle once instead of up to four times (each count, then the write, used to start
  again from the raw rows), which more than halves the data shuffled. The saving in time is small
  here, because those shuffles move only about 40 MB each; most of the gain is the two changes above.

## D13, the salary model

**Tried and not kept: `cacheNodeIds`.** Spark's tree models can cache each training row's current tree node instead of sending the trees to the executors at every level, which Spark's documentation suggests for deep trees (the forest goes 12 deep). `spark-submit src/perf_tuning.py bench-trees` fitted D13's two slowest settings on one cross-validation fold's training rows (17,667), as D13 does, with and without it, alternating, and compared the test predictions of the two:

| Model | Without cacheNodeIds | With | Change | Test predictions |
|---|---:|---:|---:|---|
| Random forest, 120 trees, 12 deep (D13's choice) | 43 s (43, 44) | 36 s (35, 38) | -16% | 440 of 6,488 identical to the nearest ₹1,000; largest difference 2.6e-01 (log salary) |
| Boosted trees, 100 rounds, 6 deep | 45 s (53, 37) | 59 s (56, 61) | +31% | 6,460 of 6,488 identical to the nearest ₹1,000; largest difference 3.5e-01 (log salary) |

It made the forest faster but not the same forest: most of its test predictions moved, by up to a quarter in log salary. It made the boosted trees slower. A speed-up that changes the chosen model's salaries is not a tuning, so D13 keeps the default (off). What D13 does use is running more grid settings at once, which changes when each model is fitted, not what is fitted.

The whole D13 step, before and after (its own report's numbers):

| Run | Chosen | Forest: CV error, test R² (log), fit time | Boosted trees: same | Linear: same |
|---|---|---|---|---|
| before `run_20261205_203353` | Random Forest | 0.5462, 0.583, 451 s | 0.5436, 0.579, 315 s | 0.5556, 0.559, 80 s |
| after `run_20261205_213921` | Random Forest | 0.5460, 0.581, 289 s | 0.5438, 0.576, 312 s | 0.5556, 0.559, 14 s |

Chosen model the same in every run: **yes**; best grid setting of each model the same: **yes**; largest change in a test R² 0.0034. The tree models' scores can move in the third or fourth decimal between any two runs, tuned or not (D13's report explains why: Spark sums split statistics in task-finishing order). The fit times are the cross-validation change: with 4 grid settings fitted at once, one fit's tasks use the cores while another waits on the driver to pick its next tree level.


## What changed

| File | Change |
|---|---|
| `cluster/conf/spark/spark-defaults.conf` | `spark.executorEnv.PYTHONDONTWRITEBYTECODE 1` (added in D16, measured here) |
| `src/clean_jobs_spark.py` | `clean()` takes `cache_steps` and `parse_partitions`; the job uses both (8 partitions). `--repartition-at write` and `--no-cache` give back the D5 behaviour |
| `src/clean_audit.py` | runs `clean()` with the same two settings |
| `src/parquet_check.py` | runs `clean()` with `cache_steps` (it only needs `job_id`, so Spark skips the parsing UDFs there anyway) |
| `src/salary_model.py` | cross-validation fits 4 grid settings at once instead of 2 (`--cv-parallelism`, default 4; `2` gives back D13). `cacheNodeIds` was tried and not kept (see D13 above) |
| `cluster/start_cluster.sh`, `stop_cluster.sh` | start and stop the Spark History Server, the Spark UI of finished jobs, at http://localhost:18080 |
| `src/spark_profile.py` (new) | reads the event logs: per application and per stage, times, tasks, shuffle, the first task on each executor |
| `src/perf_tuning.py` (new) | the benchmarks and this report |

The D16 stream (`src/stream_postings.py`) also calls `clean()`, on micro-batches of a few hundred rows; it
keeps the defaults (no caching, no repartition), which suit small batches.

**Partitioning in D13 was left alone on purpose.** A random forest draws each tree's sample per
partition, so re-partitioning the training set would change the model, not just its speed. The D11
training set stays in 4 partitions, one per core.

## Same results

The pipeline fingerprints every result it produces (`src/run_pipeline.py`: a hash of the rows, sorted, so file order and part-file names do not count). Before against after:

| Result | Rows | Before = after |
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
| `out/skill_pairs.csv` | 3,135 | yes |
| `out/graph/skill_clusters.csv` | 3 | yes |
| `out/graph/skill_edges.csv` | 3,135 | yes |
| `out/graph/skill_nodes.csv` | 137 | yes |

## What was left alone, and why

- **YARN start-up, 14–18 s per Spark job.** Starting the application master and two executor containers
  is a fixed cost of each `spark-submit`. Running the steps in one long-lived Spark session would remove
  it, but each day's script is meant to stay runnable on its own (D10's design), so it stays.
- **MapReduce (D6–D7), about 9 minutes.** Their time is the Python streaming mappers' own work and
  container start-up per job; D17's partitioning and caching are Spark settings. The two steps
  include the raw-row comparison jobs; `bash run_pipeline.sh --quick` skips those for a demo run.
- **The skills matcher.** After the fixes, the parsing stage is mostly `extract_skills()` trying each
  of the dictionary's aliases as a regular expression on every posting, about 1 ms a row. Making it
  faster means changing the matching code that D5's results depend on, so it is noted, not changed.
- **Preethi's `run_queries_local.py`** (inside D9) reads the Parquet once per query; it takes about
  30 s in local mode, so caching it would save a few seconds. Her file, her call.

## Reproduce

```bash
source cluster/env.sh
python3 src/perf_tuning.py bench                    # the cleaning job, 4 set-ups x 3 runs, then the row check
spark-submit src/perf_tuning.py bench-trees         # D13's slowest fits, with and without cacheNodeIds (rejected)
bash run_pipeline.sh                                # the tuned pipeline; timings in out/pipeline/run_*/summary.json
python3 src/perf_tuning.py doc --before <run> --after <run>
python3 src/spark_profile.py --since <unix time>    # any run's Spark applications, stage by stage
```

The before pipeline run used a copy of `spark-defaults.conf` without the `.pyc` line
(`SPARK_CONF_DIR` pointed at it) and the code as it was after D16, which is the same as running the
tuned scripts with `--repartition-at write --no-cache` (cleaning) and
`--cv-parallelism 2` (D13). The Spark UI of every run is in the History Server
(`bash cluster/start_cluster.sh` starts it): http://localhost:18080.

Timings come from one laptop (Apple Silicon, 10 cores; YARN given 6 GB and 4 executor cores) and vary
a few seconds run to run; the benchmarks interleave their set-ups and report medians for that reason.

## Hand-off

- **Preethi:** the report can quote the table above for the performance section. D13 now runs its
  grid searches 4 at a time; the chosen model and its scores are compared above. `cacheNodeIds` looks
  like a free speed-up for her `src/train_salary.py` too, but it changed the forest's predictions here,
  so it is best left off there as well.
- **Nishanth:** nothing changes for the dashboard: every collection it reads is identical.
- **D18:** the architecture document can link here for the tuning, and the History Server for the
  Spark UI.

