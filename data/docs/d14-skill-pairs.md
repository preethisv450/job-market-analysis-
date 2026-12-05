# D14 — Skill pairs for co-occurrence (Pragna)

Generated 05 December 2026, 10:53 by `src/skill_pairs_spark.py`. Status: **done**, 7/7 checks passed.

Spark counts, for every two skills, how many postings ask for both. That is the edge list of the skill network: skills are the nodes, and an edge's weight is how often two skills are asked for together. Preethi's PageRank and clusters (D14–D15) and the MongoDB graph export (D15) start from this table.

## The run

| | |
|---|---|
| Spark | 3.5.10 on `yarn`, application `application_1796410176245_0050` |
| Input | D5 Parquet `/user/hive/warehouse/jobs_clean`, 88,089 cleaned postings |
| Postings that can make a pair | 52,110 with 2+ skills (59.2%), 3.0 skills on average; 24,778 have one skill and 11,201 none |
| Pairs | 199,755 skill pairs inside postings → **5,509 distinct pairs** of 138 skills; 3,135 seen in ≥ 5 postings |
| Output | every pair → `/user/hive/warehouse/skill_pairs` (Parquet); pairs in ≥ 5 postings → `out/skill_pairs.csv`, `data/docs/results/skill_pairs.csv`; sample → `data/samples/skill_pairs_sample.csv` |
| Time | 37 s in total; 3.1 s for the pair table, 3.9 s for the self-join it is checked against |

## How the pairs are made

`src/skills.py` stores each posting's skills sorted and without repeats (check 1), so the pairs of one posting are each skill with every skill after it. Spark builds them inside the row with a higher-order function, then counts them:

```python
postings.filter(size(skills) >= 2)
  .select(explode(flatten(transform(sequence(1, size(skills) - 1), i ->
      transform(slice(skills, i + 1, size(skills) - i),
                b -> named_struct('skill_a', skills[i - 1], 'skill_b', b))))))
  .groupBy(skill_a, skill_b).count()
```

The usual way is to join the postings to themselves on `job_id` and keep `skill_a < skill_b`, which is what `src/skill_graph.py` does. Both give the same table (check 4). The difference is the work:

| | Pairs inside each row (this job) | Self-join on `job_id` |
|---|---|---|
| Row pairs looked at | 199,755, only the pairs kept | 557,380: every skill with every skill of the same posting, itself included, before `skill_a < skill_b` drops more than half |
| Shuffles now | 1 (the groupBy) | 1: the exploded table is under Spark's 10 MB broadcast limit, so one side is copied to every executor |
| Shuffles past 10 MB | 1 | 3: a sort-merge join shuffles both sides by `job_id`, then the groupBy shuffles again |

At 88,089 postings both finish in seconds. The in-row version is the one that keeps working as the data grows, because it never moves a posting to meet itself. The skill counts behind lift are joined on as broadcasts: there are only 138 skills.

**Which postings count.** A posting with one skill cannot pair, so `count_a`, `count_b` and the probabilities behind lift are over the 52,110 postings with two or more skills, as in Preethi's script. Check 5 uses every posting instead, to compare with the MapReduce counts.

**Why ≥ 5.** 2,374 of the 5,509 pairs appear in fewer than 5 postings. Kept in HDFS, they are left out of the CSVs and the graph: a pair seen twice can reach a very high lift by chance (two rare skills on the same posting), and they would crowd the network with edges nobody can rely on.

## Checks

| Check | Result | Detail |
|---|---|---|
| Each posting's skills are a sorted set | PASS | 88,089 postings: 0 with a repeated skill, 0 unsorted, 0 blank |
| Every pair counted once per posting | PASS | 199,755 skill pairs in 52,110 postings with 2+ skills = Σ k(k−1)/2 over their skill counts (199,755); 5,509 distinct pairs, each once with skill_a < skill_b |
| Counts match plain Python over the raw skill lists | PASS | all 5,509 pairs identical to `skills.skill_pairs()` run on each posting |
| Same table as Preethi's self-join in `skill_graph.py` | PASS | all 3,135 pairs seen in ≥ 5 postings identical in all 9 columns |
| Skill counts equal the D6 MapReduce counts | PASS | 138 skills, every count identical to `/user/hive/warehouse/mr_skill_counts` |
| Lift, PMI and confidence are right | PASS | recomputed for all 5,509 pairs from the counts; every pair has cooccurrence ≤ min(count_a, count_b) |
| Written to HDFS and readable | PASS | 5,509 pairs, 9 columns, 199,755 co-occurrences in `/user/hive/warehouse/skill_pairs` |

## Most frequent pairs

| # | Pair | Postings together | Lift | Of A's postings, also B | Of B's postings, also A |
|---|---|---|---|---|---|
| 1 | Business Development + Sales | 4,975 | 3.38 | 82% | 40% |
| 2 | Marketing + Sales | 3,313 | 2.63 | 64% | 26% |
| 3 | Banking + Sales | 2,883 | 2.44 | 59% | 23% |
| 4 | Customer Service + Sales | 1,998 | 1.48 | 36% | 16% |
| 5 | Business Development + Marketing | 1,814 | 2.97 | 30% | 35% |
| 6 | Java + Spring Boot | 1,483 | 13.48 | 42% | 91% |
| 7 | Communication + Customer Service | 1,371 | 2.87 | 31% | 24% |
| 8 | Communication + Sales | 1,295 | 1.21 | 29% | 10% |
| 9 | Accounting + Taxation | 1,049 | 10.36 | 32% | 64% |
| 10 | Operations Management + Sales | 1,046 | 0.79 | 19% | 8% |
| 11 | Java + Microservices | 1,024 | 11.14 | 29% | 75% |
| 12 | Python + SQL | 1,024 | 3.53 | 23% | 30% |
| 13 | Banking + Customer Service | 1,022 | 1.94 | 21% | 18% |
| 14 | Customer Service + Operations Management | 1,019 | 1.73 | 18% | 19% |
| 15 | Operations Management + Supply Chain | 984 | 2.80 | 18% | 30% |

Frequency mostly re-lists the popular skills: common skills pair with everything. Lift corrects for that by comparing each pair with what the two skills' popularity alone would predict.

## Strongest pairs by lift (seen in ≥ 20 postings)

| # | Pair | Lift | Postings together | Of A's postings, also B |
|---|---|---|---|---|
| 1 | NumPy + Pandas | 326.9 | 35 | 58% |
| 2 | PyTorch + TensorFlow | 204.6 | 92 | 74% |
| 3 | Swift + iOS | 193.5 | 60 | 59% |
| 4 | Django + Flask | 147.2 | 120 | 44% |
| 5 | TensorFlow + scikit-learn | 144.1 | 46 | 24% |
| 6 | PyTorch + scikit-learn | 114.6 | 24 | 19% |
| 7 | FastAPI + Flask | 113.1 | 36 | 34% |
| 8 | Android + Kotlin | 109.8 | 104 | 30% |
| 9 | React Native + iOS | 83.6 | 29 | 26% |
| 10 | Django + FastAPI | 78.2 | 44 | 16% |
| 11 | Android + iOS | 72.6 | 78 | 22% |
| 12 | Airflow + Hadoop | 70.4 | 117 | 45% |
| 13 | Hadoop + Scala | 69.4 | 231 | 69% |
| 14 | Deep Learning + NLP | 67.6 | 123 | 52% |
| 15 | Airflow + Scala | 66.6 | 173 | 66% |

**Lift below 1** means two skills appear together *less* than chance: 481 pairs seen in ≥ 20 postings. The lowest, Python + Sales (0.02), SQL + Sales (0.03), Customer Service + Python (0.04), are skills from different kinds of job that still meet on a few general postings.

## What each popular skill comes with

For the 12 skills on the most multi-skill postings, the three skills most often asked for alongside, as a share of that skill's postings.

| Skill | Postings | Most often with |
|---|---|---|
| Sales | 12,574 | Business Development 40%, Marketing 26%, Banking 23% |
| Business Development | 6,094 | Sales 82%, Marketing 30%, Banking 11% |
| Customer Service | 5,608 | Sales 36%, Communication 24%, Banking 18% |
| Operations Management | 5,479 | Sales 19%, Customer Service 19%, Supply Chain 18% |
| Marketing | 5,217 | Sales 64%, Business Development 35%, Social Media 10% |
| Banking | 4,888 | Sales 59%, Customer Service 21%, Operations Management 16% |
| SAP | 4,495 | Supply Chain 19%, Accounting 17%, Project Management 16% |
| Communication | 4,447 | Customer Service 31%, Sales 29%, Business Development 12% |
| Python | 4,373 | SQL 23%, AWS 14%, CI/CD 14% |
| Project Management | 4,311 | SAP 16%, Operations Management 16%, Agile 11% |
| Java | 3,518 | Spring Boot 42%, Microservices 29%, CSS 16% |
| SQL | 3,453 | Python 30%, Java 15%, Oracle 11% |

## Compared with Preethi's committed edges

`data/docs/results/skill_edges.csv`, from Preethi's run of `skill_graph.py`, is **identical** to this table's pairs seen in ≥ 5 postings: the same 3,135 pairs, every column equal. Her graph was built from the same skill lists as the current D5 Parquet, so her nodes, PageRank and clusters stand as they are. This table adds what her CSV leaves out: the 2,374 rarer pairs, in HDFS where GraphX and Hive can read them.

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit src/skill_pairs_spark.py
hdfs dfs -ls /user/hive/warehouse/skill_pairs
column -s, -t < data/samples/skill_pairs_sample.csv | head
```

## Hand-off

- **Preethi (D14–D15 graph):** the sample, `data/samples/skill_pairs_sample.csv` (200 most frequent pairs), has the same columns as her `skill_edges.csv`. The full table is in HDFS, so GraphX can read the edges instead of rebuilding them from the postings:

```scala
val pairs = spark.read.parquet("/user/hive/warehouse/skill_pairs").filter($"cooccurrence" >= 5)
```

  and Hive can query it:

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS skill_pairs (
  skill_a STRING, skill_b STRING, cooccurrence BIGINT, count_a BIGINT, count_b BIGINT,
  lift DOUBLE, pmi DOUBLE, conf_a_to_b DOUBLE, conf_b_to_a DOUBLE)
STORED AS PARQUET LOCATION '/user/hive/warehouse/skill_pairs';
```

- **D15 (Pragna):** the graph's nodes and edges, with PageRank and degree, go into MongoDB from this table, replacing the dashboard's network tab's CSV fallback.
- **Nishanth (dashboard):** nothing yet; the network tab's columns (`skill_a`, `skill_b`, `cooccurrence`, `lift`, `conf_a_to_b`) are unchanged, so it will read the D15 collections as is.
