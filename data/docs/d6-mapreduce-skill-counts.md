# D6 — MapReduce: skill frequency (Pragna)

Generated 04 December 2026, 19:49 by `src/mr_skill_counts.py`. Status: **done**, 3/3 checks passed.

Map emits `(skill, 1)` for every skill on a posting; Reduce sums them. Written as Python programs run by **Hadoop Streaming** as real MapReduce jobs on YARN, with the same skills dictionary (`src/skills.py`) as the Spark pipeline, so a skill means the same thing everywhere.

## The jobs

```
Hive-safe CSV in HDFS (97,929 rows)
   │  Job 1  map: keep rows whose job ID survived D4 cleaning, emit (jobId, row)
   │         reduce: one row per job ID
   ▼
/data/jobmarket/mr/clean_postings  (88,089 postings)
   │  Job 2  map: (skill, 1) per skill   combine: sum per map task   reduce: sum
   ▼
/user/hive/warehouse/mr_skill_counts  (skill<TAB>count, read by Hive table mr_skill_counts)
```

Job 1 exists because the input is split across several map tasks. A posting that appears twice in the raw file can land in two different splits; only a reducer, which receives every row for one job ID together, can keep exactly one. The list of kept job IDs comes from the D5 Parquet and reaches every map task through the **distributed cache** (`-files`).

| Job | YARN job ID | Map tasks | Reduce tasks | Time |
|---|---|---|---|---|
| D6 job 1: cleaned postings | `job_1796386678154_0017` | 4 | 2 | 27 s |
| D6 job 2: skill counts | `job_1796386678154_0018` | 4 | 2 | 54 s |
| D6 job 3: skill counts, raw rows | `job_1796386678154_0019` | 4 | 2 | 57 s |

`mapreduce.job.maps=4` makes Hadoop cut each input into about 4 splits, one map task per YARN vcore, instead of one split per 128 MB block, so the map phase runs in parallel. 2 reducers each own part of the skills (Hadoop hashes the key), so the output is 2 files: `part-00000`, `part-00001`.

## Hadoop counters

| Counter | Job 1 | Job 2 | Job 3 |
|---|---|---|---|
| Map input records | 97,930 | 88,089 | 97,930 |
| Map output records | 88,323 | 182,648 | 212,109 |
| Combine input records | 0 | 182,648 | 212,109 |
| Combine output records | 0 | 547 | 548 |
| Reduce input groups | 88,089 | 138 | 138 |
| Reduce input records | 88,323 | 547 | 548 |
| Reduce output records | 88,089 | 138 | 138 |
| Reduce shuffle bytes | 26,589,251 | 8,388 | 8,431 |
| *postings read* | 97,929 | — | — |
| *rows of cleaned postings* | 88,323 | — | — |
| *rows removed by cleaning* | 9,606 | — | — |
| *job IDs written* | 88,089 | — | — |
| *repeated rows dropped* | 234 | — | — |
| *postings* | — | 88,089 | 97,929 |
| *postings with no skill* | — | 11,201 | 11,694 |
| *skills emitted* | — | 182,648 | 212,109 |

The **combiner** is the reducer run on each map task's own output first: 182,648 `(skill, 1)` records left the mappers as 547 partial sums, so the shuffle moved 334× fewer records. That works because addition is associative.

## Checks

| Check | Result | Detail |
|---|---|---|
| Job 1 keeps every cleaned posting once | PASS | 88,089 job IDs written vs 88,089 in the D5 Parquet |
| Every skill count matches Spark over the Parquet | PASS | 138 of 138 skills identical |
| Output is Hive-readable TSV | PASS | 2 part files of skill<TAB>count in /user/hive/warehouse/mr_skill_counts |

## Skill counts (top 30)

Count = number of cleaned postings that ask for the skill.

| Rank | Skill | MapReduce | Spark (D5 Parquet) | Raw rows (job 3) | Inflation from duplicates |
|---|---|---|---|---|---|
| 1 | Sales | 15,440 | 15,440 | 15,934 | +494 (3.2%) |
| 2 | Customer Service | 8,165 | 8,165 | 9,011 | +846 (10.4%) |
| 3 | Operations Management | 6,699 | 6,699 | 7,489 | +790 (11.8%) |
| 4 | Business Development | 6,413 | 6,413 | 6,657 | +244 (3.8%) |
| 5 | SAP | 6,209 | 6,209 | 8,378 | +2,169 (34.9%) |
| 6 | Marketing | 5,696 | 5,696 | 6,254 | +558 (9.8%) |
| 7 | Banking | 5,635 | 5,635 | 5,874 | +239 (4.2%) |
| 8 | Communication | 5,054 | 5,054 | 5,177 | +123 (2.4%) |
| 9 | Project Management | 4,896 | 4,896 | 6,075 | +1,179 (24.1%) |
| 10 | Recruitment | 4,578 | 4,578 | 5,256 | +678 (14.8%) |
| 11 | Python | 4,515 | 4,515 | 5,950 | +1,435 (31.8%) |
| 12 | Supply Chain | 4,023 | 4,023 | 4,463 | +440 (10.9%) |
| 13 | Accounting | 3,799 | 3,799 | 4,376 | +577 (15.2%) |
| 14 | Java | 3,623 | 3,623 | 4,446 | +823 (22.7%) |
| 15 | SQL | 3,586 | 3,586 | 4,436 | +850 (23.7%) |
| 16 | Quality Control | 2,731 | 2,731 | 2,967 | +236 (8.6%) |
| 17 | Agile | 2,647 | 2,647 | 3,189 | +542 (20.5%) |
| 18 | Leadership | 2,542 | 2,542 | 2,957 | +415 (16.3%) |
| 19 | JavaScript | 2,465 | 2,465 | 3,125 | +660 (26.8%) |
| 20 | CSS | 2,319 | 2,319 | 4,421 | +2,102 (90.6%) |
| 21 | Financial Analysis | 2,220 | 2,220 | 2,420 | +200 (9.0%) |
| 22 | Teamwork | 2,206 | 2,206 | 2,467 | +261 (11.8%) |
| 23 | Data Analysis | 2,001 | 2,001 | 2,342 | +341 (17.0%) |
| 24 | AWS | 1,973 | 1,973 | 2,293 | +320 (16.2%) |
| 25 | Oracle | 1,957 | 1,957 | 2,671 | +714 (36.5%) |
| 26 | CI/CD | 1,933 | 1,933 | 2,374 | +441 (22.8%) |
| 27 | Azure | 1,921 | 1,921 | 2,312 | +391 (20.4%) |
| 28 | Auditing | 1,913 | 1,913 | 2,010 | +97 (5.1%) |
| 29 | Excel | 1,835 | 1,835 | 1,899 | +64 (3.5%) |
| 30 | Taxation | 1,816 | 1,816 | 1,877 | +61 (3.4%) |

All 138 skills are in `/user/hive/warehouse/mr_skill_counts` and, sorted by count, in `out/mr_skill_counts.tsv`.

## What duplicates do to the counts

Job 3 counts every one of the 97,929 raw rows, re-posts included. Total skill mentions: 212,109 raw vs 182,648 clean (+16.1%). The inflation is uneven: skills common in mass-reposted listings gain the most, so counting raw rows would not just scale the ranking, it would reorder it. This is the D9 reconciliation's first expected cause of a mismatch, measured in advance.

| Skill | Clean | Raw | Inflation |
|---|---|---|---|
| C# | 1,474 | 2,998 | +103.4% |
| CSS | 2,319 | 4,421 | +90.6% |
| REST API | 1,527 | 2,485 | +62.7% |
| ETL | 642 | 972 | +51.4% |
| Content Writing | 798 | 1,179 | +47.7% |
| Salesforce | 616 | 895 | +45.3% |
| Data Modelling | 714 | 997 | +39.6% |
| Oracle | 1,957 | 2,671 | +36.5% |

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit --master "local[*]" src/mr_skill_counts.py
hdfs dfs -cat /user/hive/warehouse/mr_skill_counts/part-* | sort -t$'\t' -k2,2nr | head
```

Test the mapper and reducer without Hadoop, exactly as Streaming wires them:

```bash
cd src && SKILLS_COL=5 python3 mapreduce/skill_mapper.py < ../data/raw/jobs_hive.csv \
    | LC_ALL=C sort | python3 mapreduce/sum_reducer.py | sort -t$'\t' -k2,2nr | head
```

## Hand-off

- **Preethi (D9 reconciliation):** `/user/hive/warehouse/mr_skill_counts` is the location of her Hive table `mr_skill_counts`; `out/mr_skill_counts.tsv` is the file `src/reconcile_counts.py` reads. Against Hive's `res_top_skills` built on the same D5 Parquet the counts should match exactly; her committed `res_top_skills.csv` predates the D4 fixes, so re-run it first.
- **D7:** the same streaming pattern counts job roles and locations.
