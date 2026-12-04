# D3 — Spark reads the data from HDFS: schema and row count (Pragna)

Generated 04 December 2026, 19:05 by `src/spark_read_check.py`. Status: **done**, 7/7 checks passed.

## Spark session

| | |
|---|---|
| Spark | 3.5.10 |
| Master | `yarn` |
| Application | `application_1796386678154_0005` |
| Default parallelism | 4 |

## What was read

| | Original (Spark's copy) | Hive-safe copy |
|---|---|---|
| HDFS path | `hdfs:///data/jobmarket/landing/jobs.csv` | `hdfs:///user/hive/warehouse/jobs_raw/jobs_hive.csv` |
| Rows | 97,929 | 97,929 |
| Columns | 17 | 16 |
| Partitions after read | 1 | 4 |
| Read + count time | 6.1 s | 3.6 s |
| CSV options | `header`, `multiLine`, `quote`/`escape` = `"` | `header`, `quote`/`escape` = `"` |

The original reads as **1 partition** per file: a `multiLine` CSV cannot be split at block boundaries, because a record may straddle two blocks, so one task reads the whole file. That is fine at this size; the cleaning job writes Parquet, which splits freely, and D17 can `repartition()` after the read if this step ever dominates the run time.

11,145 postings have a line break inside `jobDescription`. They parse as one row each, which the row-count match above confirms.

## Checks

| Check | Result | Detail |
|---|---|---|
| Row count, original | PASS | 97,929 read vs 97,929 in the source file |
| Row count, Hive copy | PASS | 97,929 read vs 97,929 written |
| Header, original | PASS | 17 columns in source order |
| Header, Hive copy | PASS | 16 columns (jobDescription dropped) |
| Required columns resolve (src/config.py) | PASS | job_title <- title, skills_raw <- tagsAndSkills |
| No entirely empty rows | PASS | 0 empty row(s) |
| Both copies hold the same postings | PASS | 0 job ID(s) only in the original, 0 only in the Hive copy |

## Schema

Read with every column as `string` on purpose: the raw layer keeps the text exactly as published, and turning text into numbers is the D4 parsing step. The *inferred* column shows what Spark would guess with `inferSchema`. Guessing costs an extra full pass over the file and only helps the columns that are already clean numbers; `salary` and `experience` stay text either way (`2-4 Lacs PA`, `2-4 Yrs`), so D4's parsing rules do that conversion explicitly.

| # | Column | Read as | Spark would infer | Pipeline name |
|---|---|---|---|---|
| 1 | `title` | string | string | job_title |
| 2 | `jobId` | string | bigint | job_id |
| 3 | `currency` | string | string | — |
| 4 | `jobUploaded` | string | string | — |
| 5 | `companyName` | string | string | company |
| 6 | `tagsAndSkills` | string | string | skills_raw |
| 7 | `experience` | string | string | experience_raw |
| 8 | `salary` | string | string | salary_raw |
| 9 | `location` | string | string | location |
| 10 | `companyId` | string | double | — |
| 11 | `ReviewsCount` | string | double | — |
| 12 | `AggregateRating` | string | double | — |
| 13 | `jobDescription` | string | string | description |
| 14 | `minimumSalary` | string | double | — |
| 15 | `maximumSalary` | string | double | — |
| 16 | `minimumExperience` | string | int | — |
| 17 | `maximumExperience` | string | int | — |

Pipeline columns this dataset does not have (their queries are skipped): `role`, `role_category`, `industry`, `functional_area`, `posted_date`.

## Nulls and blanks (input for D4 cleaning)

| Column | Null | Blank | Missing % |
|---|---|---|---|
| `title` | 0 | 0 | 0.0% |
| `jobId` | 0 | 0 | 0.0% |
| `currency` | 0 | 0 | 0.0% |
| `jobUploaded` | 0 | 0 | 0.0% |
| `companyName` | 0 | 0 | 0.0% |
| `tagsAndSkills` | 571 | 0 | 0.6% |
| `experience` | 2,105 | 0 | 2.1% |
| `salary` | 0 | 0 | 0.0% |
| `location` | 0 | 0 | 0.0% |
| `companyId` | 0 | 0 | 0.0% |
| `ReviewsCount` | 35,252 | 0 | 36.0% |
| `AggregateRating` | 35,252 | 0 | 36.0% |
| `jobDescription` | 0 | 0 | 0.0% |
| `minimumSalary` | 571 | 0 | 0.6% |
| `maximumSalary` | 571 | 0 | 0.6% |
| `minimumExperience` | 571 | 0 | 0.6% |
| `maximumExperience` | 571 | 0 | 0.6% |

## Duplicates (input for D4 cleaning)

- Fully identical rows: **247**
- Distinct job IDs: 97,679 of 97,929 rows, so **250** rows repeat an ID

## First rows

| title | companyName | experience | salary | location |
|---|---|---|---|---|
| Sr. HR Recruiter (NON IT) | Orion | 2-4 Yrs | 2-4 Lacs PA | Kolkata(Chinar Park) |
| Fire And Safety Officer | Apollo Hospitals International Limited, Ahmedabad | 6-11 Yrs | 3-5 Lacs PA | Gandhinagar, Ahmedabad |
| Opening For Performance Marketing - Chennai | TVS Credit Services Ltd | 12-18 Yrs | Not disclosed | Chennai |
| Medical Billing Executive | GNR Global Services | 0-3 Yrs | 70,000-2 Lacs PA | Mohali, Chandigarh, Kharar, Zirakpur |
| Senior Group Product Manager -  CNS Therapy | Cadila Pharmaceuticals | 5-10 Yrs | 8-18 Lacs PA | Ahmedabad |

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit src/spark_read_check.py
```

## Hand-off

- **D4 cleaning** reads the original copy with the same CSV options as `read_original()` here (they match `src/clean_jobs_spark.py`), and starts from the null and duplicate counts above.
- **Preethi (Hive, D3):** her `jobs_raw` count should equal **97,929**, the number Spark read from the same file.
