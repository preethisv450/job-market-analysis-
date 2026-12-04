# D5 — Cleaned data saved to HDFS as Parquet, skills split (Pragna)

Generated 04 December 2026, 19:32 by `src/parquet_check.py` on Spark 3.5.10 (`yarn`, `application_1796386678154_0013`). Status: **done**, 8/8 checks passed.

## What is in HDFS

| | |
|---|---|
| Location | `hdfs:///user/hive/warehouse/jobs_clean` (the `LOCATION` of Hive's `jobs_clean`) |
| Written by | `src/clean_jobs_spark.py` on YARN: D4 `clean()` + skills, then Parquet |
| Rows | 88,089 cleaned postings |
| Files | 8 Parquet part files (snappy compressed) + `_SUCCESS` |
| Size | 5.6 MB |
| Raw CSV for comparison | 80.2 MB: Parquet is 14× smaller (no job descriptions, columnar, compressed) |
| Full read + count | 7.4 s |

Parquet stores each column separately with its type, so Hive, Spark SQL and MLlib read only the columns a query uses and get numbers as numbers, with no re-parsing of the CSV. 8 files of ~715.1 KB each lets 8 tasks read in parallel; far below the 128 MB block size, so each file is one block.

| File | Size |
|---|---|
| `part-00000-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 718.5 KB |
| `part-00001-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 719.5 KB |
| `part-00002-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 715.2 KB |
| `part-00003-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 712.8 KB |
| `part-00004-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 716.5 KB |
| `part-00005-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 710.4 KB |
| `part-00006-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 712.8 KB |
| `part-00007-920e6ba3-c489-42d1-9096-6aba134f0f80-c000.snappy.parquet` | 715.4 KB |

## Checks

| Check | Result | Detail |
|---|---|---|
| Parquet readable from HDFS | PASS | 88,089 rows from 8 part file(s), `_SUCCESS` marker present |
| Holds exactly the cleaned postings | PASS | 88,089 rows vs 88,089 from clean(); 0 extra, 0 missing job IDs |
| One row per job_id | PASS | 88,089 distinct IDs |
| Schema matches Hive jobs_clean (src/hive_ddl.sql) | PASS | 23 columns, names, order and types identical |
| skill_count = size(skills) | PASS | 0 rows disagree |
| Skill arrays sorted, no repeats | PASS | 0 arrays out of order or repeating a skill |
| Every skill is a dictionary name | PASS | all values among the 139 canonical skills |
| No NULL skill arrays | PASS | 0 NULL (empty postings get []) |

## Schema (matches `jobs_clean` in `src/hive_ddl.sql`)

| # | Column | Parquet type | Hive DDL type |
|---|---|---|---|
| 1 | `job_id` | string | string |
| 2 | `job_title` | string | string |
| 3 | `job_title_norm` | string | string |
| 4 | `company` | string | string |
| 5 | `location` | string | string |
| 6 | `city` | string | string |
| 7 | `industry` | string | string |
| 8 | `functional_area` | string | string |
| 9 | `role_category` | string | string |
| 10 | `posted_date` | date | date |
| 11 | `salary_raw` | string | string |
| 12 | `salary_min` | double | double |
| 13 | `salary_max` | double | double |
| 14 | `salary_mid` | double | double |
| 15 | `salary_flag` | string | string |
| 16 | `experience_raw` | string | string |
| 17 | `exp_min` | double | double |
| 18 | `exp_max` | double | double |
| 19 | `exp_mid` | double | double |
| 20 | `exp_flag` | string | string |
| 21 | `exp_band` | string | string |
| 22 | `skills` | array<string> | array<string> |
| 23 | `skill_count` | int | int |

`industry`, `functional_area`, `role_category` and `posted_date` are NULL for every row: this dataset has no such columns (it gives only a relative `6 Days Ago`). They stay in the schema so the same table works for datasets that do have them.

## Skills split with the skills dictionary

`tagsAndSkills` (free text such as `Communication,Manpower,Staffing,...`) becomes `skills`, a sorted array of canonical names from the 139-skill dictionary in `src/skills.py`: `JS`, `Java Script` and `javascript` all become `JavaScript`, while `Java` stays separate.

| | |
|---|---|
| Postings with at least one skill | 76,888 of 88,089 (87.3%) |
| Skill mentions | 182,648, average 2.07 per posting, at most 14 |
| Dictionary skills that occur | 138 of 139 |

| Skills on a posting | Postings |
|---|---|
| 0 | 11,201 |
| 1 | 24,778 |
| 2 | 23,027 |
| 3 | 14,977 |
| 4 | 7,498 |
| 5 | 3,938 |
| 6 | 1,732 |
| 7 | 711 |
| 8 | 216 |
| 9+ | 11 |

Most demanded skills:

| Rank | Skill | Category | Postings | % of postings |
|---|---|---|---|---|
| 1 | Sales | Business | 15,440 | 17.5% |
| 2 | Customer Service | Operations | 8,165 | 9.3% |
| 3 | Operations Management | Operations | 6,699 | 7.6% |
| 4 | Business Development | Business | 6,413 | 7.3% |
| 5 | SAP | Enterprise | 6,209 | 7.0% |
| 6 | Marketing | Business | 5,696 | 6.5% |
| 7 | Banking | Finance | 5,635 | 6.4% |
| 8 | Communication | Soft Skill | 5,054 | 5.7% |
| 9 | Project Management | Process | 4,896 | 5.6% |
| 10 | Recruitment | HR | 4,578 | 5.2% |
| 11 | Python | Programming Language | 4,515 | 5.1% |
| 12 | Supply Chain | Operations | 4,023 | 4.6% |
| 13 | Accounting | Finance | 3,799 | 4.3% |
| 14 | Java | Programming Language | 3,623 | 4.1% |
| 15 | SQL | Data & Query | 3,586 | 4.1% |
| 16 | Quality Control | Operations | 2,731 | 3.1% |
| 17 | Agile | Process | 2,647 | 3.0% |
| 18 | Leadership | Soft Skill | 2,542 | 2.9% |
| 19 | JavaScript | Programming Language | 2,465 | 2.8% |
| 20 | CSS | Web | 2,319 | 2.6% |

Skill mentions by dictionary category:

| Category | Mentions | Distinct skills seen |
|---|---|---|
| Business | 30,315 | 6 |
| Operations | 22,384 | 5 |
| Programming Language | 16,944 | 16 |
| Finance | 15,383 | 5 |
| Web | 11,763 | 15 |
| Soft Skill | 10,748 | 4 |
| Enterprise | 8,692 | 4 |
| Process | 8,103 | 3 |
| DevOps | 7,927 | 7 |
| Engineering | 7,120 | 5 |
| HR | 6,566 | 3 |
| Cloud | 4,833 | 3 |
| Big Data | 4,454 | 15 |
| Database | 4,324 | 8 |
| Data & Query | 3,961 | 2 |
| Testing | 3,475 | 5 |
| BI Tool | 3,002 | 4 |
| Machine Learning | 2,767 | 8 |
| Analytics | 2,543 | 5 |
| Healthcare | 1,943 | 3 |
| Architecture | 1,831 | 2 |
| Design | 1,118 | 2 |
| Education | 1,112 | 1 |
| Mobile | 726 | 4 |
| Data Warehouse | 614 | 3 |

## What the dictionary does not cover (for Preethi)

The cleaned postings carry 43,352 distinct raw tags (677,321 tag mentions). 9,383 of the distinct tags map to a dictionary skill, covering **39.4%** of all mentions. 10,654 postings have tags but no recognised skill; they get an empty array rather than a guess.

Most frequent tags that match nothing, the best candidates to add to `SKILL_DICTIONARY` (or to leave out deliberately, if they are soft skills or industries):

| Raw tag | Postings |
|---|---|
| management | 4,771 |
| development | 3,222 |
| english | 2,203 |
| automation | 2,201 |
| analytical | 2,088 |
| troubleshooting | 1,865 |
| networking | 1,771 |
| consulting | 1,687 |
| training | 1,672 |
| software testing | 1,487 |
| finance | 1,382 |
| team handling | 1,235 |
| computer science | 1,170 |
| compliance | 1,158 |
| hindi | 1,119 |
| administration | 1,113 |
| relationship | 1,068 |
| telesales | 1,041 |
| production | 1,039 |
| risk management | 1,004 |
| documentation | 996 |
| presentation skills | 991 |
| data | 988 |
| relationship management | 981 |
| coding | 979 |

Adding a skill changes `skills`, the D6 skill counts and the D14 graph, so it is Preethi's call (D5 dictionary owner); re-run the D5 job afterwards and this table updates.

## Sample rows

| job_title_norm | city | salary_mid | exp_band | skills |
|---|---|---|---|---|
| Senior Estimation Engineer | Pune |  | 6-10 (Senior) | AutoCAD, Excel, SAP |
| Java Developer Software Product Company | Pune |  | 3-6 (Mid) | Java, Kotlin, Spring Boot |
| Software Developer Java | Noida |  | 1-3 (Junior) | Java, JavaScript, Spring Boot |
| Business Development Manager Ctc Up To 4 Lpa | Noida | ₹3.2L | 3-6 (Mid) | Banking, Marketing, Sales |
| Php Laravel Programmer | Noida |  | 3-6 (Mid) | CSS, Git, MySQL, PHP, PostgreSQL |

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit --py-files src/parse_rules.py,src/skills.py,src/config.py src/clean_jobs_spark.py \
    --input hdfs:///data/jobmarket/landing/jobs.csv --output hdfs:///user/hive/warehouse/jobs_clean
spark-submit src/parquet_check.py
hdfs dfs -ls -h /user/hive/warehouse/jobs_clean
```

## Hand-off (D5 milestone)

- **Preethi (Hive):** `jobs_clean` needs no change. After `hive -f src/hive_ddl.sql`, `SELECT COUNT(*) FROM jobs_clean` must return **88,089**. D6-D8 queries can run against it.
- **Preethi (dictionary):** the unmatched-tag table above.
- **D6-D7 MapReduce** and **D8 Spark** read this Parquet, or the raw file for the MapReduce cross-check.
