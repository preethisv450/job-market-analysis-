# D7 — MapReduce: role and location counts (Pragna)

Generated 04 December 2026, 23:22 by `src/mr_role_city_counts.py`. Status: **done**, 8/8 checks passed.

Three Hadoop Streaming jobs on YARN count the cleaned postings by **role** (normalised job title), by **city** and by **role and city together**. Each is the D6 pattern, map `(key, 1)`, combine and reduce by summing, over the cleaned postings D6 job 1 wrote.

## The jobs

```
/data/jobmarket/mr/clean_postings  (88,089 postings, one per job ID, from D6 job 1)
   │  map: normalise title and city with src/normalise.py, emit (key, 1)
   │  combine: sum per map task      reduce: sum
   ├─ Job 1  key = role               -> /user/hive/warehouse/mr_role_counts
   ├─ Job 2  key = city               -> /user/hive/warehouse/mr_city_counts
   └─ Job 3  key = (role, city)       -> /user/hive/warehouse/mr_role_city_counts
```

**Same rules as Spark.** The title and city rules moved out of `clean_jobs_spark.py` into `src/normalise.py`, as plain data: a list of regex replacements for titles and an alias table for cities. Spark turns them into column expressions; the mapper applies them in Python, with Spark's string semantics where Python's differ (`trim` removes spaces only, `initcap` splits on spaces only, Java's `\s` is ASCII). Checks 2 and 3 prove both sides agree on every posting.

**Two-field key.** Job 3 emits `role<TAB>city<TAB>1` and sets `stream.num.map.output.key.fields=2`, so Hadoop sorts, partitions and groups on role *and* city. The reducer takes the count from the last field, so the same `sum_reducer.py` serves all jobs.

The first run set only `stream.num.map.output.key.fields=2` and check 6 failed: 3,276 of the pairs came out in pieces (Senior Software Engineer in Bengaluru as 23 instead of 83). Streaming parses the **combiner's** output with the *reduce* setting, `stream.num.reduce.output.key.fields`, which defaults to 1, so after combining, records were sorted and grouped by role alone and one pair's partial sums reached the reducer apart. Setting both to 2 fixed it, and check 7 now catches any key written twice.

| Job | YARN job ID | Map tasks | Reduce tasks | Time |
|---|---|---|---|---|
| D7 job 1: roles | `job_1796386678154_0026` | 4 | 2 | 31 s |
| D7 job 2: cities | `job_1796386678154_0027` | 4 | 2 | 32 s |
| D7 job 3: role x city | `job_1796386678154_0028` | 4 | 2 | 35 s |
| D7 job 4: roles, raw rows | `job_1796386678154_0029` | 4 | 2 | 35 s |
| D7 job 5: cities, raw rows | `job_1796386678154_0030` | 4 | 2 | 34 s |

4 map tasks per job (`mapreduce.job.maps`), 2 reducers. Jobs 4 and 5 run jobs 1 and 2 over the raw Hive-safe CSV, re-posts included, for the comparison at the end.

## Hadoop counters

| Counter | Job 1 | Job 2 | Job 3 | Job 4 | Job 5 |
|---|---|---|---|---|---|
| Map input records | 88,089 | 88,089 | 88,089 | 97,930 | 97,930 |
| Map output records | 88,089 | 88,089 | 88,089 | 97,929 | 97,929 |
| Combine input records | 88,089 | 88,089 | 88,089 | 97,929 | 97,929 |
| Combine output records | 61,514 | 2,865 | 79,647 | 60,558 | 2,720 |
| Reduce input groups | 52,327 | 1,271 | 72,405 | 52,327 | 1,272 |
| Reduce output records | 52,327 | 1,271 | 72,405 | 52,327 | 1,272 |
| Reduce shuffle bytes | 2,360,967 | 37,831 | 3,526,403 | 2,325,945 | 35,795 |
| *postings* | 88,089 | 88,089 | 88,089 | 97,929 | 97,929 |
| *postings with no role* | 0 | 0 | 0 | 0 | 0 |
| *postings with no city* | 0 | 0 | 0 | 0 | 0 |
| *keys emitted* | 88,089 | 88,089 | 88,089 | 97,929 | 97,929 |

The combiner helps less here than for skills in D6. It can only merge repeats of a key within one map task, and there are far more distinct titles than distinct skills: roles 88,089 → 61,514 records; cities 88,089 → 2,865 records; role x city 88,089 → 79,647 records. Cities, with few distinct keys, still shrink about 30×.

## Checks

| Check | Result | Detail |
|---|---|---|
| MapReduce read every cleaned posting | PASS | 88,089 postings read by job 1 vs 88,089 in the D5 Parquet |
| Python rules = Spark rules on every posting | PASS | src/normalise.py applied to the Parquet's job_title and location: 0 title and 0 city differences in 88,089 postings |
| Spark rules read from src/normalise.py reproduce the Parquet | PASS | 0 title and 0 city differences between clean_jobs_spark's columns now and the D5 Parquet |
| Every roles count matches Spark | PASS | 52,327 of 52,327 keys identical |
| Every cities count matches Spark | PASS | 1,271 of 1,271 keys identical |
| Every role x city count matches Spark | PASS | 72,405 of 72,405 keys identical |
| Every key is written exactly once | PASS | roles: 0 repeated, cities: 0 repeated, role x city: 0 repeated (a repeated key means the shuffle grouped it in pieces) |
| Outputs are Hive-readable TSV | PASS | role<TAB>count, city<TAB>count, role<TAB>city<TAB>count in `/user/hive/warehouse/mr_role_counts`, `/user/hive/warehouse/mr_city_counts`, `/user/hive/warehouse/mr_role_city_counts` |

## Postings by city

1,271 cities across 88,089 postings that name one (0 postings have no usable location). The 10,065 distinct location strings collapse to 1,271 cities: the first city listed is kept and 19 spellings map to 7 names (Bangalore → Bengaluru, Gurugram → Gurgaon, New Delhi → Delhi NCR, …). The top 5 cities hold **54.0%** of postings.

**"Remote" is not a city** but ranks among them with 1,722 postings: it is what the job board writes as the location of fully remote jobs. It is kept, because remote work is a real share of demand, but charts of cities should label or exclude it.

| Rank | City | Postings | Share | Cumulative |
|---|---|---|---|---|
| 1 | Bengaluru | 15,648 | 17.8% | 17.8% |
| 2 | Hyderabad | 11,074 | 12.6% | 30.3% |
| 3 | Pune | 8,187 | 9.3% | 39.6% |
| 4 | Mumbai | 6,671 | 7.6% | 47.2% |
| 5 | Chennai | 5,985 | 6.8% | 54.0% |
| 6 | Gurgaon | 4,904 | 5.6% | 59.6% |
| 7 | Noida | 4,796 | 5.4% | 65.0% |
| 8 | Ahmedabad | 2,382 | 2.7% | 67.7% |
| 9 | Kolkata | 1,880 | 2.1% | 69.8% |
| 10 | Remote | 1,722 | 2.0% | 71.8% |
| 11 | Navi Mumbai | 1,146 | 1.3% | 73.1% |
| 12 | Thane | 1,012 | 1.1% | 74.3% |
| 13 | Kochi | 976 | 1.1% | 75.4% |
| 14 | Jaipur | 815 | 0.9% | 76.3% |
| 15 | Coimbatore | 695 | 0.8% | 77.1% |

## Postings by role

52,327 roles, from 55,064 distinct raw titles. Titles are a long tail: 44,732 roles (85.5%) appear on a single posting, and only **324 roles have 20 or more postings**, together 20.2% of postings. That is the cut-off Preethi's average-salary-by-role query uses (`HAVING COUNT(*) >= 20`), so her table describes about 20.2% of the market.

| Rank | Role | Postings | Raw spellings merged | Most common spellings |
|---|---|---|---|---|
| 1 | Sales Executive | 579 | 5 | `Sales Executive`, `Sales executive`, `sales executive` |
| 2 | Business Development Executive | 453 | 3 | `Business Development Executive`, `BUSINESS DEVELOPMENT EXECUTIVE`, `Business Development Executive -` |
| 3 | Business Development Manager | 325 | 3 | `Business Development Manager`, `BUSINESS DEVELOPMENT MANAGER`, `Business Development manager` |
| 4 | Sales Manager | 317 | 3 | `Sales Manager`, `Sales manager`, `SALES MANAGER` |
| 5 | Data Engineer | 288 | 4 | `Data Engineer`, `Data Engineer III`, `Data Engineer II` |
| 6 | Java Full Stack Developer | 279 | 3 | `Java Full Stack Developer`, `Java full stack developer`, `Java Full stack Developer` |
| 7 | Java Developer | 250 | 7 | `Java Developer`, `Java developer`, `Java Developer.` |
| 8 | Senior Software Engineer | 238 | 12 | `Senior Software Engineer`, `Sr. Software Engineer`, `Senior-Software Engineer` |
| 9 | Relationship Manager | 233 | 2 | `Relationship Manager`, `Relationship manager` |
| 10 | Accountant | 216 | 3 | `Accountant`, `Accountant II`, `Accountant ` |
| 11 | Area Sales Manager | 216 | 3 | `Area Sales Manager`, `Area Sales Manager -`, `Area Sales manager` |
| 12 | Customer Support Executive | 208 | 1 | `Customer Support Executive` |
| 13 | Account Executive | 204 | 2 | `Account Executive`, `Account Executive,` |
| 14 | Graphic Designer | 191 | 2 | `Graphic Designer`, `Graphic designer` |
| 15 | Sales Officer Home Loan | 191 | 2 | `Sales Officer Home Loan`, `Sales Officer- Home Loan` |
| 16 | Software Engineer | 172 | 8 | `Software Engineer`, `Software Engineer II`, `Software Engineer III` |
| 17 | Business Development Associate | 165 | 1 | `Business Development Associate` |
| 18 | Business Analyst | 152 | 3 | `Business Analyst`, `BUSINESS ANALYST`, `Business analyst` |
| 19 | Customer Care Executive | 135 | 1 | `Customer Care Executive` |
| 20 | Field Sales Executive | 131 | 2 | `Field Sales Executive`, `Field sales executive` |

## Role x city

72,405 role and city pairs; 255 have 10 or more postings, the threshold of the dashboard's heat-map query (`res_role_city_salary`). The biggest:

| Rank | Role | City | Postings |
|---|---|---|---|
| 1 | Senior Software Engineer | Bengaluru | 83 |
| 2 | Software Engineer | Bengaluru | 66 |
| 3 | Java Developer | Bengaluru | 64 |
| 4 | Java Developer | Hyderabad | 62 |
| 5 | Business Development Executive | Bengaluru | 52 |
| 6 | Sales Executive | Chennai | 51 |
| 7 | Business Development Executive | Pune | 49 |
| 8 | Sales Executive | Bengaluru | 48 |
| 9 | Java Full Stack Developer | Hyderabad | 43 |
| 10 | Java Developer | Pune | 42 |
| 11 | Business Development Executive | Noida | 41 |
| 12 | Customer Support Executive | Bengaluru | 41 |
| 13 | Data Engineer | Hyderabad | 41 |
| 14 | Sales Manager | Bengaluru | 39 |
| 15 | Sales Executive | Gurgaon | 38 |

## What duplicates do to roles and cities

Jobs 4 and 5 count all 97,929 raw rows. Re-posts are not spread evenly: a few employers re-post the same vacancy many times, so counting raw rows does not just inflate the numbers, it changes **which roles look most in demand**.

| Raw rank | Role | Raw rows | Clean postings | Clean rank | Raw rows per posting |
|---|---|---|---|---|---|
| 1 | Application Developer | 2,039 | 109 | 27 | 18.7 |
| 2 | Application Lead | 1,347 | 86 | 39 | 15.7 |
| 3 | Sales Executive | 583 | 579 | 1 | 1.0 |
| 4 | Software Development Engineer | 504 | 84 | 42 | 6.0 |
| 5 | Business Development Executive | 459 | 453 | 2 | 1.0 |
| 6 | Trust Safety New Associate | 348 | 3 | 3,595 | 116.0 |
| 7 | Data Engineer | 345 | 288 | 5 | 1.2 |
| 8 | Business Development Manager | 325 | 325 | 3 | 1.0 |
| 9 | Sales Manager | 323 | 317 | 4 | 1.0 |
| 10 | Java Full Stack Developer | 286 | 279 | 6 | 1.0 |

| Raw rank | City | Raw rows | Clean postings | Clean rank | Inflation |
|---|---|---|---|---|---|
| 1 | Bengaluru | 19,567 | 15,648 | 1 | +25.0% |
| 2 | Hyderabad | 12,409 | 11,074 | 2 | +12.1% |
| 3 | Pune | 9,405 | 8,187 | 3 | +14.9% |
| 4 | Mumbai | 7,435 | 6,671 | 4 | +11.5% |
| 5 | Chennai | 6,455 | 5,985 | 5 | +7.9% |
| 6 | Gurgaon | 5,385 | 4,904 | 6 | +9.8% |
| 7 | Noida | 5,001 | 4,796 | 7 | +4.3% |
| 8 | Ahmedabad | 2,442 | 2,382 | 8 | +2.5% |

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit --master "local[*]" src/mr_skill_counts.py      # D6, writes the cleaned postings
spark-submit --master "local[*]" src/mr_role_city_counts.py  # D7
hdfs dfs -cat /user/hive/warehouse/mr_city_counts/part-* | sort -t$'\t' -k2,2nr | head
```

Test the mapper without Hadoop, wired the way Streaming wires it:

```bash
cd src && COUNT_BY=city LOCATION_COL=8 python3 mapreduce/role_city_mapper.py < ../data/raw/jobs_hive.csv \
    | LC_ALL=C sort | python3 mapreduce/sum_reducer.py | sort -t$'\t' -k2,2nr | head
```

## Hand-off

- **Preethi (Hive):** the three outputs sit in the warehouse, ready for external tables:

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS mr_role_counts (role STRING, posting_count INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE LOCATION '/user/hive/warehouse/mr_role_counts';
CREATE EXTERNAL TABLE IF NOT EXISTS mr_city_counts (city STRING, posting_count INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE LOCATION '/user/hive/warehouse/mr_city_counts';
CREATE EXTERNAL TABLE IF NOT EXISTS mr_role_city_counts (role STRING, city STRING, posting_count INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE LOCATION '/user/hive/warehouse/mr_role_city_counts';
```

  Re-run on the current D5 Parquet, her `res_city_demand.posting_count` should equal `mr_city_counts` and `res_salary_by_role.posting_count` should equal `mr_role_counts` for every role she keeps.
- **D8:** salary mean and median by location in Spark, grouped on the same `city` column.
