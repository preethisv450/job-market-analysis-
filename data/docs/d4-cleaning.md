# D4 — Cleaning: duplicates, nulls, titles, locations, parsing rules (Pragna)

Generated 04 December 2026, 19:24 by `src/clean_audit.py` on Spark 3.5.10 (`yarn`, `application_1796386678154_0010`). Input `hdfs:///data/jobmarket/landing/jobs.csv`. Status: **done**, 12/12 checks passed.

The cleaning code is `clean()` in `src/clean_jobs_spark.py`; this audit runs exactly that function, so the numbers below are what D5 writes to Parquet.

## Rows, step by step

| Step | Rows | Removed |
|---|---|---|
| Raw postings read from HDFS | 97,929 | |
| Drop rows with no title | 97,929 | 0 |
| Drop identical rows | 97,681 | 248 |
| Drop re-posts (same title, company, location, experience, salary; ignoring case and spacing) | 88,091 | 9,590 |
| Keep one row per job ID | 88,089 | 2 |
| **Clean postings** | **88,089** | **9,840 (10.0%)** |

Preethi's earlier local run kept 88,171 rows. The difference of 82 comes from the D4 fixes below (re-posts that differ only in case or spacing, and repeated job IDs). Her D6-D10 result tables were built on the earlier 88,171; re-running them on this output shifts counts by 0.1% at most.

## Checks

| Check | Result | Detail |
|---|---|---|
| No untitled rows | PASS | job_title is never NULL |
| No identical rows left | PASS | 0 identical row(s) |
| No re-posts left | PASS | 0 vacancy key(s) repeat (title, company, location, experience, salary; case-insensitive) |
| One row per job_id | PASS | 88,089 distinct IDs for 88,089 rows |
| Placeholders are NULL | PASS | 0 'NA' / '.' / blank values left in title, company or location |
| Undisclosed salary is NULL, never 0 | PASS | 0 zero midpoints, 0 non-parsed rows with a value; 4 advertised ranges start at ₹0 (0-1.08 Cr PA, 0-1.8 Lacs PA, 0-2.4 Lacs PA, 0-5 Lacs PA), kept as written |
| Undisclosed experience is NULL | PASS | 0 rows with a value |
| Ranges are ordered | PASS | 0 salary and 0 experience ranges with min > max |
| Salary parsing matches source numbers | PASS | 32,728 of 32,730 parsed salaries match minimumSalary/maximumSalary (100.0%) |
| Experience parsing matches source numbers | PASS | 86,028 of 86,029 match minimumExperience/maximumExperience (100.0%) |
| Title abbreviations expand cleanly | PASS | 0 titles with a stray dot ('Senior. ...', 'Manager.') left; .Net / Vue.js / 4.3 Lpa keep theirs |
| Every location has a city | PASS | 0 rows with a location but no city |

## Missing values: how each is handled

Missing is never filled with a made-up value. A zero salary would drag every average down and teach the model a pay level that does not exist.

| Raw column | Missing in raw | Handling | NULL / empty after cleaning |
|---|---|---|---|
| `title` | 0 | row dropped (no analytic value) | 0 |
| `companyName` | 6 | NULL, so 'NA' is not counted as a company | 6 |
| `location` | 0 | NULL location and NULL city | 0 |
| `salary` | 64,076 | 'Not disclosed' → salary_* NULL, salary_flag = not_disclosed (never 0) | 55,121 |
| `experience` | 2,105 | exp_* NULL, exp_flag = not_disclosed, exp_band = Unknown | 2,060 |
| `tagsAndSkills` | 571 | skills = [] (empty array), skill_count = 0. The after-count also includes postings whose skills are all outside the D5 skills dictionary | 11,201 |

After cleaning, NULL salary also covers the few disclosed values the rules cannot use (`Unpaid`, implausible amounts); `salary_flag` says which.

## Parsing rules applied (Preethi's `src/parse_rules.py`, 42/42 unit tests pass)

| salary_flag | Rows | % |
|---|---|---|
| not_disclosed | 54,738 | 62.1% |
| parsed | 32,968 | 37.4% |
| unparseable | 309 | 0.4% |
| out_of_range | 74 | 0.1% |

| exp_flag | Rows | % |  | exp_band | Rows |
|---|---|---|---|---|---|
| parsed | 86,029 | 97.7% |  | 3-6 (Mid) | 31,097 |
| not_disclosed | 2,060 | 2.3% |  | 6-10 (Senior) | 24,614 |
|  |  |  |  | 1-3 (Junior) | 16,727 |
|  |  |  |  | 10+ (Lead/Principal) | 11,045 |
|  |  |  |  | 0-1 (Fresher) | 2,546 |
|  |  |  |  | Unknown | 2,060 |

Parsed annual salary: median **₹4.2L**, mean ₹7.6L, range ₹0.0L to ₹950.0L.

### Cross-check against the source's own numbers

The job board publishes `minimumSalary` / `maximumSalary` and `minimumExperience` / `maximumExperience` next to the text. They were not used for cleaning, so they make an independent answer key for the text parsing rules.

| | Compared | Match | % |
|---|---|---|---|
| Salary (min and max within ₹1) | 32,730 | 32,728 | 100.0% |
| Experience (min and max) | 86,029 | 86,028 | 100.0% |

For the 54,738 postings marked not disclosed, the source's numeric columns hold **0** in 54,738 of them: the board itself stores 'unknown' as zero. Using those columns directly would have put tens of thousands of ₹0 salaries into every average; the text rules keep them NULL.

Every salary row that does not match is listed below (up to 8), to check by hand which side is wrong, the text or the numeric column:

| salary_raw | salary_min | salary_max | src_smin | src_smax |
|---|---|---|---|---|
| 1.2-3.6 Lacs PA | 120000.0 | 360000.0 | 120000.0 | 144000.0 |
| 2.25-7.25 Lacs PA | 225000.0 | 725000.0 | 100000.0 | 425000.0 |

Every experience row that does not match is listed below (up to 8), to check by hand which side is wrong, the text or the numeric column:

| experience_raw | exp_min | exp_max | src_emin | src_emax |
|---|---|---|---|---|
| 1-6 Yrs | 1.0 | 6.0 | 0.0 | 5.0 |

## Job titles standardised

Distinct titles: 55,064 as written (55,104 before de-duplication) → **52,327** after `job_title_norm` (5.0% fewer). Rules: lower-case, expand Sr/Jr/Mgr/Engg/Assoc/Dev, drop level markers II/III, punctuation to spaces, Title Case. The original `job_title` is kept next to it.

Titles that absorbed the most spelling variants:

| Standardised title | Variants | Rows | Examples as written |
|---|---|---|---|
| Java Developer Pan India | 18 | 22 | JAVA DEVELOPER_PAN INDIA; JAVA Developer(PAN India); Java Developer ( PAN INDIA ); Java Developer (PAN INDIA) |
| Java Developer Infosys | 14 | 16 | JAVA Developer @ Infosys; JAVA Developer__INFOSYS; Java Developer - Infosys; Java Developer @ Infosys |
| Senior Software Engineer | 12 | 238 | SENIOR SOFTWARE ENGINEER; SENIOR, SOFTWARE ENGINEER; Senior - Software Engineer; Senior Software Engineer |
| Team Leader Operations International | 10 | 11 | Team Leader - Operations - International; Team Leader - Operations / International; Team Leader - Operations/International; Team Leader Operations-International |
| Software Engineer | 8 | 172 | SOFTWARE ENGINEER; SOFTWARE ENGINEER III; Software Engineer; Software Engineer - |
| Ui Ux Designer | 8 | 29 | UI & UX Designer; UI / UX Designer; UI UX Designer; UI,UX designer |
| Java Developer | 7 | 250 | JAVA Developer; Java  Developer; Java Developer; Java Developer- |
| Senior Data Engineer | 7 | 128 | SENIOR, DATA ENGINEER; Senior Data Engineer; Senior Data Engineer II; Senior Data engineer |

## Locations standardised to a city

Distinct `location` values: 10,065 → distinct `city`: **1,271**. Rules: drop a `Hybrid -` / `Remote -` / `WFH -` prefix, take the first listed place, drop a neighbourhood in brackets (`Kolkata(Chinar Park)` → Kolkata), and merge alternative names (Bangalore → Bengaluru, Gurugram → Gurgaon, New Delhi → Delhi NCR, Mumbai Suburban → Mumbai, …). `location` keeps the full original text, so multi-city postings are not lost.

| City | Rows | Location strings merged into it |
|---|---|---|
| Bengaluru | 15,648 | 496 |
| Hyderabad | 11,074 | 478 |
| Pune | 8,187 | 564 |
| Mumbai | 6,671 | 680 |
| Chennai | 5,985 | 420 |
| Gurgaon | 4,904 | 202 |
| Noida | 4,796 | 444 |
| Ahmedabad | 2,382 | 222 |
| Kolkata | 1,880 | 361 |
| Remote | 1,722 | 1 |
| Navi Mumbai | 1,146 | 71 |
| Thane | 1,012 | 140 |

Most common renames (first listed place → standard city):

| Written as | Becomes | Rows |
|---|---|---|
| Gurugram | Gurgaon | 4,554 |
| Hybrid - Hyderabad | Hyderabad | 1,414 |
| Hybrid - Bengaluru | Bengaluru | 1,072 |
| Hybrid - Pune | Pune | 963 |
| Mumbai Suburban | Mumbai | 754 |
| New Delhi | Delhi NCR | 434 |
| Hybrid - Noida | Noida | 344 |
| Hybrid - Chennai | Chennai | 325 |
| Hybrid - Gurugram | Gurgaon | 257 |
| Hybrid - Kolkata | Kolkata | 165 |

`Remote` is kept as its own value rather than forced into a city.

## Companies

Distinct company names 18,669 → 18,560 after trimming, consistent capitalisation and turning the placeholders `NA` and `.` into NULL.

## Fixes made to the cleaning job on D4

Found by running the job on the full dataset in HDFS; each is commented in `clean_jobs_spark.py`.

1. **Title abbreviations with a dot** (`Sr. Software Engineer`) became `Senior. Software Engineer` and did not merge with `Senior Software Engineer`. The optional dot now sits after the word boundary in the regex, and a dot that ends a sentence (`Key Accounts Manager.`) is dropped, while dots inside tokens (`.Net`, `Vue.js`, `4.3 LPA`) stay.
2. **Re-posts differing only in case or spacing** were kept as separate jobs. The re-post key is now compared case- and space-insensitively, keeping the row with the smallest job ID so the result is the same on every run.
3. **Repeated job IDs.** A few IDs label two slightly different rows. One row per ID is kept, because MongoDB documents and every later join are keyed on it.
4. **Placeholder companies** `NA` and `.` became companies named `Na` and `.`. They are now NULL.
5. **Mumbai Suburban** is merged into Mumbai.

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit src/clean_audit.py
```

## Hand-off

- **D5:** `clean_jobs_spark.py` writes these 88,089 rows, plus canonical skills, to `hdfs:///user/hive/warehouse/jobs_clean` as Parquet.
- **Preethi:** her parsing rules agree with the job board's own numbers as shown above. Re-run her D6-D10 queries on the D5 output so the report uses one row count throughout.
