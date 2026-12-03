# Data quality notes

Source `jobs.csv` · 97,929 rows · 17 columns · generated 2026-12-03 by `src/profile_data.py`

## Missing values per column

| Column | Nulls | % null | Blank strings | Effectively missing % |
|--------|-------|--------|---------------|-----------------------|
| `title` | 0 | 0.0% | 0 | 0.0% |
| `jobId` | 0 | 0.0% | 0 | 0.0% |
| `currency` | 0 | 0.0% | 0 | 0.0% |
| `jobUploaded` | 0 | 0.0% | 0 | 0.0% |
| `companyName` | 4 | 0.0% | 0 | 0.0% |
| `tagsAndSkills` | 571 | 0.6% | 0 | 0.6% |
| `experience` | 2,105 | 2.1% | 0 | 2.1% |
| `salary` | 0 | 0.0% | 0 | 0.0% |
| `location` | 0 | 0.0% | 0 | 0.0% |
| `companyId` | 0 | 0.0% | 0 | 0.0% |
| `ReviewsCount` | 35,252 | 36.0% | 0 | 36.0% |
| `AggregateRating` | 35,252 | 36.0% | 0 | 36.0% |
| `jobDescription` | 0 | 0.0% | 0 | 0.0% |
| `minimumSalary` | 571 | 0.6% | 0 | 0.6% |
| `maximumSalary` | 571 | 0.6% | 0 | 0.6% |
| `minimumExperience` | 571 | 0.6% | 0 | 0.6% |
| `maximumExperience` | 571 | 0.6% | 0 | 0.6% |

Most incomplete columns: `ReviewsCount` at 36.0%, `AggregateRating` at 36.0%, `experience` at 2.1%.

## Duplicate rows

- Fully identical rows: **247** (0.25%)
- Repeated `jobId`: **250**
- Same `title` + `companyName` + `location`: **13,084** (13.36%) — these are the re-posts the cleaning job drops.

## Salary formats in `salary`

1,339 distinct raw values collapse into 75 format patterns. Top 15:

| Format pattern | Rows | % | Example |
|----------------|------|---|---------|
| `Aaa aaa` | 64,076 | 65.4% | Not disclosed |
| `9-9 Aaaa AA` | 6,959 | 7.1% | 2-4 Lacs PA |
| `99-99 Aaaa AA` | 4,762 | 4.9% | 10-13 Lacs PA |
| `9-9.9 Aaaa AA` | 3,584 | 3.7% | 3-4.5 Lacs PA |
| `9.9-9.9 Aaaa AA` | 2,858 | 2.9% | 4.5-5.5 Lacs PA |
| `9.9-9 Aaaa AA` | 2,691 | 2.7% | 3.5-6 Lacs PA |
| `9-99 Aaaa AA` | 2,677 | 2.7% | 8-18 Lacs PA |
| `9.99-9 Aaaa AA` | 1,809 | 1.8% | 4.75-5 Lacs PA |
| `9.99-9.9 Aaaa AA` | 1,507 | 1.5% | 3.75-4.5 Lacs PA |
| `9.99-9.99 Aaaa AA` | 1,357 | 1.4% | 3.25-4.75 Lacs PA |
| `9-9.99 Aaaa AA` | 1,330 | 1.4% | 2-4.75 Lacs PA |
| `9.9-9.99 Aaaa AA` | 934 | 1.0% | 1.5-4.75 Lacs PA |
| `99-99.9 Aaaa AA` | 519 | 0.5% | 18-22.5 Lacs PA |
| `99,999-9 Aaaa AA` | 508 | 0.5% | 70,000-2 Lacs PA |
| `Aaaa` | 333 | 0.3% | Unpaid |

### How the D4 rules handle them

| Outcome | Rows | % |
|---------|------|---|
| not_disclosed | 64,076 | 65.4% |
| parsed | 33,446 | 34.2% |
| unparseable | 333 | 0.3% |
| out_of_range | 74 | 0.1% |

**33,446 rows (34.2%) have a usable salary.** That is the population the MLlib model in D11-D13 trains on; the rest are NULL and excluded rather than zero-filled.

## Experience formats in `experience`

287 distinct raw values, 6 format patterns. Top 10:

| Format pattern | Rows | % | Example |
|----------------|------|---|---------|
| `9-9 Aaa` | 66,758 | 68.2% | 2-4 Yrs |
| `9-99 Aaa` | 19,886 | 20.3% | 6-11 Yrs |
| `99-99 Aaa` | 8,621 | 8.8% | 12-18 Yrs |
| `(null)` | 2,105 | 2.1% |  |
| `9 Aaa` | 540 | 0.6% | 0 Yrs |
| `99 Aaa` | 19 | 0.0% | 10 Yrs |

### How the D4 rules handle them

| Outcome | Rows | % |
|---------|------|---|
| parsed | 95,824 | 97.9% |
| not_disclosed | 2,105 | 2.1% |

## Skills column `tagsAndSkills`

- Rows with a skills value: 97,358
- Average skills per posting (5k sample): 2.0
- Rows where the dictionary matched nothing: 668 of 5,000 (13.4%) — mostly non-technical postings. If this is high and the postings are technical, add the missing spellings to `SKILL_DICTIONARY` in `src/skills.py`.

## What the cleaning job must therefore do

1. Drop fully duplicate rows and repeated title+company+location re-posts.
2. Parse salary and experience with `src/parse_rules.py`; leave undisclosed values NULL.
3. Canonicalise skills with `src/skills.py` and store them as an array column.
4. Trim whitespace and normalise casing on title, company and location.
5. Write Parquet partitioned for Hive, so the external table reads it directly.

