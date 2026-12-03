# Data dictionary — Indian job market dataset

Source file `jobs.csv` · 97,929 rows · 17 columns · profiled on a 20,000-row sample · generated 2026-12-03 by `src/make_data_dictionary.py`

Column names in this dataset are mapped to the canonical names the code uses in `src/config.py`. Every script refers to the canonical name, so a different source CSV only needs a change there.

| # | Column | Canonical name | Type | Filled | Distinct | Example | Meaning | Used for |
|---|--------|----------------|------|--------|----------|---------|---------|----------|
| 1 | `title` | job_title | string | 100.0% | 13,886 | Sr. HR Recruiter (NON IT) | Job title as advertised. Free text, inconsistent casing. | Grouping key for average salary by role (D7) |
| 2 | `jobId` | job_id | integer | 100.0% | 19,953 | 270925008041 | Unique identifier for the posting, used to de-duplicate. | — |
| 3 | `currency` | — | string | 100.0% | 2 | INR | Currency of the salary figures. Effectively constant (INR). | — |
| 4 | `jobUploaded` | — | string | 100.0% | 21 | 6 Days Ago | Age of the posting as relative text ('6 Days Ago'), not an absolute date. No scrape date is given, so it cannot be converted to a calendar date. | — |
| 5 | `companyName` | company | string | 100.0% | 6,913 | Orion | Hiring company or the consultancy posting on its behalf. | — |
| 6 | `tagsAndSkills` | skills_raw | long text | 99.1% | 18,247 | Communication,Manpower,Staffing,Convincing Power,Hiring,Recr | Skills required, usually delimited. Canonicalised by src/skills.py. | Source of the D6 skill counts and the D14 skill graph |
| 7 | `experience` | experience_raw | string | 97.2% | 210 | 2-4 Yrs | Required experience as free text, usually a range in years. | Feature and the D8 experience-band grouping |
| 8 | `salary` | salary_raw | string | 100.0% | 811 | 2-4 Lacs PA | Advertised pay as free text, including 'Not Disclosed'. Parsed by src/parse_rules.py. | Target variable for the MLlib model (D11-D13) |
| 9 | `location` | location | string | 100.0% | 3,693 | Kolkata(Chinar Park) | Advertised work location. May hold several cities separated by commas. | Grouping key for postings by city (D7) |
| 10 | `companyId` | — | integer | 100.0% | 6,871 | 645563.0 | The job board's internal identifier for the company. Use it, not the name, to count distinct employers. | — |
| 11 | `ReviewsCount` | — | integer | 54.3% | 849 | 5162.0 | Number of employee reviews the company has on the board. A property of the company, not the job. | — |
| 12 | `AggregateRating` | — | decimal | 54.3% | 41 | 4.0 | The company's average employee rating out of 5. A property of the company, not the job. | — |
| 13 | `jobDescription` | description | long text | 100.0% | 17,711 | Preferred candidate profile . . | Full job description text. | — |
| 14 | `minimumSalary` | — | integer | 99.1% | 116 | 200000.0 | The board's own parsed lower bound, annual INR. WARNING: undisclosed pay is stored as 0.0, not null. | — |
| 15 | `maximumSalary` | — | integer | 99.1% | 152 | 400000.0 | The board's own parsed upper bound, annual INR. Same 0.0-for-undisclosed problem. | — |
| 16 | `minimumExperience` | — | integer | 99.1% | 27 | 2.0 | The board's own parsed lower bound of required experience, in years. | — |
| 17 | `maximumExperience` | — | integer | 99.1% | 32 | 4.0 | The board's own parsed upper bound of required experience, in years. | — |

## Readiness check

All columns the analytics requires are present.

Absent optional columns and the consequence: no trend chart on the dashboard.

