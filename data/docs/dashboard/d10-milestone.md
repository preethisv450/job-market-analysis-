# D10 — Milestone: three dashboard views live on real data, every value checked (Nishanth)

Date: 5 December 2026 · Status: **done**. Milestone D10 (timeline): *batch analytics complete; three dashboard charts live on real data.* The Skills, Locations and Salary views draw six charts from the real MongoDB collections. A new audit checks that those collections agree with each other and that every number printed on screen matches them: **20 of 20 checks pass**. With the chart-by-chart smoke test, every value the three views show has been checked against its source.

## Where things stand

| View | Charts on real data | Source collections | Checked by |
|---|---|---|---|
| Skills | most demanded (bar), demand against pay (scatter) | `top_skills`, `skill_premium` | test: `skills_bar`, `skills_scatter`; audit: 2 sentences |
| Locations | postings by city (bar), pay by city (median and middle half) | `city_demand`, `location_salary`, `role_city_salary` | test: `city_bar`, `city_pay`; audit: 1 sentence |
| Salary | by experience band (bar with whiskers), year by year (two lines) | `exp_vs_salary`, `salary_by_exp_year`, `salary_by_role` | test: `salary_bands`, `salary_years`; audit: 3 sentences |
| All views | four headline cards, disclosure banner | `headline` | audit |
| Filters | role, city, experience (D8) | as above | test: 5 filter checks |

Two parts still run on sample data, and both are scheduled: the actual-vs-predicted chart (D12, needs Pragna's `salary_predictions` sample) and the skill network (D14). The Skills city/experience filter waits on `skill_city_exp_counts` (D2 request to Pragna).

## The audit: `src/dashboard/audit.py`

The smoke test (`test_dashboard.py`) checks what is inside each chart: bar by bar, dot by dot. The audit checks the two things that test doesn't.

### 1. The collections agree with each other

These collections were computed by different jobs: Hive / Spark SQL (Preethi), Spark and MapReduce (Pragna). Totals that must be equal are compared across jobs:

| Check | Result |
|---|---|
| City postings add up to the total | `city_demand` 88,089 = `headline` 88,089 |
| City pay samples add up | 32,968 = `headline.postings_with_salary` 32,968 |
| Number of cities | 1,271 rows = `headline` 1,271 |
| Spark's city table agrees (D8) | `location_salary`: 88,089 postings, 32,968 stating pay |
| Experience bands add up | `exp_vs_salary`: 88,089 postings, 32,968 stating pay, including *Unknown* |
| Disclosure share | 32,968 ÷ 88,089 = 37.4% = `headline` 37.4% |
| Year-by-year sample | 31,742 = 32,968 stating pay − 1,206 with no experience − 20 in years with under 10 postings (left out by the query's `HAVING COUNT(*) >= 10`) |
| Hive skill counts = MapReduce (D9) | 138 of 138 skills identical |
| One denominator for every skill share | all 137 non-zero shares fit a single count of postings that list a skill: 76,886 – 76,892 |
| City medians inside their quartiles | 25 ranked cities, P25 ≤ median ≤ P75 in all |
| `reliable` means 200+ stating pay | smallest ranked city 202, largest unranked 190 |
| Band medians inside quartiles, rising with experience | ₹2.2L → ₹3.0L → ₹4.2L → ₹10.0L → ₹17.0L |

Two of these are worth a line each:

- **Year-by-year sample.** This doesn't just say "close". It accounts for every missing posting: 1,206 have no experience stated, and 20 fall in years with too few postings for the query to report. If a cleaning change ever dropped rows, this check would catch it.
- **One denominator.** Each skill's `pct_of_postings` is rounded to 2 decimals, so on its own it only pins its denominator to a small range. All 137 ranges overlap, at about 76,890 postings that list at least one skill. So every share on the Skills view was computed against the same base, and "% of postings listing skills" is the right label for it. 88,089 − ~76,890 ≈ 11,200 postings list no recognised skill.

### 2. The screen agrees with the collections

The app is opened headless on each view, and every number printed as text is compared with a value recomputed from the collections:

| On screen | Value |
|---|---|
| Headline cards | Postings 88,089 · Companies 18,559 · Cities 1,271 · Median salary ₹4.2L |
| Disclosure banner | 37% of postings that state pay (32,968 of 88,089) |
| Skills sentence | Sales, 15,440 postings, 20.1% |
| Scatter sentence | 119 of 138 skills drawn |
| Locations sentence | the top 12 cities hold 74% of all 88,089 postings, across 1,271 places |
| Salary bands sentence | ₹2.2L for freshers → ₹17.0L at 10+ years, 7.6× |
| Year-by-year sentence | the mean is above the median in 25 of 26 years |
| Unknown band sentence | 2,060 postings with no experience stated |

None of these sentences is typed in. Each is built from the data when the page draws, and the audit checks it the same way. If Pragna re-runs the pipeline, the sentences change with the numbers, and the audit still checks them.

## Results

```
python src/dashboard/audit.py
D10 audit · data: MongoDB · jobmarket
...
20 of 20 checks pass.

python src/dashboard/test_dashboard.py
...
Real-data charts matched against the source: skills_bar, skills_scatter, city_bar, city_pay, salary_bands, salary_years
...
4 of 4 views pass, 5 of 5 filter checks pass.
```

Both pass reading from MongoDB and with `--no-mongo` (the committed files).

## Hand-off

- **Preethi, Pragna:** before the demo, run `bash run_pipeline.sh`, then `python src/load_results.py`, then `python src/dashboard/audit.py`. If the audit says 20 of 20, the numbers on screen are the pipeline's numbers. If a check fails, its line names the two collections that disagree.
- **Pragna:** the two open requests are unchanged: `skill_city_exp_counts` (Skills filter) and a 2,000-row sample of `salary_predictions` (D12 chart).
- **Next, D11:** the Predict Salary form: role, skills, experience and city, with input checks.
