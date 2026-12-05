# D9 — Salary by experience chart (Nishanth)

Date: 5 December 2026 · Status: **done**. The Salary view draws two Plotly charts from real data in MongoDB: pay by experience band, and pay year by year. The smoke test checks both value by value, and checks that the experience filter highlights the chosen band in both.

## What changed

| File | Change |
|---|---|
| `src/dashboard/views/salary.py` | The band chart and the year-by-year chart are now Plotly on real data. The D4 preview of the band chart is gone. The band table has readable column names |
| `src/dashboard/charts.py` | `band_bar` takes `highlight` for the filtered band. New `year_lines`: median and mean per year on one axis, hollow points where the sample is small, and an optional shaded band |
| `src/dashboard/test_dashboard.py` | Real-data checks for both charts; the experience filter check now also checks the highlight and the shading |
| `data/docs/dashboard/d9-salary-charts.png` | Both charts on the real data, for the report |

## The two charts

![Salary by experience band, and year by year](d9-salary-charts.png)

**Salary by experience band** (`exp_vs_salary`). One bar per band: the bar is the median advertised pay, and the whisker runs from P25 to P75. The *Unknown* band (2,060 postings with no experience stated) is left out of the chart and kept in the table under it.

| Band | Median | Middle half | Stating pay |
|---|---|---|---|
| 0-1 (Fresher) | ₹2.2L | ₹1.6L – ₹3.0L | 1,545 |
| 1-3 (Junior) | ₹3.0L | ₹2.2L – ₹3.8L | 9,297 |
| 3-6 (Mid) | ₹4.2L | ₹3.2L – ₹5.9L | 11,623 |
| 6-10 (Senior) | ₹10.0L | ₹6.0L – ₹16.0L | 6,228 |
| 10+ (Lead/Principal) | ₹17.0L | ₹10.5L – ₹25.0L | 3,069 |

The caption under the chart is computed from the data: median pay rises **7.6×** from freshers to 10+ years. The whisker grows much faster than the bar. A fresher's middle half spans ₹1.4L; at 10+ years it spans ₹14.5L. Experience predicts pay well early in a career and much less at the top. The biggest step is from 3-6 to 6-10 years, where the median more than doubles.

**Year by year** (`salary_by_exp_year`). Median (solid blue) and mean (dotted orange) for each whole year of experience asked for, on one axis in lakhs. Both lines are named at their right end and in the legend. Points backed by **fewer than 100 salary-disclosing postings are hollow**. Those are years 17, 19 and 21-25, so the spike at 24 years (13 postings) is visibly weaker evidence than the steady climb up to 15. The mean is above the median in 25 of 26 years (all but 16 years), which is the right-skew Pragna's D8 doc describes. The caption counts this from the data instead of claiming "every year".

## With the experience filter

Picking a band in the sidebar (D8):

- turns that band's bar **orange** in the band chart;
- shades the same years on the year-by-year chart, for example 3 to 6 years for *3-6 (Mid)*. The year ranges follow `experience_band()` in `src/parse_rules.py`, so the chart and the SQL agree on where a band starts and ends;
- shows the band's median, middle half and postings as cards (D8).

## Checks

```
python src/dashboard/test_dashboard.py

PASS  Skills       4 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Locations    5 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Salary       7 sections, 3 Plotly, postings 88,089, median ₹4.2L
PASS  Skill graph  5 sections, 1 Plotly, postings 88,089, median ₹4.2L
Real-data charts matched against the source: skills_bar, skills_scatter, city_bar, city_pay, salary_bands, salary_years

Filters (D8)
PASS  Locations, city=Pune
PASS  Salary, experience=3-6 (Mid)
PASS  Salary, role=Data Engineer
PASS  Skills, city=Pune (collection not loaded)
PASS  Skills, city=Pune + 3-6 (with skill_city_exp_counts)

4 of 4 views pass, 5 of 5 filter checks pass.
```

New in this run:

- `salary_bands`: the five bands in order. Each bar height equals the median in `exp_vs_salary`, and each whisker's ends equal that band's P25 and P75.
- `salary_years`: the years, the median line and the mean line each equal `salary_by_exp_year`.
- *Salary, experience = 3-6 (Mid)* now also checks that only the 3-6 bar is orange and that the year chart shades 3 to 6 years.

It passes reading from MongoDB and with `--no-mongo`.

## D10 milestone

*Batch analytics complete; three dashboard charts live on real data.* After D9, the Skills, Locations and Salary views all draw from real MongoDB data (six charts, each checked against its collection). D10 is the end-to-end check of all of them.

## Hand-off

- **Preethi:** `d9-salary-charts.png` is ready for the report. Note the hollow points if you quote the 20+ year figures.
- **Next, D10:** switch everything still on samples to real data, check every value against MongoDB, and record the D10 milestone.
