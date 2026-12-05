# D6 — Top demanded skills chart, on real data from MongoDB (Nishanth)

Date: 5 December 2026 · Status: **done**. The Skills view draws both its charts from the real `top_skills` collection. The smoke test checks, bar by bar, that the chart shows exactly what MongoDB holds.

## What changed

| File | Change |
|---|---|
| `src/dashboard/views/skills.py` | The bar and the scatter now read `load("top_skills")`, the real 138 skills, instead of the D5 sample documents. Streamlit's built-in bar chart is gone |
| `src/dashboard/charts.py` | `demand_vs_pay` can print names on chosen dots and shows the salary sample size on hover. All axes get `automargin`, so long names like *Operations Management* are never cut off |
| `src/dashboard/test_dashboard.py` | New real-data check: the bar must list the top 15 skills of `top_skills` with their exact counts, and the scatter must have one dot per skill with at least 30 salary-disclosing postings |
| `data/docs/dashboard/d6-skills-charts.png` | Both charts on the real data, for the report |

## The two charts

![Most demanded skills and demand against pay, real data](d6-skills-charts.png)

**Most demanded skills.** A horizontal bar, largest at the top, with a "Skills to show" control for 10, 15, 25 or 40. Hovering a bar shows the count, the share of postings that list any skill, the average advertised pay, and how many postings that pay figure rests on. A sentence under the chart is built from the data, not typed in: *Sales is asked for in 15,440 postings, 20.1% of those that list any skill.*

**Demand against pay.** One dot per skill, postings on a log axis against average advertised pay. Only skills with **at least 30 postings that state pay** are drawn: 119 of 138. That is the same floor Preethi uses for the highest-paying table, so one outlier salary can't put a rare skill at the top. Ten skills are named on the chart: the five most asked-for and the five best paid. All the others show their name on hover.

The *Highest paying skills* table on the right stays as it was, with clearer column names (*postings stating pay*, *average pay*, *vs all postings*).

## What the real data shows

| | Skill | Postings | Average pay |
|---|---|---|---|
| Most asked for | Sales | 15,440 | ₹5.2L |
| | Customer Service | 8,165 | ₹3.4L |
| | Operations Management | 6,699 | ₹7.7L |
| Best paid (≥ 30 stating pay) | NLP | 49 stating pay | ₹25.6L |
| | Generative AI | 115 stating pay | ₹25.1L |
| | PyTorch | 32 stating pay | ₹23.3L |

The scatter makes Preethi's D10 finding visible at a glance: the most common skills sit bottom right (many postings, ordinary pay), and the best-paid ones sit top left (few postings, high pay). The tech skills (Python, Java, SQL) are in between: in the top 15 by demand, and paid around ₹16-18L on average.

## Checks

```
python src/dashboard/test_dashboard.py

Dashboard smoke test (Data: MongoDB · jobmarket)
Chart previews read sample data from: MongoDB · jobmarket_sample

PASS  Skills       4 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Locations    4 sections, 1 Plotly, postings 88,089, median ₹4.2L
PASS  Salary       7 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Skill graph  5 sections, 1 Plotly, postings 88,089, median ₹4.2L
Real-data charts matched against the source: skills_bar, skills_scatter

4 of 4 views pass.
```

*Real-data charts matched* means the test read the chart that was actually drawn (Plotly's own JSON, decoded) and compared it with `top_skills`:

- `skills_bar`: the 15 skill names in order and their 15 counts are identical to the top 15 of the collection;
- `skills_scatter`: 119 dots, one per skill with at least 30 salary-disclosing postings.

It passes reading from MongoDB and with `--no-mongo` (the committed files), so the chart is right whichever source answers. Both charts were also exported to an image and checked by eye.

## Run it

```powershell
python src/dashboard/test_dashboard.py
streamlit run src/dashboard/app.py
```

## Hand-off

- **Preethi:** `d6-skills-charts.png` is ready for the report's results section. The numbers come from the 88,089-row data.
- **Next, D7:** the jobs-by-location chart, from `city_demand` with median pay and the `reliable` flag from `location_salary`.
