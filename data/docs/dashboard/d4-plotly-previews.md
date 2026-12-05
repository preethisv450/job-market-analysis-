# D4 — Plotly charts, drawn with dummy data (Nishanth)

Date: 5 December 2026 · Status: **done**. Six Plotly charts render with dummy data inside the views, and all four views pass the smoke test with the new chart counts.

## What was built

| File | What it does |
|---|---|
| `src/dashboard/charts.py` | Plotly builders used from now to D15: `hbar`, `demand_vs_pay`, `band_bar`, `actual_vs_predicted`, `network` |
| `src/dashboard/dummy.py` | Dummy data for each chart, **with the exact column names of the MongoDB collection** it will read later |
| `src/dashboard/views/*.py` | Each 🛠️ placeholder for a chart is now a collapsed preview holding that chart on dummy data |
| `src/dashboard/test_dashboard.py` | Also counts the Plotly charts in each view |
| `data/docs/dashboard/d4-chart-previews.png` | The six previews in one image, for the report and slides |

The dummy data uses the real column names (`posting_count`, `median_salary`, `p25_salary`, `reliable`, `pagerank`, `lift` …). So D6-D15 only change the line that passes data to the chart, from `dummy.top_skills()` to `load("top_skills")`. The chart code is already tested against the shape it will get. Names are plainly fake (*Skill A*, *City B*, *Cluster 1*), and every preview says "dummy data", so a screenshot can never be mistaken for a finding.

## The six charts

![The six chart previews on dummy data](d4-chart-previews.png)

| View | Chart | Builder | Goes live |
|---|---|---|---|
| Skills | most demanded skills, horizontal bar, largest at the top | `hbar` | D6 |
| Skills | postings against average pay, one dot per skill, log x-axis | `demand_vs_pay` | D6 |
| Locations | postings by city; cities with a small salary sample drawn grey | `hbar(muted="reliable")` | D7 |
| Salary | median pay per experience band, P25-P75 as whiskers | `band_bar` | D9 |
| Salary | advertised against predicted salary, dotted line = perfect prediction | `actual_vs_predicted` | D12 |
| Skill graph | network: size = PageRank, colour = cluster, line width = lift | `network` | D14 |

## Style rules, written into `charts.py`

- **One colour per job.** A single series is always blue (`#257de0`). The skill clusters take the first three categorical colours in a fixed order: blue, orange, aqua. Three is the most that stay distinguishable in a scatter or network for colour-blind readers. There are exactly 3 clusters (Preethi's D15), so no fourth colour is needed.
- **Grey means "small sample"**, never another series. It is used for the cities below the 200-posting salary floor.
- **One y-axis per chart.** Pay and postings are never put on two scales in one chart. Skills uses two charts side by side instead.
- **Every mark has a hover tooltip** (skill, count, pay in lakhs). No number is printed on every bar.
- **Thin bars with rounded ends, faint grid, transparent background**, so charts match Streamlit's light and dark themes.
- Pay is shown in **lakhs a year** everywhere, matching the headline cards.

## Tried on the real data too

Two builders were also run on the committed results, to check they hold up before D6 and D14:

- `demand_vs_pay` on `top_skills` (138 skills): readable at once, with tick labels at 100, 1k and 10k.
- `network` on `skill_nodes` (137) and `skill_edges` (3,135). The first version drew the 150 highest-lift pairs overall. Those turned out to be mostly rare niche pairs (*Graphic Design + Corel Draw*), which split the picture into small islands. The builder now takes the **40 most central skills by PageRank** first, then the 150 highest-lift pairs among them that appear together in at least 10 postings. On the real data this shows the tech cluster (Python, SQL, Java, AWS …) and the sales cluster (Sales, Business Development, Marketing …), joined through Project Management and SAP. Names are printed on the 20 biggest nodes; the rest show on hover. D14 keeps these filters and makes the graph interactive with PyVis.

## Checks

```
python src/dashboard/test_dashboard.py --no-mongo

Dashboard smoke test (Data: files · data/docs/results/)

PASS  Skills       4 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Locations    4 sections, 1 Plotly, postings 88,089, median ₹4.2L
PASS  Salary       7 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Skill graph  5 sections, 1 Plotly, postings 88,089, median ₹4.2L

4 of 4 views pass.
```

Every chart was also exported to an image and checked by eye: no overlapping labels, axes titled, and grey only on the small-sample cities. That image is `d4-chart-previews.png`.

## Hand-off

- **Preethi:** `d4-chart-previews.png` shows the chart types the report can describe. The real versions arrive D6-D15.
- **Next, D5:** connect the dashboard to MongoDB with sample documents, so the charts read from MongoDB end to end.
