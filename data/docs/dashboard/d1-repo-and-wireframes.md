# D1 — Repo access and dashboard wireframes (Nishanth)

Date: 5 December 2026 · Status: **done**. I have collaborator access, the branch flow works, and the four views are mapped onto the data that already exists.

## Repo

Preethi created the repo on 3 December, before my D1, so I did not make a second one. Today I joined it and set up the same flow Preethi and Pragna use:

| | |
|---|---|
| Repo | `github.com/preethisv450/job-market-analysis-`, branch `main` |
| My access | Collaborator (write), invited by Preethi |
| Branches | `feature/nishanth-dN-<topic>`, one per day, PR into `main`, merged after a check |
| Commits | `DN: <what changed>`, the same style as `D9: ...` and `D15: ...` |
| My docs | `data/docs/dashboard/dN-*.md`. Pragna's `data/docs/dN-*.md` names are taken, so mine go in their own folder |
| My code | `src/dashboard/` |

```bash
git clone https://github.com/preethisv450/job-market-analysis-.git
cd job-market-analysis-
git checkout -b feature/nishanth-d1-wireframes
# ... work ...
git push -u origin feature/nishanth-d1-wireframes      # then open the PR on GitHub
```

## What already exists

`src/dashboard/app.py` (376 lines) is already in the repo and reads MongoDB with a CSV fallback. Pragna's D9 doc names its collections, and her D10 doc checked three of its tabs. My job is to turn it into the four views below. That means a sidebar, filters, Plotly charts, a real Predict Salary page and an interactive graph, all built on the collections the pipeline already fills, so nobody upstream has to rename anything.

Every number in the sketches below is real, taken from the committed results in `data/docs/results/` (88,089 postings, D5 cleaning).

## Layout shared by all views

```
+--------------------+-------------------------------------------------------------+
| JOB MARKET         |  <view title>                          reading from MongoDB |
| ANALYTICS          |                                                             |
|                    |  +-----------+ +-----------+ +-----------+ +-------------+  |
| View               |  | Postings  | | Companies | | Cities    | | Median pay  |  |
|  (o) Skills        |  |  88,089   | |  18,559   | |  1,271    | |   ₹4.2L     |  |
|  ( ) Locations     |  +-----------+ +-----------+ +-----------+ +-------------+  |
|  ( ) Salary        |                                                             |
|  ( ) Skill graph   |  i  Salary figures cover the 37% of postings that state pay |
|                    |                                                             |
| Filters            |  +-------------------------------------------------------+  |
|  Role       [All v]|  |                                                       |  |
|  City       [All v]|  |                  main chart (Plotly)                  |  |
|  Experience [All v]|  |                                                       |  |
|                    |  +-------------------------------------------------------+  |
| Data: 05 Dec 01:24 |  table / secondary chart                                    |
+--------------------+-------------------------------------------------------------+
```

The headline cards come from `headline` and are the same on every view. The disclosure banner stays on every view, because every salary on screen describes only the 32,968 postings that state pay. The "Data:" line in the sidebar reads `meta.loaded_at`, so in the demo we can show the numbers are fresh.

## View 1: Skills

*Which skills do employers ask for, and which of them pay?*

```
 Most demanded skills                                   Show top [15 v]
 Sales                  |████████████████████████████  15,440  (20.1%)
 Customer Service       |███████████████               8,165
 Operations Management  |████████████                  6,699
 Business Development   |███████████                   6,413
 SAP                    |███████████                   6,209
 ...
 ------------------------------------------------------------------------
 Demand against pay (scatter)              | Highest-paying skills (table)
   pay ^   o scarce, well paid             |  skill   postings  avg   vs mkt
       |        o                          |  ...
       |  o  o      o  common, ordinary    |
       +----------------------> postings   |
```

| Element | Chart | Collection | Fields |
|---|---|---|---|
| Most demanded | horizontal bar, sorted, top N 10/15/25/40 | `top_skills` (138) | `skill`, `posting_count`, `pct_of_postings` |
| Demand against pay | scatter, hover shows the skill name, log x-axis | `top_skills` | `posting_count`, `avg_salary`, `salary_sample_size` |
| Highest paying | table, at least 30 postings | `skill_premium` (119) | `skill`, `n`, `avg_salary`, `premium_pct` |

## View 2: Locations

*Where is the hiring, and what does each city pay?*

```
 Postings by city (top 12)               | Median salary, same cities
 Bengaluru  |██████████████████  15,648  | Bengaluru  ₹4.6L
 Hyderabad  |█████████████       11,074  | Hyderabad  ₹5.5L
 Pune       |█████████            8,187  | Pune       ₹5.0L
 Mumbai     |███████              6,671  | Mumbai     ₹4.0L
 Chennai    |██████               5,985  | Chennai    ₹4.0L
 ------------------------------------------------------------------------
 City table: city | postings | median | P25-P75 | disclosed % | reliable
 Role x city (top pairs): Sales Executive · Chennai · 39 postings · ₹3.3L
```

| Element | Chart | Collection | Fields |
|---|---|---|---|
| Postings by city | horizontal bar | `city_demand` (1,271) | `city`, `posting_count`, `pct_of_postings` |
| Median by city | bar, same order | `location_salary` (D8) | `median_salary`, `p25_salary`, `p75_salary`, `reliable` |
| Role x city | table | `role_city_salary` (75), `mr_role_city_counts` (72,405) | `role`, `city`, `posting_count`, `avg_salary` |

`location_salary` is used for pay because it has the exact median and a `reliable` flag. Cities whose salary sample is too small are greyed out rather than ranked, which follows Preethi's D10 floor of 200 salary-disclosing postings.

## View 3: Salary (two tabs)

### Tab A: Salary by experience

```
 Median salary by experience band
 ₹L
 17 |                                        ██
 10 |                              ██        ██
  4 |                    ██        ██        ██
  3 |          ██        ██        ██        ██
  2 |  ██      ██        ██        ██        ██
    +--------------------------------------------------
     0-1      1-3       3-6       6-10      10+   years
     ₹2.3L    ₹3.0L     ₹4.3L     ₹10.0L    ₹17.0L
   (whiskers: P25-P75, which widen with seniority)
 ------------------------------------------------------------------------
 Year by year: median and mean (line), years with 10+ postings
```

| Element | Chart | Collection | Fields |
|---|---|---|---|
| By band | bar with P25-P75 error bars | `exp_vs_salary` (6) | `exp_band`, `median_salary`, `p25_salary`, `p75_salary` |
| By year | line, median and mean | `salary_by_exp_year` (26) | `years_experience`, `median_salary`, `avg_salary` |
| By role | table, top 15 by median | `salary_by_role` (324) | `role`, `median_salary`, `salary_sample_size` |

The `Unknown` band (2,060 postings) is left out of the chart and kept in the table.

### Tab B: Predict salary

```
 Predict a salary
 Role        [ Software Engineer      v ]
 Skills      [ Python x ][ SQL x ][ AWS x ][ + ]      (132 known skills)
 Experience  [-----o------------]  4 years
 City        [ Bengaluru              v ]
                   [ Predict ]
 +------------------------------------------------------------+
 |  Estimated advertised salary   ₹X.XL    (range ₹A – ₹B)     |
 |  Random Forest · RMSE ₹6.7L · R² 0.44 on held-out postings  |
 +------------------------------------------------------------+
 Actual vs predicted (scatter, held-out postings, y = x line)
 Model comparison: LR / RF / GBT    ·    What drives the prediction (top 15)
```

| Element | Source |
|---|---|
| Form options | `ml_feature_manifest.json`: `city_cat` levels, 132 `skills_vocab`, `title_level_rules` for role |
| Estimate | the saved model (`salary_model`) or the stored predictions in `salary_predictions` (D13: one per posting, with a range) |
| Actual vs predicted | `salary_predictions` |
| Model comparison | `model_metrics`, `model_run` |
| Drivers | `feature_importance` (447 features) |

The warning stays under the result: this is advertised pay for postings that disclose it, not advice.

## View 4: Skill graph

*Which skills are asked for together?*

```
 Skill network                  Cluster [All v]   Min postings together [--o--]
          (SQL)────(Python)────(Pandas)
            │        │    ╲
        (Excel)    (AWS)  (Machine Learning)──(TensorFlow)
                     │
                 (Docker)            node size = PageRank, colour = cluster
                                     edge width = lift, hover = co-occurrence
 ------------------------------------------------------------------------
 Most central (PageRank): Python 0.041 · Sales 0.036 · Java 0.030 · SQL 0.029
 Clusters: Data engineering & big data (81) · Sales & marketing (40) · Data science & ML (16)
 Strongest pairs by lift: Business Development + Sales (4,975 together, lift 3.4)
```

| Element | Chart | Collection | Fields |
|---|---|---|---|
| Network | PyVis, interactive, embedded with `components.html` | `skill_nodes` (137), `skill_edges` (3,135) | `skill`, `pagerank`, `cluster_id`, `cluster_name`; `skill_a`, `skill_b`, `cooccurrence`, `lift` |
| Central skills | bar | `skill_nodes` | `pagerank`, `degree` |
| Clusters | expanders | `skill_clusters` (3) | `cluster_name`, `size`, `central_skill`, `members` |
| Pairs | table | `skill_edges` | `lift`, `conf_a_to_b` |

All 3,135 edges in one picture would be a hairball. By default the graph shows the 150 edges with the highest lift among pairs that appear together in at least 10 postings, and the slider changes that limit.

## What mapping the data found

These came up while matching each chart to a real field. They decide the next few days:

1. **Filters cannot slice most charts yet.** `top_skills`, `city_demand` and `exp_vs_salary` are totals with no role, city or experience dimension. Only `mr_role_city_counts` and `role_city_salary` have two dimensions, and neither has skills. A city filter on the skills chart needs a skill x city x experience-band count. That is my D2 request to Pragna: one collection, `skill_city_exp_counts`, with fields `skill`, `city`, `exp_band`, `posting_count`, `avg_salary`. It is a groupBy over the D5 Parquet she already has. Until it exists, the D8 filters apply only where the data supports them, and the sidebar says so instead of silently ignoring a filter.
2. **A fresh clone shows "No results found".** The CSV fallback reads `out/results/`, which is in `.gitignore`. The committed copies live in `data/docs/results/`. On D3 the fallback will check `data/docs/results/` as well, so the dashboard opens on any laptop without MongoDB or the pipeline. That is our safety net for the demo.
3. **Plotly and PyVis are not in `requirements.txt`.** The timeline uses them for every chart and for the graph. I added them today.
4. **`industry_demand` is always empty**, because the dataset has no industry column (Pragna's D9). It comes out of the plan; it is not one of the four views.
5. **The current app has five tabs, and the plan has four views.** The "Salary model" tab moves under Salary as Tab B, next to the prediction it explains.

## Done today

| Check | Result |
|---|---|
| Collaborator access, can push a branch | done |
| Branch `feature/nishanth-d1-wireframes` pushed, PR opened | done |
| Four views sketched, every chart mapped to a collection and field that exists | done: 17 elements, 15 collections |
| Gaps listed, with the D2 request for Pragna | done (above) |
| `requirements.txt`: `plotly`, `pyvis` added | done |
| Wireframes agreed with Preethi and Pragna | ☐ tick after the team looks at the PR |

## Hand-off

- **Pragna (D2):** request 1 above, the `skill_city_exp_counts` collection. I'll send the full collection design tomorrow.
- **Preethi:** the Skills and Locations views use your `skill_premium` floor (30) and the D10 city floor (200). Tell me if either has changed.
- **Next, D2:** install MongoDB locally the same way Pragna did (official tarball, no admin), load the committed results, and finalise the collection design.
