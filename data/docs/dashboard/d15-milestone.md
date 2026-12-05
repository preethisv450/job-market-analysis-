# D15 — Milestone: analytics, salary prediction and skill network all on the dashboard (Nishanth)

Date: 5 December 2026 · Status: **done**. Milestone D15 (timeline): *analytics, salary prediction and skill network all on the dashboard.* All four views now draw from the project's real collections. The last two charts on Streamlit's built-in chart (PageRank and feature importance) are now Plotly, and are checked against their collections like the rest. **9 real-data charts, 13 feature checks and the 20-point audit all pass.**

## What changed

| File | Change |
|---|---|
| `src/dashboard/views/graph.py` | *Most central skills* is a Plotly bar on `skill_nodes`, with cluster and postings on hover and a sentence on what PageRank means |
| `src/dashboard/views/salary.py` | *What drives the prediction* is a Plotly bar on `feature_importance`, with readable feature names and a sentence computed from the data |
| `src/dashboard/test_dashboard.py` | Real-data checks `graph_pagerank` and `model_importance` |

## Readable feature names

The model's feature names are written for code (`exp_band: 10+ (Lead/Principal)`, `skill: Python`, `log_company_reviews`). On screen they become *Experience: 10+ (Lead/Principal)*, *Skill: Python*, *Company reviews (log)*. `readable_feature()` maps the six numeric features by name and the encoded ones by prefix (experience, skill, city, role, title level), so a new skill or city level from a retrained model is named correctly with no code change.

What it shows on the real model (`feature_importance`, Random Forest): **years of experience alone is 44%** of the model's decisions, and all experience features together are **73%**. Number of skills, then Python, company rating and title level follow. The sentence under the chart computes both shares from the data.

## The dashboard at D15

| View | On real data | Checked |
|---|---|---|
| Skills | most demanded; demand against pay; highest-paying table | `skills_bar`, `skills_scatter`; audit |
| Locations | postings by city; pay by city; city and role × city tables | `city_bar`, `city_pay`; audit |
| Salary | bands; year by year; by role; model comparison; feature importance; Predict form, accuracy and estimate (from `salary_predictions`) | `salary_bands`, `salary_years`, `model_importance`; 8 Predict checks; audit |
| Skill graph | interactive network; PageRank; clusters; strongest pairs | `skill_network`, `graph_pagerank` |
| All | headline cards, banner, filters | audit; 5 filter checks |

**Still waiting on data from Pragna**, with the dashboard saying so on screen rather than faking it:

- `salary_predictions`, or its CSV sample: the accuracy chart and the estimate. Both are built and tested with a stand-in, and both work on the demo machine with her MongoDB;
- `skill_city_exp_counts`: the Skills view's city and experience filter, also built and tested.

## Checks

```
python src/dashboard/test_dashboard.py
Real-data charts matched against the source: skills_bar, skills_scatter, city_bar, city_pay, salary_bands, salary_years, model_importance, graph_pagerank, skill_network
4 of 4 views pass, 13 of 13 feature checks pass.

python src/dashboard/audit.py
20 of 20 checks pass.
```

## Next, D16

Polish: one look across all views (theme, labels, number formats, loading states), and a quieter test output.
