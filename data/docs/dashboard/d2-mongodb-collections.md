# D2 — MongoDB and the dashboard's collection design (Nishanth)

Date: 5 December 2026 · Status: **done**. MongoDB runs on my laptop, the committed results are loaded, and 17 of 17 required collections pass the check. The design below goes to Pragna, along with one new collection request.

## MongoDB on my laptop

Pragna's MongoDB runs on the cluster machine (her D9). I build the dashboard on a Windows laptop with no Hadoop or Spark. So I run my own MongoDB, same major version and same database name, and load it from the results committed in `data/docs/results/`. The dashboard code cannot tell the two apart: same address, same `jobmarket` database, same collection names.

| | |
|---|---|
| Server | MongoDB Community 8.0 for Windows x64 (MSI), the same major version as Pragna's 8.0.38 |
| Runs as | Windows service `MongoDB`, starts with the laptop |
| Address | `mongodb://localhost:27017`, database `jobmarket` |
| Python driver | `pymongo` 4.20, already in `requirements.txt` |
| Loaded from | `data/docs/results/`, the same files Preethi and Pragna commit |

```powershell
Get-Service MongoDB                                        # Status: Running
python src/load_results.py --results data/docs/results     # 17 collections
python src/dashboard/check_mongo.py                        # 17 of 17 required pass
```

## The design: one collection per chart's data

The rule is **one small collection per result table, already aggregated**. The dashboard never runs a query heavier than "fetch all documents" or "fetch the top N sorted by a field". The biggest collection a page reads is `skill_edges` at 3,135 documents, so every page loads at once, MongoDB or not.

Names follow the existing result files (`res_top_skills.csv` becomes `top_skills`). Pragna's Spark loader (D9) and `src/load_results.py` both use these names, so the dashboard works against either database.

Grouped by the five areas in my timeline:

### Skills

| Collection | Docs | Used by | Fields the dashboard needs | Index |
|---|---|---|---|---|
| `top_skills` | 138 | Skills: most demanded, demand against pay | `skill`, `posting_count`, `pct_of_postings`, `avg_salary`, `salary_sample_size` | `posting_count` desc |
| `skill_premium` | 119 | Skills: highest paying | `skill`, `n`, `avg_salary`, `premium_pct` | `avg_salary` desc |

### Locations

| Collection | Docs | Used by | Fields | Index |
|---|---|---|---|---|
| `city_demand` | 1,271 | Locations: postings by city | `city`, `posting_count`, `pct_of_postings`, `median_salary` | `posting_count` desc |
| `location_salary` | 1,271 | Locations: median and spread by city | `city`, `median_salary`, `p25_salary`, `p75_salary`, `reliable` | — |
| `role_city_salary` | 75 | Locations: role x city table | `role`, `city`, `posting_count`, `avg_salary` | — |
| `top_companies` | 50 | Locations: who is hiring | `company`, `posting_count`, `avg_salary` | — |

### Salary

| Collection | Docs | Used by | Fields | Index |
|---|---|---|---|---|
| `exp_vs_salary` | 6 | Salary: by experience band | `exp_band`, `median_salary`, `p25_salary`, `p75_salary` | — |
| `salary_by_exp_year` | 26 | Salary: year by year | `years_experience`, `median_salary`, `avg_salary` | — |
| `salary_by_role` | 324 | Salary: by role | `role`, `median_salary`, `salary_sample_size` | `avg_salary` desc |

### Predictions

| Collection | Docs | Used by | Fields | Index |
|---|---|---|---|---|
| `model_metrics` | 3 | Predict: model comparison | `model`, `rmse_lakhs`, `r2`, `chosen` | — |
| `model_run` | 1 | Predict: caption under the result | `dataset_rows_total`, `dataset_rows_with_salary`, `chosen_model` | — |
| `feature_importance` | 447 | Predict: what drives the prediction | `feature`, `importance` | — |
| `salary_predictions` | 88,089 on the cluster, 0 here | Predict: estimate, range, actual vs predicted | `job_id`, `city`, `exp_band`, `skills`, `advertised_salary`, `predicted_salary`, `predicted_low`, `predicted_high` | Pragna's: `job_id` unique, `predicted_salary`, `city` |

### Graph

| Collection | Docs | Used by | Fields | Index |
|---|---|---|---|---|
| `skill_nodes` | 137 | Graph: nodes, PageRank bar | `skill`, `postings`, `pagerank`, `cluster_id`, `cluster_name` | `pagerank` desc |
| `skill_edges` | 3,135 | Graph: edges, strongest pairs | `skill_a`, `skill_b`, `cooccurrence`, `lift` | `cooccurrence` desc |
| `skill_clusters` | 3 | Graph: cluster list | `cluster_id`, `cluster_name`, `size`, `central_skill`, `members` | — |

### On every view

| Collection | Docs | Used by | Fields |
|---|---|---|---|
| `headline` | 1 | the four cards and the disclosure banner | `total_postings`, `total_companies`, `total_cities`, `median_salary`, `pct_salary_disclosed` |
| `meta` | 1 | "Data loaded at" in the sidebar | `loaded_at` |

`skill_pairs` (3,135) also gets loaded because its file is in the results folder. The dashboard does not read it: `skill_edges` holds the same pairs with the graph's tie order.

## The check: `src/dashboard/check_mongo.py`

The table above is written into the script as the dashboard's contract. For every collection it reads the database (not the files) and checks four things:

1. the collection exists and is not empty;
2. its document count equals the row count of the file it was loaded from;
3. every field in the table above is present;
4. numbers are stored as numbers and flags as true/false, not as text.

It exits with code 1 if any required collection fails, so it can run before the demo. `salary_predictions` and the new `skill_city_exp_counts` (below) are marked *later*: reported as PENDING, never a failure.

### Result on my laptop

```
Status   View             Collection                Docs    File  Detail
----------------------------------------------------------------------------------------------------
PASS     All views        headline                     1       1  fields and count OK
PASS     All views        meta                         1       -  fields and count OK
PASS     Skills           top_skills                 138     138  fields and count OK
PASS     Skills           skill_premium              119     119  fields and count OK
PASS     Locations        city_demand              1,271   1,271  fields and count OK
PASS     Locations        location_salary          1,271   1,271  fields and count OK
PASS     Locations        role_city_salary            75      75  fields and count OK
PASS     Locations        top_companies               50      50  fields and count OK
PASS     Salary           exp_vs_salary                6       6  fields and count OK
PASS     Salary           salary_by_exp_year          26      26  fields and count OK
PASS     Salary           salary_by_role             324     324  fields and count OK
PASS     Salary: Predict  model_metrics                3       3  fields and count OK
PASS     Salary: Predict  model_run                    1       1  fields and count OK
PASS     Salary: Predict  feature_importance         447     447  fields and count OK
PENDING  Salary: Predict  salary_predictions           0       -  collection is empty or missing
PASS     Skill graph      skill_nodes                137     137  fields and count OK
PASS     Skill graph      skill_edges              3,135   3,135  fields and count OK
PASS     Skill graph      skill_clusters               3       3  fields and count OK
PENDING  Filters          skill_city_exp_counts        0       -  collection is empty or missing
----------------------------------------------------------------------------------------------------
17 of 17 required collections pass, 7,008 documents checked.
Still to come: salary_predictions, skill_city_exp_counts
```

## One bug found and fixed: `reliable` was loaded as text

The first run failed on `location_salary`: `not true/false: reliable='True'`. Spark writes booleans to CSV as `True`/`False`, and `src/load_results.py` converted only numeric-looking columns. So `reliable` reached MongoDB as the strings `"True"` and `"False"`. Every city would then count as reliable, because in Python any non-empty string is true. That would have broken the Locations view, which greys out the 1,246 cities below Preethi's 200-posting floor and ranks only the 25 above it.

The fix is in `coerce()` in `src/load_results.py`: `True`/`true` and `False`/`false` now load as booleans. Nothing else in the loader changes. After the fix, all 25 reliable cities read as `true` and the check passes. Pragna's Spark loader was never affected, because the connector writes real booleans.

## Request for Pragna: `skill_city_exp_counts`

As D1 found, the D8 filters (role, city, experience) cannot slice the Skills chart. `top_skills` is one total per skill. This collection fixes that: every skill, split by city and experience band.

| Field | Type | Meaning |
|---|---|---|
| `skill` | string | canonical skill name, as in `top_skills` |
| `city` | string | as in `city_demand` |
| `exp_band` | string | as in `exp_vs_salary`, including `Unknown` |
| `posting_count` | int | postings in this city and band asking for this skill |
| `salary_sample_size` | int | of those, how many state pay |
| `avg_salary` | double or null | over those that state pay |

Indexes: `skill`, and `city` + `exp_band` together. Size: at most one document per exploded (posting, skill) pair, so at most about 182,000 (88,089 postings x 2.07 skills each). Fewer in practice, since many postings share a skill, city and band.

It is one query over the D5 Parquet she already has:

```sql
SELECT skill, city, exp_band,
       COUNT(*)                   AS posting_count,
       COUNT(salary_mid)          AS salary_sample_size,
       ROUND(AVG(salary_mid), 0)  AS avg_salary
FROM jobs_clean
LATERAL VIEW explode(skills) s AS skill
WHERE city IS NOT NULL
GROUP BY skill, city, exp_band
```

Check: summed over `city` and `exp_band`, `posting_count` per skill must equal `top_skills.posting_count`, for all 138 skills. Committing the result as `data/docs/results/skill_city_exp_counts.csv` lets `load_results.py` pick it up on my side with no code change. Needed by **D8**.

## Also for Pragna: a sample of `salary_predictions`

`salary_predictions` (88,089 documents) lives only in her MongoDB, and the repo has no file for it. A 2,000-row CSV export in `data/samples/salary_predictions_sample.csv` lets me build the actual-vs-predicted chart (D12) without the cluster. Columns: the fields in the Predictions table above. Needed by **D12**.

## Hand-off

- **Pragna:** the design above, plus two requests: `skill_city_exp_counts` by D8 and a `salary_predictions` sample by D12. Nothing in her existing collections changes.
- **Preethi:** no change for you. `load_results.py` now keeps `True`/`False` as booleans, so your results load the same way on any machine.
- **Next, D3:** the dashboard skeleton. A sidebar with the four views, placeholder sections, and the CSV fallback pointed at `data/docs/results/`, so it opens on any laptop.
