# D3 — Dashboard skeleton: sidebar, four views, a data fallback that always works (Nishanth)

Date: 5 December 2026 · Status: **done**. The app runs with sidebar navigation across the four D1 views, and 4 of 4 views pass the smoke test on the committed data, with no MongoDB running.

## What changed

The old `src/dashboard/app.py` was one 376-line script with five tabs. It is now split so each D4-D15 task touches one file:

| File | What it does |
|---|---|
| `src/dashboard/app.py` | Page setup, sidebar (view picker, filters, data source), the header every view shares, then the chosen view |
| `src/dashboard/store.py` | `load("<collection>")`: MongoDB first, then result files. Also the `₹X.XL` formatter |
| `src/dashboard/views/skills.py` | View 1: Skills |
| `src/dashboard/views/locations.py` | View 2: Locations |
| `src/dashboard/views/salary.py` | View 3: Salary, with tabs *Salary by experience* and *Predict salary* |
| `src/dashboard/views/graph.py` | View 4: Skill graph |
| `src/dashboard/views/common.py` | The "coming on Dn" placeholder and the "no data yet" warning |
| `src/dashboard/test_dashboard.py` | Smoke test: opens every view headless and checks it |

The folder is `views/`, not `pages/`. Streamlit treats a `pages/` folder next to `app.py` as a multipage app and adds its own second menu.

## Layout

```
+--------------------+---------------------------------------------------+
| Job Market         |  Skills                                           |
| Analytics          |  Which skills do employers ask for, and which...  |
|                    |                                                   |
| View               |  Postings   Companies   Cities   Median salary    |
| (o) Skills         |   88,089     18,559     1,271       ₹4.2L         |
| ( ) Locations      |                                                   |
| ( ) Salary         |  i  Salary figures describe the 37% of postings  |
| ( ) Skill graph    |     that state pay (32,968 of 88,089) ...         |
|                    |  -----------------------------------------------  |
| Filters            |  <the view>                                       |
|  Role       (off)  |                                                   |
|  City       (off)  |  [🛠️ D6: this becomes a sorted Plotly bar ...]    |
|  Experience (off)  |                                                   |
| Data: MongoDB ·    |                                                   |
|   jobmarket        |                                                   |
| Loaded: 05 Dec ... |                                                   |
+--------------------+---------------------------------------------------+
```

Everything the old app showed is still there, moved into its view, so the dashboard never got worse on the way. The parts later days build are marked in place with a 🛠️ box naming the day:

| View | Placeholders |
|---|---|
| Skills | D6 Plotly bar; D6 demand-against-pay scatter |
| Locations | D7 Plotly city bar with median pay and small-sample cities greyed out |
| Salary | D9 band chart with P25-P75 whiskers; D11 form; D12 actual vs predicted; D13 estimate |
| Skill graph | D14 interactive PyVis network |

The filters are in the sidebar but switched off, with a note that they arrive on D8 and need `skill_city_exp_counts` from Pragna (D2 request).

The *Salary model* tab from the old app moved under Salary → *Predict salary*, next to the prediction it explains (D1 decision). The industry section is gone: `industry_demand` is always empty, because the dataset has no industry column (Pragna's D9).

## The data fallback

`store.load()` tries, in order:

1. **MongoDB** `jobmarket`, if it answers within 1.5 s and has a `headline` collection. An empty database counts as no database.
2. **`out/results/`**, written by a fresh pipeline run on that machine.
3. **`data/docs/results/`**, committed to the repo.

The old app stopped at step 2. That folder is in `.gitignore`, so a fresh clone showed "No results found" (D1, gap 2). Step 3 fixes that: anyone who clones the repo sees real numbers at once, and the demo survives MongoDB being down. `model_metrics` and `model_run` are read from `model_metrics.json` in the same shape `load_results.py` gives MongoDB, so both sources draw identical tables.

The sidebar always says which source answered, for example `Data: MongoDB · jobmarket` with the load time, or `Data: files · data/docs/results/`.

Two environment variables help with testing: `JOBS_NO_MONGO=1` skips MongoDB, and `JOBS_RESULTS=<folder>` puts another results folder first.

`use_container_width` is gone from every table. Streamlit 1.68 warns that it will be removed, and dropping it keeps the default width on both old and new versions.

## Checks

`python src/dashboard/test_dashboard.py` uses Streamlit's own test runner (`streamlit.testing`), so no browser is needed. For each view it switches the sidebar to that view and checks four things: no exception, the right title, the four headline cards, and every section from the D1 wireframe.

Result with MongoDB switched off, so it reads the committed files:

```
Dashboard smoke test (Data: files · data/docs/results/)

PASS  Skills       4 sections, postings 88,089, median ₹4.2L
PASS  Locations    4 sections, postings 88,089, median ₹4.2L
PASS  Salary       7 sections, postings 88,089, median ₹4.2L
PASS  Skill graph  5 sections, postings 88,089, median ₹4.2L

4 of 4 views pass.
```

Run it without `--no-mongo` on my laptop, with the D2 MongoDB loaded, and the same four views pass reading from MongoDB. The real server also starts cleanly: `streamlit run src/dashboard/app.py` answers `ok` on `/_stcore/health`.

## Run it

```powershell
streamlit run src/dashboard/app.py
python src/dashboard/test_dashboard.py              # MongoDB if running
python src/dashboard/test_dashboard.py --no-mongo   # committed files only
```

## Hand-off

- **Preethi, Pragna:** `streamlit run src/dashboard/app.py` works as before. On a fresh clone it now opens on the committed results instead of an error. Collection names are unchanged.
- **Next, D4:** Plotly versions of the bar, scatter and graph placeholders, drawn with dummy data first, so the chart code is ready before D6-D9 wire it to the real collections.
