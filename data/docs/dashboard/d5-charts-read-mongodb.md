# D5 — Charts read from MongoDB, on sample documents (Nishanth)

Date: 5 December 2026 · Status: **done**. The six Plotly charts from D4 now draw from sample documents stored in MongoDB. All 6 sample collections round-trip exactly, and all four views pass the smoke test with both the real tables and the previews read from MongoDB.

D5 milestone (timeline): *data stored in HDFS and cleaned; Hive table ready; dashboard reads MongoDB.* Pragna and Preethi covered the first two. This day closes the third.

## What changed

| File | Change |
|---|---|
| `src/dashboard/load_samples.py` | **New.** Writes the D4 dummy frames into MongoDB as sample documents, then reads every collection back and compares it value by value |
| `src/dashboard/dummy.py` | `samples()`: every dummy frame under the name of the real collection it imitates |
| `src/dashboard/store.py` | One shared MongoDB connection; `sample(collection)` reads sample documents from MongoDB and says where they came from |
| `src/dashboard/views/*.py` | The six previews take their data from `sample(...)` instead of building it in place |
| `src/dashboard/views/common.py` | Every preview states its source under the chart |
| `src/dashboard/test_dashboard.py` | Also reports where the previews read from, and fails if one view mixes sources |

## Sample documents live in their own database

The samples go into **`jobmarket_sample`**, never into `jobmarket`. Mixing fake skills into the real collections would put *Skill A* into a chart someone screenshots for the report. A separate database keeps the real data clean and the sample data easy to drop (`jobmarket_sample` can be deleted at any time; the previews then build the same frames in memory).

Each sample collection has the name of the real collection it imitates, with the same fields:

| Collection in `jobmarket_sample` | Documents | Imitates | Feeds |
|---|---|---|---|
| `top_skills` | 25 | `jobmarket.top_skills` | Skills bar and scatter (D6) |
| `city_demand` | 12 | `city_demand` + `location_salary.reliable` | city bar (D7) |
| `exp_vs_salary` | 5 | `exp_vs_salary` | band chart (D9) |
| `salary_predictions` | 300 | `salary_predictions` | actual vs predicted (D12) |
| `skill_nodes` | 24 | `skill_nodes` | network (D14) |
| `skill_edges` | 51 | `skill_edges` | network (D14) |
| `meta` | 1 | `meta` | load time |

Every sample document also carries `_sample: true` and `_loaded_at`, so one found anywhere else can be recognised. Indexes match the real collections' sort fields: `posting_count`, `pagerank` and `lift`, descending.

## The path a chart now takes

```
load_samples.py --insert_many--> MongoDB jobmarket_sample.<collection>
                                         |
store.sample(<collection>)  <--find()----+     (one cached connection)
        |
        v
  DataFrame --> charts.hbar / band_bar / network ... --> st.plotly_chart
```

This is the same path the real charts take from D6, through `store.load(...)` on `jobmarket`. D5 tests it end to end with data whose every value is known in advance. When MongoDB is down or `jobmarket_sample` was never loaded, `sample()` falls back to building the same frames in memory. Each preview says which source it used, for example *Sample data: MongoDB · jobmarket_sample.top_skills*.

`store.py` now opens **one** MongoDB connection for the whole app (`_client()`, cached). Both databases come from it, so switching views never reconnects.

## Checks

### Round trip: `python src/dashboard/load_samples.py`

Writes each collection, reads it back from MongoDB, and compares the two DataFrames value by value:

```
MongoDB 8.0.38 at mongodb://localhost:27017, database 'jobmarket_sample'

Status  Collection            Written  Read back  Detail
------------------------------------------------------------------------------
PASS    top_skills                 25         25  every value identical
PASS    city_demand                12         12  every value identical
PASS    exp_vs_salary               5          5  every value identical
PASS    salary_predictions        300        300  every value identical
PASS    skill_nodes                24         24  every value identical
PASS    skill_edges                51         51  every value identical
------------------------------------------------------------------------------
6 of 6 sample collections round-trip exactly, 417 documents.
The real database 'jobmarket' was not touched.
```

Every value written is a plain Python `int`, `float`, `str` or `bool`, never a NumPy type, so the MongoDB driver encodes it without conversion. This was checked by BSON-encoding a document from each collection.

### Dashboard: `python src/dashboard/test_dashboard.py`

```
Dashboard smoke test (Data: MongoDB · jobmarket)
Chart previews read sample data from: MongoDB · jobmarket_sample

PASS  Skills       4 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Locations    4 sections, 1 Plotly, postings 88,089, median ₹4.2L
PASS  Salary       7 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Skill graph  5 sections, 1 Plotly, postings 88,089, median ₹4.2L

4 of 4 views pass.
```

Both lines at the top say MongoDB: the real tables come from `jobmarket`, and all six chart previews come from `jobmarket_sample`. With `--no-mongo`, the same four views pass, reading the committed files and the in-memory samples.

`python src/dashboard/check_mongo.py` still gives **17 of 17**, so the real collections are unchanged.

## Run it

```powershell
python src/dashboard/load_samples.py
python src/dashboard/test_dashboard.py
streamlit run src/dashboard/app.py
```

## Hand-off

- **Pragna:** nothing needed. `jobmarket_sample` lives only on my laptop's MongoDB; running `load_samples.py` against the cluster would create it there too, but it never touches `jobmarket`.
- **Next, D6:** the Skills view switches its bar and scatter from `sample("top_skills")` to `load("top_skills")`, the real 138 skills from MongoDB.
