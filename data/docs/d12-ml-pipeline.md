# D12 — Spark ML feature pipeline (Pragna)

Generated 05 December 2026, 01:48 by `src/ml_pipeline.py`. Status: **done**, 7/7 checks passed.

One Spark ML `Pipeline` turns a cleaned posting into the feature vector the salary model reads. It is fitted once on the D11 training set and saved to HDFS as a single `PipelineModel`, so training, testing and the D13 batch predictions all encode postings the same way, with no feature code copied between scripts.

## The pipeline

```
cleaned posting (job_title_norm, city, exp_band, exp_mid_raw, skills, skill_count, reviews, rating)
  │ 1 SQLTransformer     flags, log(reviews), seniority from the title, rare city/title -> Other
  │ 2 Imputer (median)   exp_mid_raw -> exp_mid, rating -> company_rating
  │ 3 StringIndexer      city_cat, title_cat, title_level, exp_band -> *_idx
  │ 4 OneHotEncoder      *_idx -> *_vec
  │ 5 CountVectorizer    skills -> skills_vec
  │ 6 VectorAssembler    6 numbers + 4 one-hot vectors + skill vector -> features
  ▼
features  (469 slots, sparse)
```

| # | Stage | Learned from the training set |
|---|---|---|
| 1 | `SQLTransformer` | the 95 cities and 218 titles that keep their own level, written into its SQL; the seniority rules are fixed |
| 2 | `Imputer` | median experience 3.5 years, median company rating 3.7 |
| 3 | `StringIndexer` | an index per level, most common first: city_cat 96, title_cat 219, title_level 6, exp_band 6 levels |
| 4 | `OneHotEncoder` | the number of slots per column |
| 5 | `CountVectorizerModel` | nothing new: the D11 vocabulary, 132 skills |
| 6 | `VectorAssembler` | nothing: it concatenates |

**Why the D11 derivations are inside the pipeline.** Encoding alone (stages 3–6) would need the inputs already prepared, and D13 would have to repeat D11's preparation for the 55,121 postings without a salary, a second copy of the same rules that could drift. With the derivations as stage 1 and the medians as a fitted `Imputer`, the saved model takes a cleaned posting as it is. The SQL it runs (levels shortened here):

```sql
SELECT *,
  CAST(exp_mid_raw IS NULL AS DOUBLE)      AS exp_missing,
  CAST(reviews IS NOT NULL AS DOUBLE)      AS has_company_profile,
  COALESCE(log1p(reviews), 0D)             AS log_company_reviews,
  CASE WHEN city IN ('Bengaluru', 'Hyderabad', 'Pune') THEN city ELSE 'Other' END AS city_cat,
  CASE WHEN job_title_norm IN ('Sales Executive', 'Business Development Executive') THEN job_title_norm ELSE 'Other' END AS title_cat,
  CASE WHEN lower(job_title_norm) RLIKE '\\b(head|director|vp|vice president|chief|cxo|cto|cfo|ceo|coo|president|general manager)\\b' THEN 'leadership' WHEN lower(job_title_norm) RLIKE '\\b(manager|mgr)\\b' THEN 'manager' WHEN lower(job_title_norm) RLIKE '\\b(lead|principal|architect|staff)\\b' THEN 'lead' WHEN lower(job_title_norm) RLIKE '\\b(senior|sr)\\b' THEN 'senior' WHEN lower(job_title_norm) RLIKE '\\b(intern|internship|trainee|fresher|apprentice|junior|jr|graduate)\\b' THEN 'entry' ELSE 'other' END AS title_level
FROM __THIS__
```

Design choices:

- **Unseen values do not fail the job.** Cities and titles outside the training levels become *Other* in stage 1. For anything else (a new experience band, say) `handleInvalid="keep"` gives the indexer one extra index and the encoder one extra slot per column, which is never set in the training data, so a trained model gives it no weight: the posting is scored as having no level. Every known level keeps its own column. An unknown skill simply has no position.
- **`stringOrderType="frequencyDesc"`** with ties broken alphabetically, so index *i* is the same level on every run, like the D11 skill positions.
- **No scaling stage.** Spark's `LinearRegression` standardises features internally (`standardization=True`) and tree models do not need it.
- **`Imputer(relativeError=0)`** computes the exact median, the value D11 used.

## The feature vector

| Block | Slots |
|---|---|
| exp_mid | 1 |
| exp_missing | 1 |
| skill_count | 1 |
| log_company_reviews | 1 |
| company_rating | 1 |
| has_company_profile | 1 |
| city | 97 |
| title | 220 |
| title_level | 7 |
| exp_band | 7 |
| skill | 132 |
| **Total** | **469** |

## Checks

| Check | Result | Detail |
|---|---|---|
| Fitted on the training set, learning what D11 learned | PASS | 95 cities, 218 titles, medians 3.5 years and 3.7 stars, 132 skills: all equal to the D11 manifest |
| Reproduces D11's features on every posting | PASS | 32,968 postings, 10 columns and the skill vector compared: 0 differences |
| One feature vector, no NaN | PASS | 469 slots in every row of both sets; 0 rows with NaN |
| Saved model reloads and gives the same vectors | PASS | `/data/jobmarket/models/feature_pipeline` reloaded with PipelineModel.load: 0 test vectors differ |
| Unseen and missing values are handled | PASS | a city, title, experience band and skill it never saw, and a posting with almost nothing filled in: both encoded; rare cities and titles become Other, an unseen band gets its own slot (never set in training), an unknown skill is ignored, gaps get the training medians |
| Runs on every cleaned posting | PASS | 88,089 of 88,089 postings turned into vectors, 55,121 of them with no salary (these get D13's predictions), in 3 s |
| The features carry signal | PASS | linear model on the test set: R² 0.559 on log salary vs -0.042 for always guessing the training median |

Check 2 is the one that makes the pipeline trustworthy: it is not a new feature definition, it is D11's, packaged. Check 6 is the one D13 needs: the saved model encodes every posting in the dataset, including the 55,121 with no salary that will receive predictions.

## Smoke test: does the vector carry signal?

A plain linear regression on the training set, scored on the test set. It only shows the features work; choosing and tuning the model is D13, with Preethi.

| | Linear model | Always guess the training median |
|---|---|---|
| R² on log salary | **0.559** | -0.042 |
| Mean absolute error | **₹3.0 L** | ₹4.7 L |
| RMSE (rupees) | ₹6.9 L | |

What the linear model learned, as the change in predicted salary, holding the other features fixed:

| Feature | Effect on salary |
|---|---|
| each extra year of experience (`exp_mid`) | +9% |
| experience not stated (`exp_missing`) | -18% |
| each extra skill listed (`skill_count`) | -0% |
| company has a profile on the board | -15% |
| title says *leadership*, compared with a title that says none of these | +28% |
| title says *lead*, compared with a title that says none of these | +21% |
| title says *manager*, compared with a title that says none of these | +8% |
| title says *senior*, compared with a title that says none of these | +7% |
| title says *entry*, compared with a title that says none of these | -26% |
| skills with the largest premium | Mainframe +74%, Go +70%, Ruby +69%, NLP +60%, BigQuery +51% |
| skills with the largest discount | Vue.js -23%, scikit-learn -22%, Tally -20% |

The directions are what the data should say (experience raises pay; leadership and lead titles raise it most; entry-level titles lower it), which shows the vector is wired correctly. They are partial effects of a quick linear model with correlated inputs, not findings: one-hot levels with few postings get large, unstable coefficients (several rare cities and titles top the raw coefficient list), which is the kind of thing D13's tuning and model choice deal with.

## Run

Spark 3.5.10 on `yarn`, application `application_1796410176245_0042`: fitting took 3 s, the whole job with its checks 83 s.

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit src/ml_features.py    # D11: the sets the pipeline is fitted on
spark-submit src/ml_pipeline.py    # D12
```

Using the saved pipeline anywhere:

```python
from pyspark.ml import PipelineModel
from ml_features import posting_inputs
fp = PipelineModel.load("hdfs:///data/jobmarket/models/feature_pipeline")
vectors = fp.transform(posting_inputs(spark, parquet, raw_csv))   # adds `features`
```

## Hand-off

- **Preethi (D13 model choice):** train on `features` and `label` from `PipelineModel.load("/data/jobmarket/models/feature_pipeline").transform(...)` over `/data/jobmarket/ml/train`, score on `/test`. The linear baseline above is the number to beat.
- **D13 (Pragna):** the chosen model goes after this pipeline; scoring all postings is `posting_inputs` → feature pipeline → model → MongoDB.
