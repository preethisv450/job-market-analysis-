# D13 — Best salary model, saved, and batch predictions in MongoDB (Pragna)

Generated 05 December 2026, 02:23 by `src/salary_model.py`. Status: **done**, 7/7 checks passed.

The chosen model is **Random Forest**. It is saved with the D12 feature pipeline as one Spark ML model, and its predictions for all 88,089 cleaned postings, including the ones that do not state a salary, are in MongoDB for the dashboard.

## Choosing the model

The three models and tuning grids of Preethi's `src/train_salary.py`, trained on the D12 feature vectors of the 26,480 training postings. Each grid is searched by 3-fold cross-validation **on the training set only**; the folds are a hash of the job ID, so they are the same on every run. The rule, decided before looking at any test score:

1. Every posting's prediction must stay inside the range of salaries the model was trained on (₹36,000 to ₹82,500,000 a year). This uses no test labels.
2. Among the models that pass, the lowest cross-validated error wins.

Only then is each model scored on the 6,488 test postings.

| Model | Best settings | CV RMSE (log salary) | Predictions outside training range | Test R² (log) | Test R² (₹) | MAE | Median error | MAPE | Time |
|---|---|---|---|---|---|---|---|---|---|
| Gradient Boosted Trees | maxDepth=6, maxIter=100 | 0.5439 | 3 | 0.578 | 0.443 | ₹2.96 L | ₹1.07 L | 47% | 206 s |
| Random Forest **← chosen** | numTrees=120, maxDepth=12 | 0.5462 | 0 | 0.582 | 0.445 | ₹2.96 L | ₹1.12 L | 46% | 151 s |
| Linear Regression | regParam=0.01, elasticNetParam=0.0 | 0.5556 | 0 | 0.559 | 0.410 | ₹3.0 L | ₹1.13 L | 48% | 28 s |

**Why not Gradient Boosted Trees?** It had the lowest cross-validated error (0.5439 against 0.5462, a 0.4% difference), but it predicts 3 postings below anything it was trained on: the lowest is *Senior Manager Infra Projects* in Mumbai, 10 years' experience, at ₹23,782 a year. Boosting adds up the corrections of many trees, so for a rare mix of features the sum can overshoot past every salary in the data. A random forest averages salaries it has seen, so it cannot; linear models can overshoot too. A dashboard showing a senior manager at that figure would lose the audience's trust in every other number, so the sanity rule comes first.

**Why choose on cross-validation, not on the test score.** `train_salary.py` picks the model with the lowest *test* RMSE. Then the test set has helped choose, and the winner's test score is no longer an unbiased estimate of how it does on new postings. Choosing on the training folds keeps the test score honest; here both rules agree on Random Forest.

**Reading the numbers.** R² on log salary is what the models optimise. The rupee-scale RMSE is dominated by a few very high salaries (pay is right-skewed, D8), so the median error is the fairer one-line summary: half the test predictions are within ₹1.1 L of the advertised pay.

**Run to run.** Linear Regression gives identical numbers on every run. The tree models can differ in the third decimal: Spark adds up the split statistics of each tree across tasks in whatever order the tasks finish, and floating-point addition is not exactly order-independent, so a near-tie between two splits (or two grid settings) can go either way. Across the D13 runs the choice and every score above held to about 0.002.

### A data-quality finding behind it

Where does a figure that low come from? 165 postings asking for 5 or more years of experience advertise under ₹1 lakh *per annum*. The commonest:

| Advertised | Postings |
|---|---|
| `50,000-60,000 PA` | 27 |
| `50,000-70,000 PA` | 22 |
| `50,000 PA` | 17 |
| `50,000-90,000 PA` | 16 |
| `50,000-1 Lacs PA` | 15 |

For senior roles these are almost certainly **monthly** pay labelled PA by the employer (₹50,000 a month is ₹6 lakh a year, in line with the rest of the data). The D4 rules take "PA" at its word. They are 0.5% of salaried postings, too few to move the averages much but enough to teach a model odd corners. Whether to re-read them as monthly is a parsing-rule decision for Preethi (D4); the model choice above is safe either way.

### The near-twins (from D11)

D11 found that 683 test postings have a near-twin in training (same company, title and pay, one vacancy advertised in several cities). The chosen model on each group:

| Test postings | Rows | R² (log) | Median error |
|---|---|---|---|
| with a near-twin in training | 683 | 0.766 | ₹0.66 L |
| without | 5,805 | 0.563 | ₹1.19 L |

The **without** row is the honest score for a genuinely new posting: R² 0.563. The twins make the overall score look a little better than that, which the report should say.

## What drives the prediction (Random Forest)

| Feature | Importance |
|---|---|
| exp_mid | 0.444 |
| exp_band: 10+ (Lead/Principal) | 0.124 |
| exp_band: 6-10 (Senior) | 0.077 |
| exp_band: 3-6 (Mid) | 0.033 |
| skill_count | 0.032 |
| exp_band: 1-3 (Junior) | 0.030 |
| exp_band: 0-1 (Fresher) | 0.016 |
| skill: Python | 0.013 |
| company_rating | 0.013 |
| log_company_reviews | 0.012 |
| title_level: entry | 0.011 |
| city: Other | 0.011 |
| skill: Customer Service | 0.009 |
| title_level: other | 0.008 |
| city: Hyderabad | 0.008 |

Tree importances: how much each slot reduced the error across all splits. They say what the model leans on, not the direction of the effect.

## The saved model

`/data/jobmarket/models/salary_model` is one `PipelineModel`: the six D12 feature stages followed by the chosen regressor. It takes a cleaned posting as it is and returns `prediction`, the log of the salary:

```python
model = PipelineModel.load("hdfs:///data/jobmarket/models/salary_model")
pred = model.transform(posting_inputs(spark, parquet, raw_csv))
salary = F.exp("prediction")
```

## Batch predictions in MongoDB

Every cleaned posting gets a predicted salary and an **80% range**: the prediction times 0.58 to 1.83. The range comes from the model's errors on one half of the test set and covers 80.3% of the other half, so it can be quoted as "8 in 10 postings like this pay within this range".

Collection `jobmarket.salary_predictions`, one document per posting, unique index on `job_id`, indexes on `predicted_salary` and `city`. A posting that does not state its pay:

```json
{"job_id": "010125001764", "job_title": "Sr. Estimation Engineer", "company": "Saheel Properties", "city": "Pune", "exp_band": "6-10 (Senior)", "exp_years": 6.5, "skills": ["AutoCAD", "Excel", "SAP"], "advertised_salary": null, "predicted_salary": 687000.0, "predicted_low": 399000.0, "predicted_high": 1258000.0, "used_in": "not used: no salary", "model": "Random Forest"}
```

`used_in` says whether the posting trained the model (`train`), scored it (`test`), or had no salary to learn from (`not used: no salary`). Alongside, the dashboard's model tab now reads `model_metrics` (the table above, one document per model, `chosen` marked), `model_run` and `feature_importance`, in the format of `src/train_salary.py`.

### What the silent postings would pay

62.6% of postings do not state pay. The model's median prediction for them is **₹6.9 L**, against ₹4.0 L for the postings that do (advertised median ₹4.2 L):

| City | Postings | Pay not stated | Advertised median | Predicted median, pay stated | Predicted median, pay not stated |
|---|---|---|---|---|---|
| Bengaluru | 15,648 | 76% | ₹4.6 L | ₹4.1 L | ₹8.8 L |
| Hyderabad | 11,074 | 71% | ₹5.5 L | ₹5.1 L | ₹11.3 L |
| Pune | 8,187 | 67% | ₹5.0 L | ₹5.1 L | ₹7.4 L |
| Mumbai | 6,671 | 73% | ₹4.0 L | ₹3.8 L | ₹5.6 L |
| Chennai | 5,985 | 62% | ₹4.0 L | ₹4.0 L | ₹6.9 L |
| Gurgaon | 4,904 | 60% | ₹4.5 L | ₹3.9 L | ₹6.4 L |
| Noida | 4,796 | 54% | ₹4.1 L | ₹3.8 L | ₹6.4 L |
| Ahmedabad | 2,382 | 54% | ₹3.6 L | ₹3.8 L | ₹4.8 L |

Read with care: the model learned only from postings that state pay, so for the silent ones it says what a posting *with these features* advertises, not what that employer pays. A gap between the two columns means the silent postings have different features (more experience asked, more senior titles, other skills), which is itself a finding about who hides pay.

## Checks

| Check | Result | Detail |
|---|---|---|
| The model is chosen without looking at the test set | PASS | Random Forest: lowest cross-validated RMSE on the training set (0.5462 on log salary, 3 fixed folds) among models whose predictions all stay in the training salary range; the test set only scores it |
| It predicts far better than a guess | PASS | test R² 0.582 on log salary, 0.445 in rupees; median error ₹1.12 L |
| Saved model reloads and predicts the same | PASS | `/data/jobmarket/models/salary_model` (D12 features + model) reloaded: 0 test predictions differ |
| Every cleaned posting gets a sane prediction | PASS | 88,089 of 88,089 postings, 0 outside ₹50,000–₹100,000,000 or missing, in 6 s |
| The 80% range holds on postings it was not calibrated on | PASS | calibrated on one half of the test set, covers 80.3% of the other half |
| Predictions are in MongoDB, exactly | PASS | `salary_predictions`: 88,089 documents, unique index on job_id, 0 differ from Spark's |
| The dashboard's model collections are filled | PASS | `model_metrics` 3 models (1 marked chosen), `model_run` 1, `feature_importance` 447 features |

## Run

Spark 3.5.10 on `yarn`, application `application_1796410176245_0046`, 7.6 min including the three grid searches.

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit --jars "$MONGO_SPARK_JARS" src/salary_model.py
spark-submit --jars "$MONGO_SPARK_JARS" src/salary_model.py --choose gbt   # force a model
```

## Hand-off

- **Preethi (model choice):** the comparison is in `data/docs/results/model_metrics.json`, in her format. If she prefers a different model, `--choose <lr|rf|gbt>` saves that one and re-writes the predictions; the doc then records that it was forced.
- **Nishanth (dashboard):** the model tab's three collections are filled; `salary_predictions` holds a prediction and range for every posting, ready for a "what does this job pay" view.
- **D14:** skill pairs for the co-occurrence graph.
