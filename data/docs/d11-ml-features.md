# D11 — ML features and train/test split (Pragna)

Generated 05 December 2026, 01:34 by `src/ml_features.py`. Status: **done**, 8/8 checks passed.

The salary model (D11–D13) needs one row per posting with numbers it can learn from. This job turns the cleaned postings into those rows (encoded categories, a vector of skills, filled gaps) and splits them once into a training and a test set, written to HDFS for every model to share.

## The sets

| | |
|---|---|
| Population | the 32,968 cleaned postings that state a salary (of 88,089); undisclosed pay is never imputed as a target |
| Training set | `/data/jobmarket/ml/train`, **26,480** postings |
| Test set | `/data/jobmarket/ml/test`, **6,488** postings |
| Skills vocabulary | `/data/jobmarket/ml/skills_vocab`, a saved `CountVectorizerModel`, 132 skills |
| Label | `label` = log(salary_mid); `salary_mid` (INR a year) is kept for reporting in rupees |
| Manifest | `data/docs/results/ml_feature_manifest.json`: every level, fill value and vocabulary entry |
| Run | Spark 3.5.10 on `yarn`, application `application_1796410176245_0036`, 52 s |

## Features

| Feature | Kind | From | Encoding and missing values |
|---|---|---|---|
| `exp_mid` | numeric | D4 experience parsing | years; missing -> training median |
| `exp_missing` | numeric | derived | 1 if the posting states no experience |
| `skill_count` | numeric | D5 skills | number of canonical skills |
| `log_company_reviews` | numeric | raw ReviewsCount | log(1 + reviews); 0 when missing |
| `company_rating` | numeric | raw AggregateRating | 0-5; missing -> training median |
| `has_company_profile` | numeric | derived | 1 if the company has reviews on the job board |
| `city_cat` | categorical | D4 city | city with >= 20 training postings, else Other |
| `title_cat` | categorical | D4 job_title_norm | title with >= 10 training postings, else Other |
| `title_level` | categorical | derived from job_title_norm | leadership / manager / lead / senior / entry / other |
| `exp_band` | categorical | D4 experience band | as parsed |
| `skills_vec` | vector | D5 skills | binary bag of skills; vocabulary from train, skills on ≥5 postings |

- **City** keeps 95 cities with at least 20 training postings; the rest become *Other*, so a town seen twice cannot get a level of its own that the model memorises.
- **Title** keeps 218 normalised titles with at least 10 training postings. That leaves 76% of training postings (and 77% of test postings) under *Other*: titles are a long tail (D7). **`title_level`** recovers what the title says about pay for every posting, rare titles included, by reading the seniority words:

  | Level | Training postings | Median salary |
  |---|---|---|
  | leadership | 725 | ₹15.0 L |
  | manager | 4,854 | ₹6.0 L |
  | lead | 1,027 | ₹11.0 L |
  | senior | 1,366 | ₹5.8 L |
  | entry | 987 | ₹2.4 L |
  | other | 17,521 | ₹3.8 L |

- **Experience** is missing for some postings. Filling it with 0 would make them look like fresher jobs, so it gets the training median (3.5 years) and `exp_missing` = 1 tells the model it was filled.
- **Company columns** come back from the raw file by job ID: the job board's review count (a company-size signal, log-scaled) and rating, missing for companies without a profile (rating filled with the training median, 3.7, plus `has_company_profile`).
- **Skills** become a binary vector: position *i* is 1 if the posting asks for skill *i*. The vocabulary is the skills on at least 5 training postings, most common first and ties in name order, saved as a `CountVectorizerModel`, so the test set and later batch predictions (D13) are encoded with the same 132 positions, and position *i* is the same skill on every run (`CountVectorizer.fit` breaks ties arbitrarily; the first D11 run found JIRA and Databricks swapping places between runs). A training posting asks for 1.7 skills on average; 4,116 ask for none and get an all-zero vector.
- **Categorical columns stay as text** in the sets. Turning them into indexes and one-hot vectors is the D12 pipeline (StringIndexer, OneHotEncoder, VectorAssembler), fitted on the training set and saved as one reusable model.

### Signal, on the training set

| Numeric feature | Correlation with log salary |
|---|---|
| `exp_mid` | +0.66 |
| `skill_count` | +0.15 |
| `exp_missing` | -0.14 |
| `has_company_profile` | -0.04 |
| `company_rating` | -0.02 |
| `log_company_reviews` | -0.01 |

Experience dominates, as D8 found. The company columns are weak on their own, but they are cheap and the tree models in D12 can use them in combination.

## The split

A posting goes to the test set when `pmod(xxhash64(job_id, 11), 100) >= 80`. The hash depends only on the job ID, so a posting is in the same set on every run, on any cluster, however Spark partitions the data. `randomSplit([0.8, 0.2], seed=42)` does not guarantee that: it draws a random number per row within each partition, so the same seed gives a different split when the partitioning changes. Measured on these postings:

| Split method | Postings that change sets between 3 and 11 partitions |
|---|---|
| `randomSplit(seed=42)` | 10,340 |
| hash of `job_id` | 0 |

A stable split matters because D12 tunes models and D13 compares them: if the test set moved between runs, a better score could just be an easier test set.

| | Training set | Test set |
|---|---|---|
| Postings | 26,480 | 6,488 |
| Median salary | ₹4.2 L | ₹4.2 L |
| Mean experience (years) | 4.83 | 4.79 |
| Mean skills per posting | 1.72 | 1.73 |
| With a company profile | 41.0% | 40.7% |

### Near-twins across the split

683 test postings (10.5%) have a twin in the training set: the same company, the same title, the same pay, usually one vacancy advertised in several cities (D4 keeps those, since the city differs). The model sees the answer for these in training, which flatters the test score a little. Splitting by company instead removes them by construction (0.0% left: no company is on both sides), but then the test set measures something else, pay at employers the model has never seen. The job-ID split answers the question the dashboard asks (what does a posting like this pay?); D13 can report the score both ways to show how much the twins matter.

## Checks

| Check | Result | Detail |
|---|---|---|
| Every posting with a salary is in exactly one set | PASS | 32,968 postings with a salary (of 88,089): 26,480 train + 6,488 test, 0 in both |
| Split is 80/20 | PASS | test share 19.7% |
| Split is stable however the data is partitioned | PASS | hash of job_id: 0 postings change sets between 3 and 11 partitions; randomSplit(seed=42) on the same data: 10,340 change sets |
| Train and test look alike | PASS | median salary ₹420,000 vs ₹425,000 (1.2% apart); largest gap in a city's share 0.99 points |
| Everything learned comes from the training set | PASS | 132 skills in the vocabulary = the skills on ≥5 training postings, most common first, ties by name; 95 cities and 218 titles kept by training counts; fill values are training medians |
| No missing feature values | PASS | 0 rows with a null feature across both sets |
| Company columns joined from the raw file | PASS | 32,968 of 32,968 postings matched by job ID; 13,488 (41%) have a company profile |
| Sample rows are rows of the sets | PASS | 300 rows in data/samples/ml_features_sample.csv, all found with the same split and label |

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit src/ml_features.py
hdfs dfs -du -s -h /data/jobmarket/ml/*
```

## Hand-off

- **Preethi (model):** `data/samples/ml_features_sample.csv` is a 300-row sample (240 train, 60 test, skills joined with `|`) to build against before the full sets. The full sets are `/data/jobmarket/ml/train` and `/test`; reading them instead of calling `randomSplit` in `train_salary.py` gives every model the same, stable test set. Her script fills missing experience with 0; the sets fill it with the training median and flag it.
- **D12 (Pragna):** the Spark ML pipeline (StringIndexer, OneHotEncoder, VectorAssembler) over these columns, fitted on the training set and saved.
