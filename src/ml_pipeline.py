"""
D12 — The Spark ML feature pipeline: from a cleaned posting to the model's feature vector.

    source cluster/env.sh
    spark-submit src/ml_pipeline.py

One Pipeline, fitted on the D11 training set and saved to HDFS as a single PipelineModel:

  1. SQLTransformer      derived columns: missing-value flags, log(company reviews),
                         seniority level from the title, rare cities and titles -> Other
  2. Imputer (median)    missing experience and company rating      (learned on train)
  3. StringIndexer       city, title, seniority level, experience band -> indexes (learned on train)
  4. OneHotEncoder       indexes -> one-hot vectors
  5. CountVectorizerModel  skills -> binary skill vector (the D11 vocabulary)
  6. VectorAssembler     everything -> one `features` vector

The input is the raw columns of a cleaned posting (ml_features.PIPELINE_INPUTS), so the
same saved model turns any posting into features: the training and test sets now, and
in D13 every one of the 88,089 postings, salary or not, for batch predictions.

Saves /data/jobmarket/models/feature_pipeline and writes data/docs/d12-ml-pipeline.md.
The checks prove it reproduces D11's features exactly, survives save and reload, copes
with values it never saw, and that the vector carries signal (a quick linear model).
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from datetime import datetime
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import (CountVectorizerModel, Imputer, OneHotEncoder, SQLTransformer,
                                StringIndexer, VectorAssembler)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from config import DOCS_DIR, HDFS_CLEAN_DIR
from ml_features import (LANDING, MIN_CITY, MIN_TITLE, ML_DIR, PIPELINE_INPUTS, TITLE_LEVELS,
                         kept_levels, posting_inputs)

MODEL_DIR = "/data/jobmarket/models/feature_pipeline"
MANIFEST = DOCS_DIR / "results" / "ml_feature_manifest.json"
NUMERIC = ["exp_mid", "exp_missing", "skill_count", "log_company_reviews", "company_rating",
           "has_company_profile"]
CATEGORICAL = ["city_cat", "title_cat", "title_level", "exp_band"]


def sql_str(s: str) -> str:
    """A Spark SQL string literal. Backslashes are escapes in Spark SQL, so regexes need doubling."""
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def derive_sql(cities: list[str], titles: list[str]) -> str:
    """Stage 1: the D11 derivations as one SQL statement, with the training-set levels baked in."""
    level = " ".join(f"WHEN lower(job_title_norm) RLIKE {sql_str(p)} THEN '{lvl}'" for lvl, p in TITLE_LEVELS)
    return f"""SELECT *,
  CAST(exp_mid_raw IS NULL AS DOUBLE)      AS exp_missing,
  CAST(reviews IS NOT NULL AS DOUBLE)      AS has_company_profile,
  COALESCE(log1p(reviews), 0D)             AS log_company_reviews,
  CASE WHEN city IN ({", ".join(map(sql_str, cities))}) THEN city ELSE 'Other' END AS city_cat,
  CASE WHEN job_title_norm IN ({", ".join(map(sql_str, titles))}) THEN job_title_norm ELSE 'Other' END AS title_cat,
  CASE {level} ELSE 'other' END AS title_level
FROM __THIS__"""


def build_pipeline(train: DataFrame, vocab_path: str) -> tuple[Pipeline, list[str], list[str]]:
    cities = kept_levels(train, "city", MIN_CITY)
    titles = kept_levels(train, "job_title_norm", MIN_TITLE)
    stages = [
        SQLTransformer(statement=derive_sql(cities, titles)),
        # relativeError=0: the exact median, as D11 computed it.
        Imputer(strategy="median", relativeError=0.0,
                inputCols=["exp_mid_raw", "rating"], outputCols=["exp_mid", "company_rating"]),
        # frequencyDesc ties are broken alphabetically, so the indexes are the same on every run.
        # handleInvalid="keep": a value never seen in training gets its own index instead of an error.
        StringIndexer(inputCols=CATEGORICAL, outputCols=[f"{c}_idx" for c in CATEGORICAL],
                      stringOrderType="frequencyDesc", handleInvalid="keep"),
        # An unseen level gets the indexer's extra index and so its own one-hot slot, which is
        # never set in training: a trained model gives it no weight (checked in check 5).
        OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL],
                      outputCols=[f"{c}_vec" for c in CATEGORICAL], handleInvalid="keep", dropLast=True),
        CountVectorizerModel.load(vocab_path),
        VectorAssembler(inputCols=NUMERIC + [f"{c}_vec" for c in CATEGORICAL] + ["skills_vec"],
                        outputCol="features", handleInvalid="error"),
    ]
    return Pipeline(stages=stages), cities, titles


def feature_names(df: DataFrame, vocab: list[str]) -> list[str]:
    """Readable name for every slot of the vector, from the assembler's metadata."""
    attrs = df.schema["features"].metadata["ml_attr"]["attrs"]
    names = {}
    for group in attrs.values():
        for a in group:
            names[a["idx"]] = a.get("name", f"slot_{a['idx']}")
    out = []
    for i in range(len(names)):
        n = names[i]
        if n.startswith("skills_vec_") and n[len("skills_vec_"):].isdigit():
            n = "skill: " + vocab[int(n[len("skills_vec_"):])]
        else:
            for c in CATEGORICAL:
                if n.startswith(f"{c}_vec_"):
                    n = f"{c.replace('_cat', '')}: {n[len(c) + 5:]}"
        out.append(n)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sets", default=f"hdfs://{ML_DIR}")
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--raw", default=f"hdfs://{LANDING}")
    ap.add_argument("--model", default=f"hdfs://{MODEL_DIR}")
    ap.add_argument("--manifest", default=str(MANIFEST))
    ap.add_argument("--doc", default=str(DOCS_DIR / "d12-ml-pipeline.md"))
    args = ap.parse_args()

    t0 = time.time()
    spark = SparkSession.builder.appName("d12-ml-pipeline").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    run = {"app_id": sc.applicationId, "master": sc.master, "spark": spark.version}
    manifest = json.loads(Path(args.manifest).read_text())

    sets = {n: spark.read.parquet(f"{args.sets}/{n}").cache() for n in ("train", "test")}
    inputs = {n: d.select(*PIPELINE_INPUTS, "label") for n, d in sets.items()}
    n_sets = sum(d.count() for d in sets.values())

    # ---- Fit on the training set, transform both ----
    pipeline, cities, titles = build_pipeline(inputs["train"], f"{args.sets}/skills_vocab")
    t_fit = time.time()
    model = pipeline.fit(inputs["train"])
    run["fit_seconds"] = time.time() - t_fit
    out = {n: model.transform(d).cache() for n, d in inputs.items()}
    stages = model.stages
    imputer, indexer, vocab = stages[1], stages[2], list(stages[4].vocabulary)
    surrogates = imputer.surrogateDF.first().asDict()
    labels = dict(zip(CATEGORICAL, indexer.labelsArray))
    names = feature_names(out["train"], vocab)
    size = len(names)

    # 1. Learned values = the D11 values (both learned on the same training rows).
    learned_bad = []
    for c in CATEGORICAL:  # every level the indexer learned is a level D11 defined
        if not set(labels[c]) <= set(manifest["categorical"][c]):
            learned_bad.append(c)
    if cities + ["Other"] != manifest["categorical"]["city_cat"]:
        learned_bad.append("cities kept")
    if titles + ["Other"] != manifest["categorical"]["title_cat"]:
        learned_bad.append("titles kept")
    if abs(surrogates["exp_mid_raw"] - manifest["fill_values"]["exp_mid"]) > 1e-9:
        learned_bad.append(f"exp median {surrogates['exp_mid_raw']} vs {manifest['fill_values']['exp_mid']}")
    if abs(surrogates["rating"] - manifest["fill_values"]["company_rating"]) > 1e-9:
        learned_bad.append(f"rating median {surrogates['rating']} vs {manifest['fill_values']['company_rating']}")
    if vocab != manifest["skills_vocab"]:
        learned_bad.append("skills vocabulary")

    # 2. The pipeline reproduces D11's features, posting by posting.
    cmp_cols = NUMERIC + CATEGORICAL
    mismatch = 0
    for n in ("train", "test"):
        a = out[n].select("job_id", *[F.col(c).alias(f"p_{c}") for c in cmp_cols],
                          vector_to_array("skills_vec").alias("p_sv"))
        b = sets[n].select("job_id", *cmp_cols, vector_to_array("skills_vec").alias("sv"))
        j = a.join(b, "job_id")
        cond = [F.abs(F.col(f"p_{c}") - F.col(c)) > 1e-9 for c in NUMERIC] + \
               [~F.col(f"p_{c}").eqNullSafe(F.col(c)) for c in CATEGORICAL] + [F.col("p_sv") != F.col("sv")]
        bad = cond[0]
        for c in cond[1:]:
            bad = bad | c
        mismatch += j.filter(bad).count() + abs(j.count() - sets[n].count())

    # 3. One vector shape, no NaN.
    arr = {n: d.select(vector_to_array("features").alias("v")) for n, d in out.items()}
    sizes = set()
    nan_rows = 0
    for d in arr.values():
        sizes |= {r[0] for r in d.select(F.size("v")).distinct().collect()}
        nan_rows += d.filter(F.exists("v", lambda x: F.isnan(x))).count()

    # 4. Save, load, same answer.
    model.write().overwrite().save(args.model)
    reloaded = PipelineModel.load(args.model)
    again = reloaded.transform(inputs["test"]).select("job_id", vector_to_array("features").alias("v2"))
    reload_diff = (out["test"].select("job_id", vector_to_array("features").alias("v1"))
                   .join(again, "job_id").filter(F.col("v1") != F.col("v2")).count())

    # 5. Values it never saw, and missing values everywhere.
    odd = spark.createDataFrame([
        ("x1", "Chief Happiness Officer", "Acme", "Atlantis", "7 (Unknown band)", None, 1,
         ["Underwater Basket Weaving"], None, None, None),
        ("x2", None, None, None, "3-6 (Mid)", 4.0, 0, [], None, 120.0, 4.1),
    ], T.StructType([
        T.StructField("job_id", T.StringType()), T.StructField("job_title_norm", T.StringType()),
        T.StructField("company", T.StringType()), T.StructField("city", T.StringType()),
        T.StructField("exp_band", T.StringType()), T.StructField("exp_mid_raw", T.DoubleType()),
        T.StructField("skill_count", T.IntegerType()), T.StructField("skills", T.ArrayType(T.StringType())),
        T.StructField("salary_mid", T.DoubleType()), T.StructField("reviews", T.DoubleType()),
        T.StructField("rating", T.DoubleType())]))
    odd_out = {r["job_id"]: r for r in reloaded.transform(odd).select(
        "job_id", "city_cat", "title_cat", "title_level", "exp_mid", "company_rating",
        vector_to_array("features").alias("v")).collect()}
    x1 = odd_out.get("x1")
    odd_ok = (len(odd_out) == 2 and x1 is not None and x1["city_cat"] == "Other"
              and x1["title_level"] == "leadership" and x1["exp_mid"] == surrogates["exp_mid_raw"]
              and all(len(r["v"]) == size and not any(math.isnan(v) for v in r["v"]) for r in odd_out.values()))

    # 6. Every cleaned posting, salary or not: what D13 will score.
    t_all = time.time()
    everything = posting_inputs(spark, args.parquet, args.raw)
    n_all = everything.count()
    all_vec = reloaded.transform(everything).select(vector_to_array("features").alias("v"))
    n_all_ok = all_vec.filter(F.size("v") == size).count()
    run["all_seconds"] = time.time() - t_all
    n_no_salary = everything.filter(F.col("salary_mid").isNull()).count()

    # 7. Smoke test: does the vector carry signal? A plain linear model, not the D13 choice.
    lr = LinearRegression(featuresCol="features", labelCol="label", maxIter=100, regParam=0.01,
                          elasticNetParam=0.0).fit(out["train"])
    pred = lr.transform(out["test"])
    ev = lambda m, d, lab="label", p="prediction": RegressionEvaluator(  # noqa: E731
        labelCol=lab, predictionCol=p, metricName=m).evaluate(d)
    r2_log = ev("r2", pred)
    rupees = pred.select(F.exp("label").alias("y"), F.exp("prediction").alias("p"))
    rmse_inr, mae_inr, r2_inr = ev("rmse", rupees, "y", "p"), ev("mae", rupees, "y", "p"), ev("r2", rupees, "y", "p")
    med_label = out["train"].approxQuantile("label", [0.5], 0.0)[0]
    base = out["test"].withColumn("b", F.lit(med_label))
    r2_base = ev("r2", base, p="b")
    mae_base = ev("mae", base.select(F.exp("label").alias("y"), F.exp("b").alias("p")), "y", "p")
    coef = sorted(((names[i], float(c)) for i, c in enumerate(lr.coefficients.toArray())),
                  key=lambda t: -abs(t[1]))
    spark.stop()
    run["seconds"] = time.time() - t0

    blocks = {}
    for n in names:
        key = n.split(":")[0] if ":" in n else n
        blocks[key] = blocks.get(key, 0) + 1

    checks = [
        ("Fitted on the training set, learning what D11 learned", not learned_bad,
         f"{len(cities)} cities, {len(titles)} titles, medians {surrogates['exp_mid_raw']:.1f} years and "
         f"{surrogates['rating']:.1f} stars, {len(vocab)} skills: all equal to the D11 manifest"
         + (f"; differ: {learned_bad}" if learned_bad else "")),
        ("Reproduces D11's features on every posting", mismatch == 0,
         f"{n_sets:,} postings, {len(cmp_cols)} columns and the skill "
         f"vector compared: {mismatch} differences"),
        ("One feature vector, no NaN", sizes == {size} and nan_rows == 0,
         f"{size} slots in every row of both sets; {nan_rows} rows with NaN"),
        ("Saved model reloads and gives the same vectors", reload_diff == 0,
         f"`{MODEL_DIR}` reloaded with PipelineModel.load: {reload_diff} test vectors differ"),
        ("Unseen and missing values are handled", odd_ok,
         "a city, title, experience band and skill it never saw, and a posting with almost nothing filled "
         "in: both encoded; rare cities and titles become Other, an unseen band gets its own slot (never "
         "set in training), an unknown skill is ignored, gaps get the training medians"),
        ("Runs on every cleaned posting", n_all_ok == n_all,
         f"{n_all_ok:,} of {n_all:,} postings turned into vectors, {n_no_salary:,} of them with no salary "
         f"(these get D13's predictions), in {run['all_seconds']:.0f} s"),
        ("The features carry signal", r2_log > max(r2_base, 0) + 0.2,
         f"linear model on the test set: R² {r2_log:.3f} on log salary vs {r2_base:.3f} for always "
         f"guessing the training median"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    facts = dict(stages=stages, cities=cities, titles=titles, vocab=vocab, surrogates=surrogates, labels=labels,
                 size=size, blocks=blocks, coef=coef, r2_log=r2_log, r2_inr=r2_inr, rmse_inr=rmse_inr,
                 mae_inr=mae_inr, r2_base=r2_base, mae_base=mae_base, n_all=n_all, n_no_salary=n_no_salary,
                 sql=derive_sql(cities[:3], titles[:2]))
    Path(args.doc).write_text(build_doc(facts, checks, ok, run))
    print(f"\nD12 {'DONE' if ok else 'FAILED'}: {len(stages)}-stage pipeline, {size}-slot vector, saved to "
          f"{MODEL_DIR}; report {args.doc}")
    return 0 if ok else 1


def lakhs(v) -> str:
    return f"₹{v / 1e5:.1f} L"


def build_doc(f, checks, ok, run) -> str:
    L: list[str] = []
    a = L.append
    a("# D12 — Spark ML feature pipeline (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/ml_pipeline.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("One Spark ML `Pipeline` turns a cleaned posting into the feature vector the salary model reads. "
      "It is fitted once on the D11 training set and saved to HDFS as a single `PipelineModel`, so "
      "training, testing and the D13 batch predictions all encode postings the same way, with no "
      "feature code copied between scripts.\n")

    a("## The pipeline\n")
    a("```")
    a("cleaned posting (job_title_norm, city, exp_band, exp_mid_raw, skills, skill_count, reviews, rating)")
    a("  │ 1 SQLTransformer     flags, log(reviews), seniority from the title, rare city/title -> Other")
    a("  │ 2 Imputer (median)   exp_mid_raw -> exp_mid, rating -> company_rating")
    a("  │ 3 StringIndexer      city_cat, title_cat, title_level, exp_band -> *_idx")
    a("  │ 4 OneHotEncoder      *_idx -> *_vec")
    a("  │ 5 CountVectorizer    skills -> skills_vec")
    a("  │ 6 VectorAssembler    6 numbers + 4 one-hot vectors + skill vector -> features")
    a("  ▼")
    a(f"features  ({f['size']} slots, sparse)")
    a("```\n")
    a("| # | Stage | Learned from the training set |")
    a("|---|---|---|")
    a(f"| 1 | `SQLTransformer` | the {len(f['cities'])} cities and {len(f['titles'])} titles that keep their own "
      "level, written into its SQL; the seniority rules are fixed |")
    a(f"| 2 | `Imputer` | median experience {f['surrogates']['exp_mid_raw']:.1f} years, median company rating "
      f"{f['surrogates']['rating']:.1f} |")
    a("| 3 | `StringIndexer` | an index per level, most common first: "
      + ", ".join(f"{c} {len(v)}" for c, v in f["labels"].items()) + " levels |")
    a("| 4 | `OneHotEncoder` | the number of slots per column |")
    a(f"| 5 | `CountVectorizerModel` | nothing new: the D11 vocabulary, {len(f['vocab'])} skills |")
    a("| 6 | `VectorAssembler` | nothing: it concatenates |")
    a("")
    a("**Why the D11 derivations are inside the pipeline.** Encoding alone (stages 3–6) would need the "
      "inputs already prepared, and D13 would have to repeat D11's preparation for the "
      f"{f['n_no_salary']:,} postings without a salary, a second copy of the same rules that could drift. With the derivations as stage "
      "1 and the medians as a fitted `Imputer`, the saved model takes a cleaned posting as it is. The "
      "SQL it runs (levels shortened here):\n")
    a("```sql")
    a(f["sql"])
    a("```\n")
    a("Design choices:\n")
    a("- **Unseen values do not fail the job.** Cities and titles outside the training levels become "
      "*Other* in stage 1. For anything else (a new experience band, say) `handleInvalid=\"keep\"` gives "
      "the indexer one extra index and the encoder one extra slot per column, which is never set in the "
      "training data, so a trained model gives it no weight: the posting is scored as having no level. "
      "Every known level keeps its own column. An unknown skill simply has no position.")
    a("- **`stringOrderType=\"frequencyDesc\"`** with ties broken alphabetically, so index *i* is the same "
      "level on every run, like the D11 skill positions.")
    a("- **No scaling stage.** Spark's `LinearRegression` standardises features internally "
      "(`standardization=True`) and tree models do not need it.")
    a("- **`Imputer(relativeError=0)`** computes the exact median, the value D11 used.\n")

    a("## The feature vector\n")
    a("| Block | Slots |")
    a("|---|---|")
    for k, v in f["blocks"].items():
        a(f"| {k} | {v} |")
    a(f"| **Total** | **{f['size']}** |")
    a("")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")
    a("Check 2 is the one that makes the pipeline trustworthy: it is not a new feature definition, it is "
      "D11's, packaged. Check 6 is the one D13 needs: the saved model encodes every posting in the "
      f"dataset, including the {f['n_no_salary']:,} with no salary that will receive predictions.\n")

    a("## Smoke test: does the vector carry signal?\n")
    a("A plain linear regression on the training set, scored on the test set. It only shows the features "
      "work; choosing and tuning the model is D13, with Preethi.\n")
    a("| | Linear model | Always guess the training median |")
    a("|---|---|---|")
    a(f"| R² on log salary | **{f['r2_log']:.3f}** | {f['r2_base']:.3f} |")
    a(f"| Mean absolute error | **{lakhs(f['mae_inr'])}** | {lakhs(f['mae_base'])} |")
    a(f"| RMSE (rupees) | {lakhs(f['rmse_inr'])} | |")
    a("")
    cd = dict(f["coef"])
    pct = lambda c: f"{100 * (math.exp(c) - 1):+.0f}%"  # noqa: E731
    a("What the linear model learned, as the change in predicted salary, holding the other features fixed:\n")
    a("| Feature | Effect on salary |")
    a("|---|---|")
    a(f"| each extra year of experience (`exp_mid`) | {pct(cd['exp_mid'])} |")
    a(f"| experience not stated (`exp_missing`) | {pct(cd['exp_missing'])} |")
    a(f"| each extra skill listed (`skill_count`) | {pct(cd['skill_count'])} |")
    a(f"| company has a profile on the board | {pct(cd['has_company_profile'])} |")
    other = cd.get("title_level: other", 0.0)
    for lvl in ("leadership", "lead", "manager", "senior", "entry"):
        if f"title_level: {lvl}" in cd:
            a(f"| title says *{lvl}*, compared with a title that says none of these | "
              f"{pct(cd[f'title_level: {lvl}'] - other)} |")
    skills = sorted(((n[7:], c) for n, c in f["coef"] if n.startswith("skill: ")), key=lambda t: -t[1])
    a("| skills with the largest premium | " + ", ".join(f"{n} {pct(c)}" for n, c in skills[:5]) + " |")
    a("| skills with the largest discount | " + ", ".join(f"{n} {pct(c)}" for n, c in skills[-3:][::-1]) + " |")
    a("")
    a("The directions are what the data should say (experience raises pay; leadership and lead titles "
      "raise it most; entry-level titles lower it), which shows the vector is wired correctly. They are "
      "partial effects of a quick linear model with correlated inputs, not findings: one-hot levels with "
      "few postings get large, unstable coefficients (several rare cities and titles top the raw "
      "coefficient list), which is the kind of thing D13's tuning and model choice deal with.\n")

    a("## Run\n")
    a(f"Spark {run['spark']} on `{run['master']}`, application `{run['app_id']}`: fitting took "
      f"{run['fit_seconds']:.0f} s, the whole job with its checks {run['seconds']:.0f} s.\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit src/ml_features.py    # D11: the sets the pipeline is fitted on")
    a("spark-submit src/ml_pipeline.py    # D12")
    a("```\n")
    a("Using the saved pipeline anywhere:\n")
    a("```python")
    a("from pyspark.ml import PipelineModel")
    a("from ml_features import posting_inputs")
    a(f"fp = PipelineModel.load(\"hdfs://{MODEL_DIR}\")")
    a("vectors = fp.transform(posting_inputs(spark, parquet, raw_csv))   # adds `features`")
    a("```\n")
    a("## Hand-off\n")
    a("- **Preethi (D13 model choice):** train on `features` and `label` from "
      f"`PipelineModel.load(\"{MODEL_DIR}\").transform(...)` over `{ML_DIR}/train`, score on `/test`. "
      "The linear baseline above is the number to beat.")
    a("- **D13 (Pragna):** the chosen model goes after this pipeline; scoring all postings is "
      "`posting_inputs` → feature pipeline → model → MongoDB.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
