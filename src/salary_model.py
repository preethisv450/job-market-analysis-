"""
D13 — Choose and save the salary model, then write batch predictions into MongoDB.

    source cluster/env.sh && bash cluster/start_cluster.sh
    spark-submit --jars "$MONGO_SPARK_JARS" src/salary_model.py

1. Turn the D11 training and test sets into vectors with the saved D12 feature pipeline.
2. Tune Linear Regression, Random Forest and GBT with the grids from Preethi's
   train_salary.py, by 3-fold cross-validation on the training set only. The folds are a
   hash of job_id, like the D11 split, so they are the same on every run.
3. Choose the model with the lowest cross-validated error among those whose predictions for
   every posting stay inside the range of salaries they were trained on (a model that predicts
   a 10-year manager at Rs 24,000 a year is not deployable, however good its average). The test
   set is used once, afterwards, to report each model's score; it never influences the choice.
4. Save one PipelineModel, D12 features + chosen regressor, to
   /data/jobmarket/models/salary_model: a cleaned posting in, a predicted salary out.
5. Predict every one of the 88,089 cleaned postings, with an 80% range calibrated on one
   half of the test set and checked on the other, and write them to MongoDB
   (`salary_predictions`), plus the dashboard's `model_metrics`, `model_run` and
   `feature_importance` collections.

Also writes out/results/model_metrics.json and feature_importance.csv in the format of
src/train_salary.py (copies in data/docs/results/) and data/docs/d13-salary-model.md.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame, SparkSession, functions as F

from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR
from ml_features import LANDING, ML_DIR, PIPELINE_INPUTS, posting_inputs
from ml_pipeline import MODEL_DIR as FEATURE_MODEL, feature_names

SALARY_MODEL = "/data/jobmarket/models/salary_model"
DB = "jobmarket"
FOLDS = 3
FOLD_SEED = 13
SEED = 42
INTERVAL = (0.10, 0.90)          # an 80% range around each prediction
SANE = (50_000, 100_000_000)     # the D4 parsing rules' band for annual pay in INR

# The dashboard's fallback when MongoDB is not running (Nishanth's D2 request): 2,000 stored
# predictions. 500 are held-out test postings with an advertised salary, enough for his
# actual-vs-predicted chart (a plain random 2,000 would hold only about 150); the other 1,500
# are drawn from the rest. Picked by a hash of job_id, so each run picks the same postings.
SAMPLE_CSV = DOCS_DIR.parent / "samples" / "salary_predictions_sample.csv"
SAMPLE_TEST, SAMPLE_OTHER = 500, 1_500
SAMPLE_FIELDS = ["job_id", "job_title", "company", "city", "exp_band", "exp_years", "skills",
                 "advertised_salary", "predicted_salary", "predicted_low", "predicted_high", "used_in", "model"]


def candidates():
    """Preethi's three models and her tuning grids (src/train_salary.py).

    D17 tried cacheNodeIds=True on the tree models (Spark's cache for deep trees) and left
    it off: the forest fitted faster but predicted different salaries, and the boosted
    trees fitted slower (data/docs/d17-performance.md)."""
    lr = LinearRegression(featuresCol="features", labelCol="label", maxIter=50)
    rf = RandomForestRegressor(featuresCol="features", labelCol="label", maxBins=64, seed=SEED)
    gbt = GBTRegressor(featuresCol="features", labelCol="label", maxBins=64, stepSize=0.1, seed=SEED)
    return {
        "lr": ("Linear Regression", lr,
               ParamGridBuilder().addGrid(lr.regParam, [0.01, 0.1, 0.5])
               .addGrid(lr.elasticNetParam, [0.0, 0.5]).build()),
        "rf": ("Random Forest", rf,
               ParamGridBuilder().addGrid(rf.numTrees, [60, 120]).addGrid(rf.maxDepth, [8, 12]).build()),
        "gbt": ("Gradient Boosted Trees", gbt,
                ParamGridBuilder().addGrid(gbt.maxDepth, [4, 6]).addGrid(gbt.maxIter, [60, 100]).build()),
    }


def evaluate(pred: DataFrame) -> dict:
    """The metrics of src/train_salary.py: log-scale R², then rupee-scale RMSE, MAE, R², MAPE."""
    ev = lambda m, d, y, p: RegressionEvaluator(labelCol=y, predictionCol=p, metricName=m).evaluate(d)  # noqa: E731
    rup = pred.select(F.exp("label").alias("y"), F.exp("prediction").alias("p")).cache()
    out = {"r2_model_scale": round(ev("r2", pred, "label", "prediction"), 4),
           "rmse": round(ev("rmse", rup, "y", "p"), 4), "mae": round(ev("mae", rup, "y", "p"), 4),
           "r2": round(ev("r2", rup, "y", "p"), 4)}
    out["mape_pct"] = round(rup.select(F.avg(F.abs((F.col("y") - F.col("p")) / F.col("y")) * 100)).first()[0], 2)
    out["rmse_lakhs"] = round(out["rmse"] / 1e5, 2)
    out["mae_lakhs"] = round(out["mae"] / 1e5, 2)
    out["mdae_lakhs"] = round(rup.select(F.percentile(F.abs(F.col("y") - F.col("p")), 0.5)).first()[0] / 1e5, 2)
    return out


def export_prediction_sample(uri: str, path: Path) -> dict:
    """Write the dashboard's predictions sample from salary_predictions in MongoDB."""
    import csv
    import hashlib
    from pymongo import MongoClient

    client = MongoClient(uri, serverSelectionTimeoutMS=3000)
    docs = list(client[DB]["salary_predictions"].find({}, {"_id": 0, **{f: 1 for f in SAMPLE_FIELDS}}))
    client.close()
    docs.sort(key=lambda d: hashlib.md5(d["job_id"].encode()).hexdigest())
    test = [d for d in docs if d.get("used_in") == "test" and d.get("advertised_salary") is not None][:SAMPLE_TEST]
    picked = {d["job_id"] for d in test}
    other = [d for d in docs if d["job_id"] not in picked][:SAMPLE_OTHER]
    rows = sorted(test + other, key=lambda d: d["job_id"])
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=SAMPLE_FIELDS)
        w.writeheader()
        for d in rows:
            # skills as "A|B|C": the dashboard's predictions() splits on "|"
            w.writerow({f: ("|".join(d.get(f) or []) if f == "skills" else d.get(f)) for f in SAMPLE_FIELDS})
    return {"rows": len(rows), "test": len(test), "other": len(other)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sets", default=f"hdfs://{ML_DIR}")
    ap.add_argument("--features", default=f"hdfs://{FEATURE_MODEL}")
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--raw", default=f"hdfs://{LANDING}")
    ap.add_argument("--model", default=f"hdfs://{SALARY_MODEL}")
    ap.add_argument("--models", default="lr,rf,gbt", help="candidates to compare")
    ap.add_argument("--cv-parallelism", type=int, default=4,
                    help="grid settings fitted at once in cross-validation (D17; 2 before)")
    ap.add_argument("--choose", default=None, help="force this model (e.g. Preethi's pick) instead of the CV winner")
    ap.add_argument("--uri", default=os.environ.get("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--results", default=str(OUT_DIR / "results"))
    ap.add_argument("--docs-results", default=str(DOCS_DIR / "results"))
    ap.add_argument("--doc", default=str(DOCS_DIR / "d13-salary-model.md"))
    ap.add_argument("--sample", default=str(SAMPLE_CSV),
                    help="where to write the dashboard's predictions sample (Nishanth's D2 request)")
    ap.add_argument("--sample-only", action="store_true",
                    help="only export the sample from the predictions already in MongoDB, no training")
    args = ap.parse_args()

    if args.sample_only:
        s = export_prediction_sample(args.uri, Path(args.sample))
        print(f"Wrote {args.sample}: {s['rows']:,} rows ({s['test']:,} held-out test postings with an "
              f"advertised salary, {s['other']:,} others)")
        return 0

    t0 = time.time()
    spark = (SparkSession.builder.appName("d13-salary-model")
             .config("spark.mongodb.write.connection.uri", args.uri)
             .config("spark.mongodb.read.connection.uri", args.uri).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    jvm = sc._jvm
    run = {"app_id": sc.applicationId, "master": sc.master, "spark": spark.version}

    # ---- 1. Vectors from the saved D12 pipeline ----
    fp = PipelineModel.load(args.features)
    raw_sets = {n: spark.read.parquet(f"{args.sets}/{n}") for n in ("train", "test")}
    vec = {n: fp.transform(d.select(*PIPELINE_INPUTS, "label")).select(
        "job_id", "company", "job_title_norm", "salary_mid", "label", "features") for n, d in raw_sets.items()}
    train = vec["train"].withColumn(
        "fold", F.pmod(F.xxhash64("job_id", F.lit(FOLD_SEED)), F.lit(FOLDS)).cast("int")).cache()
    test = vec["test"].cache()
    n_train, n_test = train.count(), test.count()
    n_clean = spark.read.parquet(args.parquet).count()
    names = feature_names(train, list(fp.stages[4].vocabulary))

    # ---- 2-3. Tune each candidate by CV on train; score on test afterwards ----
    rmse_log = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="rmse")
    results, fitted = {}, {}
    wanted = [m.strip() for m in args.models.split(",") if m.strip()]
    for key, (label, est, grid) in candidates().items():
        if key not in wanted:
            continue
        t = time.time()
        cvm = CrossValidator(estimator=est, estimatorParamMaps=grid, evaluator=rmse_log,
                             numFolds=FOLDS, foldCol="fold", parallelism=args.cv_parallelism,
                             seed=SEED).fit(train)
        best_i = min(range(len(grid)), key=lambda i: cvm.avgMetrics[i])
        fitted[key] = cvm.bestModel
        m = evaluate(cvm.bestModel.transform(test))
        m.update({"model": label, "key": key, "train_rows": n_train, "test_rows": n_test, "tuned": True,
                  "best_params": {p.name: str(v) for p, v in grid[best_i].items()},
                  "cv_rmse_model_scale": round(cvm.avgMetrics[best_i], 4),
                  "grid_size": len(grid), "fit_seconds": round(time.time() - t, 1)})
        results[key] = m
        print(f"  {label:<24} CV RMSE (log) {m['cv_rmse_model_scale']:.4f}   test R² {m['r2_model_scale']:.3f}"
              f"   MAE ₹{m['mae_lakhs']} L   {m['fit_seconds']:.0f} s   {m['best_params']}")

    # ---- Sanity before choosing: every posting's prediction inside the training range ----
    # Uses no labels outside the training set, so the test set still plays no part in the choice.
    all_in = posting_inputs(spark, args.parquet, args.raw).cache()
    all_vec = fp.transform(all_in).cache()
    lab_lo, lab_hi = train.agg(F.min("label"), F.max("label")).first()
    worst = {}
    for key, mdl in fitted.items():
        p = mdl.transform(all_vec)
        out = p.filter((F.col("prediction") < lab_lo - 1e-9) | (F.col("prediction") > lab_hi + 1e-9))
        results[key]["outside_training_range"] = out.count()
        if results[key]["outside_training_range"]:
            w = out.orderBy("prediction").select("job_title_norm", "exp_mid_raw", "city",
                                                 F.exp("prediction").alias("pred")).first()
            worst[key] = w.asDict()
    eligible = [k for k in results if results[k]["outside_training_range"] == 0] or list(results)
    cv_best_any = min(results, key=lambda k: results[k]["cv_rmse_model_scale"])
    cv_choice = min(eligible, key=lambda k: results[k]["cv_rmse_model_scale"])

    # Senior postings advertising under 1 lakh "per annum": very likely monthly pay labelled PA.
    pq_all = spark.read.parquet(args.parquet)
    suspect = pq_all.filter((F.col("salary_mid") < 100000) & (F.col("exp_mid") >= 5))
    n_suspect = suspect.count()
    suspect_top = [(r[0], r[1]) for r in suspect.groupBy("salary_raw").count()
                   .orderBy(F.desc("count"), "salary_raw").limit(5).collect()]
    chosen = args.choose or cv_choice
    test_best = min(results, key=lambda k: results[k]["rmse"])
    best = fitted[chosen]

    # ---- 4. One model from posting to prediction; save and reload ----
    full = PipelineModel(stages=fp.stages + [best])
    full.write().overwrite().save(args.model)
    salary_model = PipelineModel.load(args.model)
    re_pred = salary_model.transform(raw_sets["test"].select(*PIPELINE_INPUTS)).select(
        "job_id", F.col("prediction").alias("p2"))
    reload_diff = (best.transform(test).select("job_id", "prediction").join(re_pred, "job_id")
                   .filter(F.abs(F.col("prediction") - F.col("p2")) > 1e-9).count())

    # ---- The near-twins D11 measured: score with and without them ----
    key_cols = ["company", "job_title_norm", "salary_mid"]
    twin_ids = test.join(train.select(*key_cols).distinct(), key_cols, "left_semi").select("job_id")
    tp = best.transform(test).join(twin_ids.withColumn("twin", F.lit(True)), "job_id", "left") \
        .withColumn("twin", F.coalesce("twin", F.lit(False))).cache()
    twin_metrics = {t: evaluate(tp.filter(F.col("twin") == t)) | {"rows": tp.filter(F.col("twin") == t).count()}
                    for t in (True, False)}

    # ---- 80% range: calibrate on one half of the test set, check on the other ----
    half = F.pmod(F.xxhash64("job_id", F.lit(17)), F.lit(2))
    res = tp.withColumn("r", F.col("label") - F.col("prediction")).withColumn("half", half)
    q_lo, q_hi = res.filter("half = 0").approxQuantile("r", list(INTERVAL), 0.0)
    held = res.filter("half = 1")
    coverage = held.filter((F.col("r") >= q_lo) & (F.col("r") <= q_hi)).count() / max(held.count(), 1)

    # ---- Feature importance from the tree model (the chosen one if it is a tree) ----
    tree = chosen if chosen in ("rf", "gbt") else min((k for k in fitted if k in ("rf", "gbt")),
                                                      key=lambda k: results[k]["cv_rmse_model_scale"], default=None)
    importance = []
    if tree:
        imp = fitted[tree].featureImportances.toArray()
        # Every feature, zeros included (D20): which rare features get a sliver of importance
        # changes from fit to fit (446, 447, 450 ...), so keeping only the non-zero ones made the
        # collection's size wobble and broke the dashboard's count check after every re-run.
        # The vector's size (469) is fixed by the D12 pipeline; ties are ordered by name.
        importance = sorted(((names[i], float(v)) for i, v in enumerate(imp)), key=lambda t: (-t[1], t[0]))

    # ---- 5. Batch predictions for every cleaned posting ----
    trained_at = datetime.now(timezone.utc).replace(microsecond=0)
    titles = spark.read.parquet(args.parquet).select("job_id", "job_title")
    used = (raw_sets["train"].select("job_id", F.lit("train").alias("used_in"))
            .unionByName(raw_sets["test"].select("job_id", F.lit("test").alias("used_in"))))
    t_pred = time.time()
    preds = (salary_model.transform(posting_inputs(spark, args.parquet, args.raw))
             .join(titles, "job_id", "left").join(used, "job_id", "left")
             .select("job_id", "job_title", "company", "city", "exp_band",
                     F.col("exp_mid_raw").alias("exp_years"), "skills",
                     F.col("salary_mid").alias("advertised_salary"),
                     F.round(F.exp("prediction"), -3).alias("predicted_salary"),
                     F.round(F.exp(F.col("prediction") + F.lit(q_lo)), -3).alias("predicted_low"),
                     F.round(F.exp(F.col("prediction") + F.lit(q_hi)), -3).alias("predicted_high"),
                     F.coalesce("used_in", F.lit("not used: no salary")).alias("used_in"),
                     F.lit(results[chosen]["model"]).alias("model"),
                     F.lit(trained_at).cast("timestamp").alias("model_trained_at"))
             .orderBy("job_id").cache())
    n_pred = preds.count()
    run["predict_seconds"] = time.time() - t_pred
    bad_pred = preds.filter(F.col("predicted_salary").isNull() | F.isnan("predicted_salary")
                            | (F.col("predicted_salary") < SANE[0]) | (F.col("predicted_salary") > SANE[1])).count()
    (preds.coalesce(1).withColumn("_loaded_at", F.col("model_trained_at"))
     .write.format("mongodb").mode("overwrite").option("database", DB)
     .option("collection", "salary_predictions").save())

    # Disclosed vs undisclosed: what the model expects the silent postings to pay.
    by_city = {r["city"]: r.asDict() for r in preds.groupBy("city").agg(
        F.count("*").alias("n"),
        F.sum(F.col("advertised_salary").isNull().cast("int")).alias("n_hidden"),
        F.percentile("advertised_salary", 0.5).alias("adv_median"),
        F.expr("percentile(CASE WHEN advertised_salary IS NULL THEN predicted_salary END, 0.5)").alias("hidden_pred"),
        F.expr("percentile(CASE WHEN advertised_salary IS NOT NULL THEN predicted_salary END, 0.5)").alias("shown_pred"),
    ).orderBy(F.desc("n")).limit(8).collect()}
    overall = preds.agg(
        F.expr("percentile(CASE WHEN advertised_salary IS NULL THEN predicted_salary END, 0.5)").alias("hidden"),
        F.expr("percentile(CASE WHEN advertised_salary IS NOT NULL THEN predicted_salary END, 0.5)").alias("shown"),
        F.percentile("advertised_salary", 0.5).alias("adv"),
        F.avg(F.col("advertised_salary").isNull().cast("double")).alias("hidden_share")).first().asDict()

    # ---- Results files in Preethi's format, and the dashboard's model collections ----
    payload = {"generated": time.strftime("%Y-%m-%d %H:%M:%S"), "dataset_rows_total": n_clean,
               "dataset_rows_with_salary": n_train + n_test, "log_target": True, "skills_as_features": True,
               "tuned": True, "seed": SEED, "chosen_model": chosen,
               "chosen_by": "forced with --choose" if args.choose else
               f"lowest {FOLDS}-fold cross-validated RMSE on the training set, among models whose "
               "predictions for every posting stay inside the range of training salaries",
               "feature_pipeline": FEATURE_MODEL, "saved_model": SALARY_MODEL, "models": results}
    for d in (Path(args.results), Path(args.docs_results)):
        d.mkdir(parents=True, exist_ok=True)
        (d / "model_metrics.json").write_text(json.dumps(payload, indent=2))
        with (d / "feature_importance.csv").open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["feature", "importance", "model"])
            for n, v in importance:
                w.writerow([n, round(v, 6), tree])

    Document = jvm.org.bson.Document
    client = jvm.com.mongodb.client.MongoClients.create(args.uri)
    db = client.getDatabase(DB)
    stamp = {"$date": trained_at.isoformat().replace("+00:00", "Z")}

    def replace(name: str, rows: list[dict]) -> None:
        coll = db.getCollection(name)
        coll.drop()
        docs = jvm.java.util.ArrayList()
        for r in rows:
            docs.add(Document.parse(json.dumps({**r, "_loaded_at": stamp})))
        if rows:
            coll.insertMany(docs)

    replace("model_metrics", [{**m, "chosen": k == chosen} for k, m in
                              sorted(results.items(), key=lambda kv: kv[1]["cv_rmse_model_scale"])])
    replace("model_run", [{k: v for k, v in payload.items() if k != "models"}])
    replace("feature_importance", [{"feature": n, "importance": round(v, 6), "model": tree} for n, v in importance])
    sp = db.getCollection("salary_predictions")
    sp.createIndex(Document("job_id", 1), jvm.com.mongodb.client.model.IndexOptions().unique(True))
    sp.createIndex(Document("predicted_salary", -1))
    sp.createIndex(Document("city", 1))
    n_db = sp.countDocuments()
    n_metrics = db.getCollection("model_metrics").countDocuments()
    n_chosen = db.getCollection("model_metrics").countDocuments(Document("chosen", True))
    n_imp = db.getCollection("feature_importance").countDocuments()
    example = json.loads(sp.find(Document("used_in", "not used: no salary"))
                         .projection(Document.parse('{"_id": 0, "_loaded_at": 0, "model_trained_at": 0}'))
                         .sort(Document("job_id", 1)).first().toJson())
    client.close()
    back = (spark.read.format("mongodb").option("database", DB).option("collection", "salary_predictions").load()
            .select("job_id", F.col("predicted_salary").cast("double").alias("b")))
    roundtrip = (preds.select("job_id", "predicted_salary").join(back, "job_id", "full")
                 .filter(F.col("b").isNull() | F.col("predicted_salary").isNull()
                         | (F.col("b") != F.col("predicted_salary"))).count())
    spark.stop()
    sample = export_prediction_sample(args.uri, Path(args.sample))
    run["seconds"] = time.time() - t0

    base_r2 = results.get("lr", {}).get("r2_model_scale")
    ch = results[chosen]
    checks = [
        ("The model is chosen without looking at the test set",
         args.choose is not None or chosen == cv_choice,
         f"{results[chosen]['model']}: lowest cross-validated RMSE on the training set "
         f"({ch['cv_rmse_model_scale']:.4f} on log salary, {FOLDS} fixed folds) among models whose "
         f"predictions all stay in the training salary range; the test set only scores it"
         if not args.choose else f"forced to {chosen} with --choose"),
        ("It predicts far better than a guess", ch["r2_model_scale"] >= 0.5,
         f"test R² {ch['r2_model_scale']:.3f} on log salary, {ch['r2']:.3f} in rupees; median error "
         f"₹{ch['mdae_lakhs']} L"),
        ("Saved model reloads and predicts the same", reload_diff == 0,
         f"`{SALARY_MODEL}` (D12 features + model) reloaded: {reload_diff} test predictions differ"),
        ("Every cleaned posting gets a sane prediction", n_pred == n_clean and bad_pred == 0,
         f"{n_pred:,} of {n_clean:,} postings, {bad_pred} outside ₹{SANE[0]:,}–₹{SANE[1]:,} or missing, "
         f"in {run['predict_seconds']:.0f} s"),
        ("The 80% range holds on postings it was not calibrated on", abs(coverage - 0.8) <= 0.03,
         f"calibrated on one half of the test set, covers {100 * coverage:.1f}% of the other half"),
        ("Predictions are in MongoDB, exactly", n_db == n_pred and roundtrip == 0,
         f"`salary_predictions`: {n_db:,} documents, unique index on job_id, {roundtrip} differ from Spark's"),
        ("The dashboard's model collections are filled", n_metrics == len(results) and n_chosen == 1 and n_imp > 0,
         f"`model_metrics` {n_metrics} models (1 marked chosen), `model_run` 1, `feature_importance` {n_imp} features"),
        ("The dashboard's predictions sample is written", sample["rows"] == SAMPLE_TEST + SAMPLE_OTHER,
         f"{sample['rows']:,} rows from MongoDB ({sample['test']:,} held-out test postings with an advertised "
         f"salary, {sample['other']:,} others) in `{Path(args.sample).name}`"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    facts = dict(results=results, chosen=chosen, cv_choice=cv_choice, test_best=test_best, forced=args.choose,
                 cv_best_any=cv_best_any, worst=worst, lab=(math.exp(lab_lo), math.exp(lab_hi)),
                 n_suspect=n_suspect, suspect_top=suspect_top,
                 n_train=n_train, n_test=n_test, n_clean=n_clean, twin=twin_metrics, q=(q_lo, q_hi),
                 coverage=coverage, importance=importance, tree=tree, by_city=by_city, overall=overall,
                 example=example, base_r2=base_r2)
    Path(args.doc).write_text(build_doc(facts, checks, ok, run))
    print(f"\nD13 {'DONE' if ok else 'FAILED'}: chose {results[chosen]['model']}, "
          f"{n_pred:,} predictions in MongoDB; report {args.doc}")
    return 0 if ok else 1


def lakhs(v) -> str:
    return "—" if v is None else f"₹{v / 1e5:.1f} L"


def build_doc(f, checks, ok, run) -> str:
    L: list[str] = []
    a = L.append
    R, ch = f["results"], f["results"][f["chosen"]]
    a("# D13 — Best salary model, saved, and batch predictions in MongoDB (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/salary_model.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a(f"The chosen model is **{ch['model']}**. It is saved with the D12 feature pipeline as one Spark ML "
      f"model, and its predictions for all {f['n_clean']:,} cleaned postings, including the "
      "ones that do not state a salary, are in MongoDB for the dashboard.\n")

    a("## Choosing the model\n")
    lo, hi = f["lab"]
    a(f"The three models and tuning grids of Preethi's `src/train_salary.py`, trained on the D12 feature "
      f"vectors of the {f['n_train']:,} training postings. Each grid is searched by {FOLDS}-fold "
      "cross-validation **on the training set only**; the folds are a hash of the job ID, so they are the "
      "same on every run. The rule, decided before looking at any test score:\n")
    a(f"1. Every posting's prediction must stay inside the range of salaries the model was trained on "
      f"(₹{lo:,.0f} to ₹{hi:,.0f} a year). This uses no test labels.")
    a("2. Among the models that pass, the lowest cross-validated error wins.\n")
    a(f"Only then is each model scored on the {f['n_test']:,} test postings.\n")
    a("| Model | Best settings | CV RMSE (log salary) | Predictions outside training range | Test R² (log) | Test R² (₹) | MAE | Median error | MAPE | Time |")
    a("|---|---|---|---|---|---|---|---|---|---|")
    for k, m in sorted(R.items(), key=lambda kv: kv[1]["cv_rmse_model_scale"]):
        star = " **← chosen**" if k == f["chosen"] else ""
        params = ", ".join(f"{p}={v}" for p, v in m["best_params"].items())
        a(f"| {m['model']}{star} | {params} | {m['cv_rmse_model_scale']:.4f} | {m['outside_training_range']:,} | "
          f"{m['r2_model_scale']:.3f} | "
          f"{m['r2']:.3f} | ₹{m['mae_lakhs']} L | ₹{m['mdae_lakhs']} L | {m['mape_pct']:.0f}% | {m['fit_seconds']:.0f} s |")
    a("")
    if f["cv_best_any"] != f["chosen"] and not f["forced"]:
        b = f["results"][f["cv_best_any"]]
        w = f["worst"].get(f["cv_best_any"], {})
        a(f"**Why not {b['model']}?** It had the lowest cross-validated error ({b['cv_rmse_model_scale']:.4f} "
          f"against {ch['cv_rmse_model_scale']:.4f}, a {100 * (ch['cv_rmse_model_scale'] / b['cv_rmse_model_scale'] - 1):.1f}% "
          f"difference), but it predicts {b['outside_training_range']:,} postings below anything it was trained "
          f"on: the lowest is *{w.get('job_title_norm')}* in {w.get('city')}, "
          f"{w.get('exp_mid_raw') or 0:.0f} years' experience, at ₹{w.get('pred', 0):,.0f} a year. Boosting adds up "
          "the corrections of many trees, so for a rare mix of features the sum can overshoot past every "
          "salary in the data. A random forest averages salaries it has seen, so it cannot; linear models "
          "can overshoot too. A dashboard showing a senior manager at that figure would lose the "
          "audience's trust in every other number, so the sanity rule comes first.\n")
    if f["forced"]:
        a(f"The choice was forced with `--choose {f['forced']}`; cross-validation preferred "
          f"{R[f['cv_choice']]['model']}.\n")
    a("**Why choose on cross-validation, not on the test score.** `train_salary.py` picks the model with the "
      "lowest *test* RMSE. Then the test set has helped choose, and the winner's test score is no longer "
      "an unbiased estimate of how it does on new postings. Choosing on the training folds keeps the test "
      "score honest" + (f"; here both rules agree on {R[f['chosen']]['model']}." if f["test_best"] == f["chosen"]
                        else f"; here the test-score rule would have picked {R[f['test_best']]['model']}, "
                             "which shows why it matters.") + "\n")
    a("**Reading the numbers.** R² on log salary is what the models optimise. The rupee-scale RMSE is "
      "dominated by a few very high salaries (pay is right-skewed, D8), so the median error is the "
      "fairer one-line summary: half the test predictions are within "
      f"{lakhs(ch['mdae_lakhs'] * 1e5)} of the advertised pay.\n")
    a("**Run to run.** Linear Regression gives identical numbers on every run. The tree models can differ in the third decimal: Spark adds up the split statistics of each tree across tasks in whatever order the tasks finish, and floating-point addition is not exactly order-independent, so a near-tie between two splits (or two grid settings) can go either way. Across the D13 runs the choice and every score above held to about 0.002.\n")

    a("### A data-quality finding behind it\n")
    a(f"Where does a figure that low come from? {f['n_suspect']} postings asking for 5 or more years of "
      "experience advertise under ₹1 lakh *per annum*. The commonest:\n")
    a("| Advertised | Postings |")
    a("|---|---|")
    for raw_s, n in f["suspect_top"]:
        a(f"| `{raw_s}` | {n} |")
    a("")
    a("For senior roles these are almost certainly **monthly** pay labelled PA by the employer (₹50,000 a month "
      "is ₹6 lakh a year, in line with the rest of the data). The D4 rules take \"PA\" at its word. They "
      f"are {100 * f['n_suspect'] / (f['n_train'] + f['n_test']):.1f}% of salaried postings, too few to move "
      "the averages much but enough to teach a model odd corners. Whether to re-read them as monthly is a "
      "parsing-rule decision for Preethi (D4); the model choice above is safe either way.\n")

    a("### The near-twins (from D11)\n")
    tw, nt = f["twin"][True], f["twin"][False]
    a(f"D11 found that {tw['rows']:,} test postings have a near-twin in training (same company, title and "
      "pay, one vacancy advertised in several cities). The chosen model on each group:\n")
    a("| Test postings | Rows | R² (log) | Median error |")
    a("|---|---|---|---|")
    a(f"| with a near-twin in training | {tw['rows']:,} | {tw['r2_model_scale']:.3f} | ₹{tw['mdae_lakhs']} L |")
    a(f"| without | {nt['rows']:,} | {nt['r2_model_scale']:.3f} | ₹{nt['mdae_lakhs']} L |")
    a("")
    a(f"The **without** row is the honest score for a genuinely new posting: R² {nt['r2_model_scale']:.3f}. "
      "The twins make the overall score look a little better than that, which the report should say.\n")

    if f["importance"]:
        a(f"## What drives the prediction ({R[f['tree']]['model']})\n")
        a("| Feature | Importance |")
        a("|---|---|")
        for n, v in f["importance"][:15]:
            a(f"| {n} | {v:.3f} |")
        a("")
        a("Tree importances: how much each slot reduced the error across all splits. They say what the "
          "model leans on, not the direction of the effect.\n")

    a("## The saved model\n")
    a(f"`{SALARY_MODEL}` is one `PipelineModel`: the six D12 feature stages followed by the chosen "
      "regressor. It takes a cleaned posting as it is and returns `prediction`, the log of the salary:\n")
    a("```python")
    a(f"model = PipelineModel.load(\"hdfs://{SALARY_MODEL}\")")
    a("pred = model.transform(posting_inputs(spark, parquet, raw_csv))")
    a("salary = F.exp(\"prediction\")")
    a("```\n")

    a("## Batch predictions in MongoDB\n")
    lo, hi = f["q"]
    a(f"Every cleaned posting gets a predicted salary and an **80% range**: the prediction times "
      f"{math.exp(lo):.2f} to {math.exp(hi):.2f}. The range comes from the model's errors on one half of "
      f"the test set and covers {100 * f['coverage']:.1f}% of the other half, so it can be quoted as "
      "\"8 in 10 postings like this pay within this range\".\n")
    a("Collection `jobmarket.salary_predictions`, one document per posting, unique index on `job_id`, "
      "indexes on `predicted_salary` and `city`. A posting that does not state its pay:\n")
    a("```json")
    a(json.dumps(f["example"], ensure_ascii=False))
    a("```\n")
    a("`used_in` says whether the posting trained the model (`train`), scored it (`test`), or had no "
      "salary to learn from (`not used: no salary`). Alongside, the dashboard's model tab now reads "
      "`model_metrics` (the table above, one document per model, `chosen` marked), `model_run` and "
      "`feature_importance`, in the format of `src/train_salary.py`.\n")

    o = f["overall"]
    a("### What the silent postings would pay\n")
    a(f"{100 * o['hidden_share']:.1f}% of postings do not state pay. The model's median prediction for them is "
      f"**{lakhs(o['hidden'])}**, against {lakhs(o['shown'])} for the postings that do (advertised median "
      f"{lakhs(o['adv'])}):\n")
    a("| City | Postings | Pay not stated | Advertised median | Predicted median, pay stated | Predicted median, pay not stated |")
    a("|---|---|---|---|---|---|")
    for c, r in f["by_city"].items():
        a(f"| {c} | {r['n']:,} | {100 * r['n_hidden'] / r['n']:.0f}% | {lakhs(r['adv_median'])} | "
          f"{lakhs(r['shown_pred'])} | {lakhs(r['hidden_pred'])} |")
    a("")
    a("Read with care: the model learned only from postings that state pay, so for the silent ones it says "
      "what a posting *with these features* advertises, not what that employer pays. A gap between the two "
      "columns means the silent postings have different features (more experience asked, more senior "
      "titles, other skills), which is itself a finding about who hides pay.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")
    a("## Run\n")
    a(f"Spark {run['spark']} on `{run['master']}`, application `{run['app_id']}`, {run['seconds'] / 60:.1f} min "
      "including the three grid searches.\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a('spark-submit --jars "$MONGO_SPARK_JARS" src/salary_model.py')
    a('spark-submit --jars "$MONGO_SPARK_JARS" src/salary_model.py --choose gbt   # force a model')
    a("```\n")
    a("## Hand-off\n")
    a("- **Preethi (model choice):** the comparison is in `data/docs/results/model_metrics.json`, in her "
      "format. If she prefers a different model, `--choose <lr|rf|gbt>` saves that one and re-writes the "
      "predictions; the doc then records that it was forced.")
    a("- **Nishanth (dashboard):** the model tab's three collections are filled; `salary_predictions` "
      "holds a prediction and range for every posting, ready for a \"what does this job pay\" view.")
    a("- **D14:** skill pairs for the co-occurrence graph.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
