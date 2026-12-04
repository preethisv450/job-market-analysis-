"""
D11, D12, D13 — Salary prediction with Spark MLlib.

  D11  Linear Regression baseline              --models lr
  D12  Random Forest and GBT, tuned            --models lr,rf,gbt --tune
  D13  Compare RMSE and R2, pick and save one  (this script always does this)

Local run on the sample data:
    spark-submit --master local[*] --driver-memory 4G src/train_salary.py \
        --input out/jobs_clean --local

Cluster run with tuning:
    spark-submit --master yarn --deploy-mode client \
        --num-executors 4 --executor-memory 4G \
        --py-files src/config.py,src/parse_rules.py,src/skills.py \
        src/train_salary.py --input hdfs:///user/hive/warehouse/jobs_clean --tune

Modelling decisions, stated here because the report has to defend them:

  * Target is log(salary_mid), not salary_mid. Advertised pay is right-skewed,
    so on the raw rupee scale a handful of senior roles dominate the squared
    error and the model underfits everything else. Metrics are reported back on
    the rupee scale after exponentiating, so RMSE stays readable.
  * Rows without a disclosed salary are dropped, not imputed. Imputing the
    target teaches the model the mean and inflates R2 for no reason.
  * Features: experience (numeric), skill count, city, industry, normalised
    role, and the skills array as a bag of words via CountVectorizer. Skills
    matter most and are the project's actual contribution, so they go in as
    individual binary features rather than a count.
  * The split is 80/20 with a fixed seed, taken once and reused by every model,
    so the comparison in D13 is like-for-like.
  * Rare categories are bucketed by StringIndexer's handleInvalid='keep', which
    stops an unseen city in the test split from killing the run.

Outputs:
    out/results/model_metrics.json     the D13 comparison table
    out/results/feature_importance.csv top drivers from the tree model
    out/models/best_model/            the saved pipeline, for the dashboard
"""

from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import (
    CountVectorizer,
    OneHotEncoder,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.regression import (
    GBTRegressor,
    LinearRegression,
    RandomForestRegressor,
)
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[1]

# Categorical columns used as features, in priority order. Any that are missing
# or entirely null in the dataset are dropped automatically.
CATEGORICAL = ["city", "industry", "job_title_norm", "exp_band"]
NUMERIC = ["exp_mid", "skill_count"]


def collapse_rare_categories(df, column: str, max_levels: int):
    """Keep the top `max_levels` values of a column, relabel the rest "Other"."""
    top = [
        r[column]
        for r in (
            df.groupBy(column).count().orderBy(F.col("count").desc())
            .limit(max_levels).select(column).collect()
        )
        if r[column] is not None
    ]
    kept, total = df.filter(F.col(column).isin(top)).count(), df.count()
    print(f"  {column}: kept top {len(top):,} levels, covering "
          f"{kept / max(total, 1) * 100:.1f}% of rows; rest -> 'Other'")
    return df.withColumn(
        column,
        F.when(F.col(column).isin(top), F.col(column)).otherwise(F.lit("Other")),
    )


def build_pipeline_stages(df, use_skills: bool, max_skill_features: int):
    """Assemble the feature pipeline, skipping columns this dataset lacks."""
    stages = []
    assembler_inputs: list[str] = []

    present_categorical = []
    for col in CATEGORICAL:
        if col not in df.columns:
            continue
        non_null = df.filter(F.col(col).isNotNull()).limit(1).count()
        if non_null:
            present_categorical.append(col)

    for col in present_categorical:
        indexer = StringIndexer(
            inputCol=col,
            outputCol=f"{col}_idx",
            handleInvalid="keep",  # unseen category in test -> its own bucket
        )
        encoder = OneHotEncoder(
            inputCols=[f"{col}_idx"],
            outputCols=[f"{col}_vec"],
            handleInvalid="keep",
        )
        stages += [indexer, encoder]
        assembler_inputs.append(f"{col}_vec")

    present_numeric = [c for c in NUMERIC if c in df.columns]
    assembler_inputs += present_numeric

    if use_skills and "skills" in df.columns:
        # Bag of skills. minDF=5 drops skills seen in fewer than five postings,
        # which are noise and make the model memorise individual rows.
        stages.append(
            CountVectorizer(
                inputCol="skills",
                outputCol="skills_vec",
                vocabSize=max_skill_features,
                minDF=5.0,
                binary=True,
            )
        )
        assembler_inputs.append("skills_vec")

    stages.append(
        VectorAssembler(
            inputCols=assembler_inputs,
            outputCol="features",
            handleInvalid="skip",
        )
    )
    return stages, present_categorical, present_numeric


def evaluate(predictions, label_col: str, log_target: bool) -> dict:
    """
    RMSE, MAE, R2 and MAPE. When the target was logged, the rupee-scale
    metrics are computed on exponentiated values so the numbers mean something
    to a reader; R2 is reported on both scales because the log-scale figure is
    the one the model actually optimised.
    """
    metrics: dict[str, float] = {}

    r2_model = RegressionEvaluator(
        labelCol=label_col, predictionCol="prediction", metricName="r2"
    ).evaluate(predictions)
    metrics["r2_model_scale"] = round(r2_model, 4)

    if log_target:
        rupees = predictions.withColumn("actual_inr", F.exp(F.col(label_col))).withColumn(
            "pred_inr", F.exp(F.col("prediction"))
        )
    else:
        rupees = predictions.withColumn("actual_inr", F.col(label_col)).withColumn(
            "pred_inr", F.col("prediction")
        )

    for name, metric in (("rmse", "rmse"), ("mae", "mae"), ("r2", "r2")):
        value = RegressionEvaluator(
            labelCol="actual_inr", predictionCol="pred_inr", metricName=metric
        ).evaluate(rupees)
        metrics[name] = round(value, 4)

    mape = rupees.select(
        F.avg(F.abs((F.col("actual_inr") - F.col("pred_inr")) / F.col("actual_inr")) * 100).alias("m")
    ).collect()[0]["m"]
    metrics["mape_pct"] = round(float(mape), 2) if mape is not None else None
    metrics["rmse_lakhs"] = round(metrics["rmse"] / 100000, 2)
    metrics["mae_lakhs"] = round(metrics["mae"] / 100000, 2)
    return metrics


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=str(REPO_ROOT / "out" / "jobs_clean"))
    ap.add_argument("--models", default="lr,rf,gbt", help="comma list: lr, rf, gbt")
    ap.add_argument("--tune", action="store_true", help="D12 CrossValidator grids")
    ap.add_argument("--folds", type=int, default=3)
    ap.add_argument("--no-log-target", action="store_true", help="train on raw rupees")
    ap.add_argument("--no-skills", action="store_true", help="drop skill features")
    ap.add_argument("--max-skill-features", type=int, default=300)
    ap.add_argument("--max-categories", type=int, default=300,
                    help="cap the levels of each categorical feature")
    ap.add_argument("--driver-memory", default="4g",
                    help="JVM heap for local runs, e.g. 4g or 6g")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--out", default=str(REPO_ROOT / "out"))
    args = ap.parse_args()

    log_target = not args.no_log_target
    wanted = [m.strip().lower() for m in args.models.split(",") if m.strip()]

    import os as _os

    if args.local:
        _os.environ["PYSPARK_SUBMIT_ARGS"] = (
            f"--driver-memory {args.driver_memory} pyspark-shell"
        )

    builder = SparkSession.builder.appName("JobMarket-Salary-D11toD13")
    if args.local:
        builder = builder.master("local[*]")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    out_dir = Path(args.out)
    (out_dir / "results").mkdir(parents=True, exist_ok=True)
    (out_dir / "models").mkdir(parents=True, exist_ok=True)

    print(f"Reading cleaned postings from {args.input}")
    df = spark.read.parquet(args.input)
    total = df.count()

    # ---- Training population: disclosed salary only ----
    data = df.filter(F.col("salary_mid").isNotNull() & (F.col("salary_mid") > 0))
    if "exp_mid" in data.columns:
        data = data.withColumn("exp_mid", F.coalesce(F.col("exp_mid"), F.lit(0.0)))
    if "skill_count" in data.columns:
        data = data.withColumn("skill_count", F.coalesce(F.col("skill_count"), F.lit(0)))

    usable = data.count()
    print(f"Postings: {total:,} total, {usable:,} with a disclosed salary "
          f"({usable / max(total,1) * 100:.1f}%)")
    if usable < 200:
        raise SystemExit(
            f"Only {usable} rows have a salary. Too few to train or trust. "
            "Check the D4 parsing rules against the real salary column first."
        )

    print("\nCapping categorical levels:")
    for _cat in CATEGORICAL:
        if _cat in data.columns:
            _n = data.select(_cat).distinct().count()
            if _n > args.max_categories:
                data = collapse_rare_categories(data, _cat, args.max_categories)
            else:
                print(f"  {_cat}: {_n:,} levels, under the cap, left as is")
    data = data.cache()

    label_col = "label_value"
    if log_target:
        data = data.withColumn(label_col, F.log(F.col("salary_mid")))
        print("Target: log(salary_mid), metrics reported back in rupees")
    else:
        data = data.withColumn(label_col, F.col("salary_mid"))
        print("Target: salary_mid in rupees")

    # ---- One split, reused by every model ----
    train, test = data.randomSplit([0.8, 0.2], seed=args.seed)
    train.cache()
    test.cache()
    n_train, n_test = train.count(), test.count()
    print(f"Split: {n_train:,} train / {n_test:,} test (seed {args.seed})\n")

    stages, cat_used, num_used = build_pipeline_stages(
        data, use_skills=not args.no_skills, max_skill_features=args.max_skill_features
    )
    print(f"Categorical features: {cat_used}")
    print(f"Numeric features:     {num_used}")
    print(f"Skill features:       {'CountVectorizer, up to ' + str(args.max_skill_features) if not args.no_skills else 'disabled'}\n")

    # ---- Model definitions ----
    definitions = {
        "lr": (
            "Linear Regression (D11 baseline)",
            LinearRegression(featuresCol="features", labelCol=label_col,
                             maxIter=50, regParam=0.1, elasticNetParam=0.0),
            lambda m: (ParamGridBuilder()
                       .addGrid(m.regParam, [0.01, 0.1, 0.5])
                       .addGrid(m.elasticNetParam, [0.0, 0.5])
                       .build()),
        ),
        "rf": (
            "Random Forest (D12)",
            RandomForestRegressor(featuresCol="features", labelCol=label_col,
                                  numTrees=60, maxDepth=10, maxBins=64, seed=args.seed),
            lambda m: (ParamGridBuilder()
                       .addGrid(m.numTrees, [60, 120])
                       .addGrid(m.maxDepth, [8, 12])
                       .build()),
        ),
        "gbt": (
            "Gradient Boosted Trees (D12)",
            GBTRegressor(featuresCol="features", labelCol=label_col,
                         maxIter=60, maxDepth=6, maxBins=64, stepSize=0.1, seed=args.seed),
            lambda m: (ParamGridBuilder()
                       .addGrid(m.maxDepth, [4, 6])
                       .addGrid(m.maxIter, [60, 100])
                       .build()),
        ),
    }

    evaluator = RegressionEvaluator(labelCol=label_col, predictionCol="prediction",
                                    metricName="rmse")

    results: dict[str, dict] = {}
    fitted: dict[str, PipelineModel] = {}

    for key in wanted:
        if key not in definitions:
            print(f"Skipping unknown model '{key}'")
            continue
        label, estimator, grid_fn = definitions[key]
        print("=" * 66)
        print(label)
        print("=" * 66)
        started = time.time()

        pipeline = Pipeline(stages=stages + [estimator])

        if args.tune:
            grid = grid_fn(estimator)
            print(f"CrossValidator: {len(grid)} parameter combinations x {args.folds} folds")
            cv = CrossValidator(
                estimator=pipeline,
                estimatorParamMaps=grid,
                evaluator=evaluator,
                numFolds=args.folds,
                parallelism=2,
                seed=args.seed,
            )
            cv_model = cv.fit(train)
            model = cv_model.bestModel
            best_params = {}
            best_index = cv_model.avgMetrics.index(min(cv_model.avgMetrics))
            for param, value in grid[best_index].items():
                best_params[param.name] = value
            cv_rmse = round(min(cv_model.avgMetrics), 4)
            print(f"Best parameters: {best_params}")
        else:
            model = pipeline.fit(train)
            best_params = {}
            cv_rmse = None

        predictions = model.transform(test)
        metrics = evaluate(predictions, label_col, log_target)
        metrics.update({
            "model": label,
            "key": key,
            "train_rows": n_train,
            "test_rows": n_test,
            "tuned": args.tune,
            "best_params": {k: str(v) for k, v in best_params.items()},
            "cv_rmse_model_scale": cv_rmse,
            "fit_seconds": round(time.time() - started, 1),
        })
        results[key] = metrics
        fitted[key] = model

        print(f"  RMSE  {metrics['rmse']:>14,.0f} INR  ({metrics['rmse_lakhs']} lakhs)")
        print(f"  MAE   {metrics['mae']:>14,.0f} INR  ({metrics['mae_lakhs']} lakhs)")
        print(f"  R2    {metrics['r2']:>14.4f}")
        print(f"  MAPE  {metrics['mape_pct']:>14.2f} %")
        print(f"  time  {metrics['fit_seconds']:>14.1f} s\n")

    if not results:
        raise SystemExit("No models were trained. Check --models.")

    # ---- D13: compare and choose ----
    best_key = min(results, key=lambda k: results[k]["rmse"])
    best = results[best_key]

    print("=" * 66)
    print("D13 MODEL COMPARISON")
    print("=" * 66)
    print(f"{'Model':<34}{'RMSE (L)':>11}{'MAE (L)':>10}{'R2':>8}{'MAPE':>8}")
    print("-" * 66)
    for key, m in sorted(results.items(), key=lambda kv: kv[1]["rmse"]):
        marker = "  <- chosen" if key == best_key else ""
        print(f"{m['model']:<34}{m['rmse_lakhs']:>11.2f}{m['mae_lakhs']:>10.2f}"
              f"{m['r2']:>8.3f}{m['mape_pct']:>7.1f}%{marker}")
    print("-" * 66)
    print(f"Chosen: {best['model']} — lowest RMSE at "
          f"{best['rmse_lakhs']} lakhs, R2 {best['r2']:.3f}")

    if len(results) > 1:
        baseline = results.get("lr")
        if baseline and best_key != "lr":
            gain = (baseline["rmse"] - best["rmse"]) / baseline["rmse"] * 100
            print(f"That is {gain:.1f}% lower RMSE than the linear baseline.")

    # ---- Feature importance from the chosen tree model, if there is one ----
    importance_path = out_dir / "results" / "feature_importance.csv"
    tree_key = best_key if best_key in {"rf", "gbt"} else next(
        (k for k in ("rf", "gbt") if k in fitted), None
    )
    if tree_key:
        model = fitted[tree_key]
        stage = model.stages[-1]
        try:
            importances = stage.featureImportances.toArray()

            # Recover the real category labels from the StringIndexer stages so
            # the report can say "Bengaluru" instead of "city=0".
            index_labels: dict[str, list[str]] = {}
            for st in model.stages:
                if type(st).__name__ == "StringIndexerModel":
                    base = st.getOutputCol().replace("_idx", "")
                    index_labels[base] = list(st.labels)

            names: list[str] = []
            for st in model.stages:
                cls = type(st).__name__
                if cls == "OneHotEncoderModel":
                    base = st.getInputCols()[0].replace("_idx", "")
                    size = st.categorySizes[0]
                    labels = index_labels.get(base, [])
                    for i in range(size):
                        label = labels[i] if i < len(labels) else f"other/unseen"
                        names.append(f"{base}={label}")
                elif cls == "CountVectorizerModel":
                    names += [f"skill:{v}" for v in st.vocabulary]
            names += num_used
            rows = sorted(zip(names[: len(importances)], importances),
                          key=lambda p: p[1], reverse=True)
            import csv as _csv

            with importance_path.open("w", newline="", encoding="utf-8") as fh:
                writer = _csv.writer(fh)
                writer.writerow(["feature", "importance", "model"])
                for name, score in rows:
                    if score > 0:
                        writer.writerow([name, round(float(score), 6), tree_key])
            print(f"\nTop drivers of predicted salary ({tree_key}):")
            for name, score in rows[:12]:
                print(f"  {score:.4f}  {name}")
            print(f"Full list: {importance_path}")
        except Exception as exc:
            print(f"Could not extract feature importances: {exc}")

    # ---- Save the chosen model and the metrics ----
    model_path = out_dir / "models" / "best_model"
    fitted[best_key].write().overwrite().save(str(model_path))

    metrics_path = out_dir / "results" / "model_metrics.json"
    payload = {
        "generated": time.strftime("%Y-%m-%d %H:%M:%S"),
        "dataset_rows_total": total,
        "dataset_rows_with_salary": usable,
        "log_target": log_target,
        "skills_as_features": not args.no_skills,
        "tuned": args.tune,
        "seed": args.seed,
        "chosen_model": best_key,
        "models": results,
    }
    metrics_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    print(f"\nSaved model  -> {model_path}")
    print(f"Saved metrics -> {metrics_path}")
    print("\nFor the report, quote RMSE in lakhs and R2 together, and say the "
          "model trains only on salary-disclosing postings.")

    spark.stop()


if __name__ == "__main__":
    main()
