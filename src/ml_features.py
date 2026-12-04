"""
D11 — ML features for salary prediction: encoding, skill vectors, train/test split.

    source cluster/env.sh
    spark-submit src/ml_features.py

Reads the D5 Parquet (and the raw landing CSV for the company columns the
cleaning did not keep) and writes, in HDFS:

  /data/jobmarket/ml/train          training set, Parquet   (~80% of postings with a salary)
  /data/jobmarket/ml/test           test set, Parquet       (~20%)
  /data/jobmarket/ml/skills_vocab   the fitted CountVectorizerModel (skills -> vector positions)

and locally:

  data/samples/ml_features_sample.csv     small sample for Preethi, to build the model against
  data/docs/results/ml_feature_manifest.json   every feature, its levels and fill values
  data/docs/d11-ml-features.md            the D11 report

Rules that keep the test set honest:
  * Every learned value is learned from the training rows only: the category levels kept,
    the fill-in medians and the skills vocabulary. The test set is only transformed.
  * The split is a hash of job_id, not randomSplit. randomSplit(seed) depends on how the
    rows happen to be partitioned, so the "same" seeded split can differ between runs;
    a hash of the ID cannot. The job measures both.
  * Only postings that disclose a salary are used, and the label is log(salary_mid):
    pay is right-skewed, so on the rupee scale a few senior roles dominate the error.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from datetime import datetime
from pathlib import Path

from pyspark.ml.feature import CountVectorizerModel
from pyspark.sql import DataFrame, SparkSession, functions as F

from config import DOCS_DIR, HDFS_CLEAN_DIR, REPO_ROOT

ML_DIR = "/data/jobmarket/ml"
LANDING = "/data/jobmarket/landing/jobs.csv"
TRAIN_PCT = 80
SPLIT_SEED = 11
MIN_CITY = 20        # a city needs this many training postings to keep its own level
MIN_TITLE = 10       # same for a normalised job title
MIN_SKILL_DF = 5     # a skill needs this many training postings to get a vector position
SAMPLE_TRAIN, SAMPLE_TEST = 240, 60

# Seniority read from the normalised title, first match wins. Titles are too many
# (20,500 distinct among salaried postings) for one-hot alone; the level carries the
# part of the title that moves pay, for every posting, including rare titles.
TITLE_LEVELS = [
    ("leadership", r"\b(head|director|vp|vice president|chief|cxo|cto|cfo|ceo|coo|president|general manager)\b"),
    ("manager", r"\b(manager|mgr)\b"),
    ("lead", r"\b(lead|principal|architect|staff)\b"),
    ("senior", r"\b(senior|sr)\b"),
    ("entry", r"\b(intern|internship|trainee|fresher|apprentice|junior|jr|graduate)\b"),
]

FEATURES = [  # name, kind, source, encoding
    ("exp_mid", "numeric", "D4 experience parsing", "years; missing -> training median"),
    ("exp_missing", "numeric", "derived", "1 if the posting states no experience"),
    ("skill_count", "numeric", "D5 skills", "number of canonical skills"),
    ("log_company_reviews", "numeric", "raw ReviewsCount", "log(1 + reviews); 0 when missing"),
    ("company_rating", "numeric", "raw AggregateRating", "0-5; missing -> training median"),
    ("has_company_profile", "numeric", "derived", "1 if the company has reviews on the job board"),
    ("city_cat", "categorical", "D4 city", f"city with >= {MIN_CITY} training postings, else Other"),
    ("title_cat", "categorical", "D4 job_title_norm", f"title with >= {MIN_TITLE} training postings, else Other"),
    ("title_level", "categorical", "derived from job_title_norm", "leadership / manager / lead / senior / entry / other"),
    ("exp_band", "categorical", "D4 experience band", "as parsed"),
    ("skills_vec", "vector", "D5 skills", f"binary bag of skills; vocabulary from train, skills on ≥{MIN_SKILL_DF} postings"),
]


# The raw inputs the D12 feature pipeline starts from: a cleaned posting plus the
# company columns from the raw file. D11 derives its features from these, and D12
# packs the same derivation into one fitted PipelineModel that D13 runs on every posting.
PIPELINE_INPUTS = ["job_id", "job_title_norm", "company", "city", "exp_band", "exp_mid_raw",
                   "skill_count", "skills", "salary_mid", "reviews", "rating"]


def posting_inputs(spark: SparkSession, parquet: str, raw_csv: str) -> DataFrame:
    """Every cleaned posting with the pipeline's raw inputs (salary or not)."""
    raw = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
           .csv(raw_csv)
           .select(F.trim("jobId").alias("job_id"),
                   F.col("ReviewsCount").cast("double").alias("reviews"),
                   F.col("AggregateRating").cast("double").alias("rating"))
           .dropDuplicates(["job_id"]))
    return (spark.read.parquet(parquet)
            .select("job_id", "job_title_norm", "company", "city", "exp_band",
                    F.col("exp_mid").alias("exp_mid_raw"), "skill_count", "skills", "salary_mid")
            .join(raw, "job_id", "left")
            .select(*PIPELINE_INPUTS))


def title_level(col):
    out = F.lit("other")
    for level, pattern in reversed(TITLE_LEVELS):
        out = F.when(F.lower(col).rlike(pattern), F.lit(level)).otherwise(out)
    return out


def split_of(df: DataFrame, key: str = "job_id") -> DataFrame:
    """Deterministic split: the same posting lands in the same set on every run."""
    bucket = F.pmod(F.xxhash64(F.col(key), F.lit(SPLIT_SEED)), F.lit(100))
    return df.withColumn("split", F.when(bucket < TRAIN_PCT, "train").otherwise("test"))


def kept_levels(train: DataFrame, col: str, min_count: int) -> list[str]:
    return [r[0] for r in train.groupBy(col).count().filter(F.col("count") >= min_count)
            .orderBy(F.desc("count"), col).collect() if r[0] is not None]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--raw", default=f"hdfs://{LANDING}")
    ap.add_argument("--out", default=f"hdfs://{ML_DIR}")
    ap.add_argument("--sample", default=str(REPO_ROOT / "data" / "samples" / "ml_features_sample.csv"))
    ap.add_argument("--manifest", default=str(DOCS_DIR / "results" / "ml_feature_manifest.json"))
    ap.add_argument("--doc", default=str(DOCS_DIR / "d11-ml-features.md"))
    args = ap.parse_args()

    t0 = time.time()
    spark = SparkSession.builder.appName("d11-ml-features").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    run = {"app_id": sc.applicationId, "master": sc.master, "spark": spark.version}

    pq = spark.read.parquet(args.parquet)
    n_clean = pq.count()

    # ---- Cleaned postings plus the company columns from the raw file, by job ID ----
    inputs = posting_inputs(spark, args.parquet, args.raw)
    base = (inputs.filter(F.col("salary_mid").isNotNull() & (F.col("salary_mid") > 0))
              .withColumn("label", F.log("salary_mid"))
              .withColumn("title_level", title_level(F.col("job_title_norm"))))
    base = split_of(base).cache()
    n_pop = base.count()
    n_raw_matched = base.filter(F.col("reviews").isNotNull() | F.col("rating").isNotNull()).count()
    n_join = base.join(spark.read.option("header", True).option("multiLine", True)
                       .option("escape", '"').csv(args.raw).select(F.trim("jobId").alias("job_id")),
                       "job_id", "left_semi").count()

    train_raw = base.filter("split = 'train'")
    # ---- Everything learned, learned from the training rows only ----
    cities = kept_levels(train_raw, "city", MIN_CITY)
    titles = kept_levels(train_raw, "job_title_norm", MIN_TITLE)
    fill = train_raw.agg(F.percentile("exp_mid_raw", 0.5).alias("exp"),
                         F.percentile("rating", 0.5).alias("rating")).first()
    exp_fill, rating_fill = float(fill["exp"]), float(fill["rating"])

    feat = (base
            .withColumn("exp_missing", F.col("exp_mid_raw").isNull().cast("double"))
            .withColumn("exp_mid", F.coalesce("exp_mid_raw", F.lit(exp_fill)))
            .withColumn("skill_count", F.col("skill_count").cast("double"))
            .withColumn("has_company_profile", F.col("reviews").isNotNull().cast("double"))
            .withColumn("log_company_reviews", F.coalesce(F.log1p("reviews"), F.lit(0.0)))
            .withColumn("company_rating", F.coalesce("rating", F.lit(rating_fill)))
            .withColumn("city_cat", F.when(F.col("city").isin(cities), F.col("city")).otherwise("Other"))
            .withColumn("title_cat", F.when(F.col("job_title_norm").isin(titles), F.col("job_title_norm"))
                        .otherwise("Other")))
    # The skills vocabulary: skills on at least MIN_SKILL_DF training postings, most common
    # first. Built here rather than by CountVectorizer.fit, which breaks ties in frequency
    # arbitrarily, so two runs could give JIRA and Databricks each other's vector position.
    # Sorting ties by name makes position i mean the same skill on every run.
    df_counts = (feat.filter("split = 'train'").select("job_id", F.explode("skills").alias("skill"))
                 .groupBy("skill").agg(F.countDistinct("job_id").alias("n"))
                 .filter(F.col("n") >= MIN_SKILL_DF).orderBy(F.desc("n"), "skill").collect())
    vocab = [r["skill"] for r in df_counts]
    cv = CountVectorizerModel.from_vocabulary(vocab, inputCol="skills", outputCol="skills_vec", binary=True)
    cols = ["job_id", "split", "label", "salary_mid",
            "exp_mid", "exp_missing", "skill_count", "log_company_reviews", "company_rating",
            "has_company_profile", "city_cat", "title_cat", "title_level", "exp_band",
            "skills", "skills_vec", "job_title_norm", "city", "company",
            # the raw inputs too, so D12's pipeline can be checked against these features
            "exp_mid_raw", "reviews", "rating"]
    sets = cv.transform(feat).select(*cols).cache()

    # ---- Write ----
    for name in ("train", "test"):
        sets.filter(F.col("split") == name).drop("split").coalesce(4) \
            .write.mode("overwrite").parquet(f"{args.out}/{name}")
    cv.write().overwrite().save(f"{args.out}/skills_vocab")
    train = spark.read.parquet(f"{args.out}/train").cache()
    test = spark.read.parquet(f"{args.out}/test").cache()
    n_train, n_test = train.count(), test.count()

    # ---- Checks ----
    overlap = train.select("job_id").intersect(test.select("job_id")).count()

    # Split stability: the hash split under two different partitionings, and
    # randomSplit(seed) under the same two, counting postings that change sets.
    def moved(a: DataFrame, b: DataFrame) -> int:
        return a.join(b, "job_id").filter(F.col("a") != F.col("b")).count()

    p1, p2 = base.select("job_id").repartition(3), base.select("job_id").repartition(11)
    h1 = split_of(p1).select("job_id", F.col("split").alias("a"))
    h2 = split_of(p2).select("job_id", F.col("split").alias("b"))
    hash_moved = moved(h1, h2)
    r1 = p1.randomSplit([0.8, 0.2], seed=42)
    r2 = p2.randomSplit([0.8, 0.2], seed=42)
    rs1 = r1[0].withColumn("a", F.lit("train")).unionByName(r1[1].withColumn("a", F.lit("test")))
    rs2 = r2[0].withColumn("b", F.lit("train")).unionByName(r2[1].withColumn("b", F.lit("test")))
    random_moved = moved(rs1, rs2)

    def profile(df: DataFrame) -> dict:
        r = df.agg(F.percentile("salary_mid", 0.5).alias("median"), F.avg("label").alias("label"),
                   F.avg("exp_mid").alias("exp"), F.avg("skill_count").alias("skills"),
                   F.avg("has_company_profile").alias("profile")).first().asDict()
        n = df.count()
        r["city_share"] = {x[0]: x[1] / n for x in df.groupBy("city_cat").count().collect()}
        r["level_share"] = {x[0]: x[1] / n for x in df.groupBy("title_level").count().collect()}
        return r

    ptr, pte = profile(train), profile(test)
    med_gap = abs(ptr["median"] - pte["median"]) / ptr["median"]
    city_gap = max(abs(ptr["city_share"].get(k, 0) - pte["city_share"].get(k, 0))
                   for k in set(ptr["city_share"]) | set(pte["city_share"]))

    numeric = ["exp_mid", "exp_missing", "skill_count", "log_company_reviews", "company_rating",
               "has_company_profile"]
    nulls = sum(d.filter(" OR ".join(f"{c} IS NULL" for c in numeric + ["city_cat", "title_cat",
                                                                           "title_level", "exp_band"])).count()
                for d in (train, test))

    # Vocabulary independently: skills on at least MIN_SKILL_DF training postings.
    vc = {r[0]: r[1] for r in train.select(F.explode("skills").alias("s")).groupBy("s").count()
          .filter(F.col("count") >= MIN_SKILL_DF).collect()}
    vocab_check = set(vc)
    vocab_ordered = vocab == sorted(vc, key=lambda k: (-vc[k], k))

    # Near-twins: a test posting whose company posted the same title at the same pay in
    # the training set (one vacancy advertised in several cities). Measures how much a
    # random split flatters the score; the company split is the stricter alternative.
    key = ["company", "job_title_norm", "salary_mid"]
    twins = test.join(train.select(*key).distinct(), key, "left_semi").count()
    by_co = split_of(base.filter(F.col("company").isNotNull()), "company")
    tr_co, te_co = by_co.filter("split='train'"), by_co.filter("split='test'")
    twins_co = te_co.join(tr_co.select(*key).distinct(), key, "left_semi").count()
    n_te_co = te_co.count()

    # Signal, measured on the training set only.
    by_level = {r[0]: (r[1], r[2]) for r in train.groupBy("title_level")
                .agg(F.count("*"), F.percentile("salary_mid", 0.5)).collect()}
    by_band = {r[0]: (r[1], r[2]) for r in train.groupBy("exp_band")
               .agg(F.count("*"), F.percentile("salary_mid", 0.5)).collect()}
    corr = {c: train.stat.corr("label", c) for c in numeric}
    unseen_title = test.filter("title_cat = 'Other'").count() / max(n_test, 1)
    unseen_title_tr = train.filter("title_cat = 'Other'").count() / max(n_train, 1)
    vec_density = train.select(F.avg(F.size(F.col("skills")))).first()[0]
    no_vec = train.filter(F.size("skills") == 0).count()

    # ---- Sample for Preethi: the first rows of each set by a hash, so it is stable ----
    order = F.xxhash64("job_id", F.lit(7))
    sample_rows = (train.orderBy(order).limit(SAMPLE_TRAIN).withColumn("split", F.lit("train"))
                   .unionByName(test.orderBy(order).limit(SAMPLE_TEST).withColumn("split", F.lit("test")))
                   .withColumn("skills", F.concat_ws("|", "skills"))
                   .select("job_id", "split", "label", "salary_mid", *numeric,
                           "city_cat", "title_cat", "title_level", "exp_band", "skills")
                   .collect())
    sample_path = Path(args.sample)
    sample_path.parent.mkdir(parents=True, exist_ok=True)
    with sample_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(sample_rows[0].__fields__)
        for r in sample_rows:
            w.writerow([round(v, 6) if isinstance(v, float) else v for v in r])
    back = {}
    with sample_path.open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            back[r["job_id"]] = (r["split"], float(r["label"]))
    sets_lookup = {r["job_id"]: ("train", r["label"]) for r in
                   train.filter(F.col("job_id").isin(list(back))).select("job_id", "label").collect()}
    sets_lookup.update({r["job_id"]: ("test", r["label"]) for r in
                        test.filter(F.col("job_id").isin(list(back))).select("job_id", "label").collect()})
    sample_bad = [k for k, (s, l) in back.items()
                  if k not in sets_lookup or sets_lookup[k][0] != s or abs(sets_lookup[k][1] - l) > 1e-5]

    manifest = {
        "created": datetime.now().isoformat(timespec="seconds"),
        "source": {"parquet": HDFS_CLEAN_DIR, "raw": LANDING},
        "sets": {"train": f"{ML_DIR}/train", "test": f"{ML_DIR}/test",
                 "skills_vocab": f"{ML_DIR}/skills_vocab", "rows": {"train": n_train, "test": n_test}},
        "label": "log(salary_mid), salary_mid in INR a year",
        "split": {"method": f"pmod(xxhash64(job_id, {SPLIT_SEED}), 100) < {TRAIN_PCT} -> train"},
        "numeric": numeric,
        "categorical": {"city_cat": cities + ["Other"], "title_cat": titles + ["Other"],
                        "title_level": [l for l, _ in TITLE_LEVELS] + ["other"],
                        "exp_band": sorted(by_band)},
        "fill_values": {"exp_mid": exp_fill, "company_rating": rating_fill, "log_company_reviews": 0.0},
        "skills_vocab": vocab,
        "title_level_rules": dict(TITLE_LEVELS),
    }
    Path(args.manifest).parent.mkdir(parents=True, exist_ok=True)
    Path(args.manifest).write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    spark.stop()
    run["seconds"] = time.time() - t0

    share = n_test / max(n_train + n_test, 1)
    checks = [
        ("Every posting with a salary is in exactly one set",
         n_train + n_test == n_pop and overlap == 0,
         f"{n_pop:,} postings with a salary (of {n_clean:,}): {n_train:,} train + {n_test:,} test, "
         f"{overlap} in both"),
        ("Split is 80/20", abs(share - 0.2) <= 0.01, f"test share {100 * share:.1f}%"),
        ("Split is stable however the data is partitioned", hash_moved == 0,
         f"hash of job_id: {hash_moved} postings change sets between 3 and 11 partitions; "
         f"randomSplit(seed=42) on the same data: {random_moved:,} change sets"),
        ("Train and test look alike", med_gap <= 0.05 and city_gap <= 0.01,
         f"median salary ₹{ptr['median']:,.0f} vs ₹{pte['median']:,.0f} ({100 * med_gap:.1f}% apart); "
         f"largest gap in a city's share {100 * city_gap:.2f} points"),
        ("Everything learned comes from the training set",
         set(vocab) == vocab_check and vocab_ordered,
         f"{len(vocab)} skills in the vocabulary = the skills on ≥{MIN_SKILL_DF} training postings, "
         "most common first, ties by name; "
         f"{len(cities)} cities and {len(titles)} titles kept by training counts; fill values are training medians"),
        ("No missing feature values", nulls == 0, f"{nulls} rows with a null feature across both sets"),
        ("Company columns joined from the raw file", n_join == n_pop,
         f"{n_join:,} of {n_pop:,} postings matched by job ID; {n_raw_matched:,} "
         f"({100 * n_raw_matched / n_pop:.0f}%) have a company profile"),
        ("Sample rows are rows of the sets", not sample_bad and len(back) == SAMPLE_TRAIN + SAMPLE_TEST,
         f"{len(back)} rows in {sample_path.relative_to(REPO_ROOT)}, all found with the same split and label"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    facts = dict(n_clean=n_clean, n_pop=n_pop, n_train=n_train, n_test=n_test, cities=cities, titles=titles,
                 vocab=vocab, exp_fill=exp_fill, rating_fill=rating_fill, by_level=by_level, by_band=by_band,
                 corr=corr, ptr=ptr, pte=pte, twins=twins, twins_co_rate=twins_co / max(n_te_co, 1),
                 unseen_title=unseen_title, unseen_title_tr=unseen_title_tr,
                 vec_density=vec_density, no_vec=no_vec, hash_moved=hash_moved, random_moved=random_moved)
    Path(args.doc).write_text(build_doc(facts, checks, ok, run, args))
    print(f"\nD11 {'DONE' if ok else 'FAILED'}: {n_train:,} train / {n_test:,} test, "
          f"{len(vocab)} skills in the vector; report {args.doc}")
    return 0 if ok else 1


def lakhs(v) -> str:
    return f"₹{v / 1e5:.1f} L"


def build_doc(f, checks, ok, run, args) -> str:
    L: list[str] = []
    a = L.append
    a("# D11 — ML features and train/test split (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/ml_features.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("The salary model (D11–D13) needs one row per posting with numbers it can learn from. This job "
      "turns the cleaned postings into those rows (encoded categories, a vector of skills, filled gaps) "
      "and splits them once into a training and a test set, written to HDFS for every model to share.\n")

    a("## The sets\n")
    a("| | |")
    a("|---|---|")
    a(f"| Population | the {f['n_pop']:,} cleaned postings that state a salary (of {f['n_clean']:,}); "
      "undisclosed pay is never imputed as a target |")
    a(f"| Training set | `{ML_DIR}/train`, **{f['n_train']:,}** postings |")
    a(f"| Test set | `{ML_DIR}/test`, **{f['n_test']:,}** postings |")
    a(f"| Skills vocabulary | `{ML_DIR}/skills_vocab`, a saved `CountVectorizerModel`, {len(f['vocab'])} skills |")
    a("| Label | `label` = log(salary_mid); `salary_mid` (INR a year) is kept for reporting in rupees |")
    a("| Manifest | `data/docs/results/ml_feature_manifest.json`: every level, fill value and vocabulary entry |")
    a(f"| Run | Spark {run['spark']} on `{run['master']}`, application `{run['app_id']}`, {run['seconds']:.0f} s |")
    a("")

    a("## Features\n")
    a("| Feature | Kind | From | Encoding and missing values |")
    a("|---|---|---|---|")
    for name, kind, src, enc in FEATURES:
        a(f"| `{name}` | {kind} | {src} | {enc} |")
    a("")
    a(f"- **City** keeps {len(f['cities'])} cities with at least {MIN_CITY} training postings; the rest "
      "become *Other*, so a town seen twice cannot get a level of its own that the model memorises.")
    a(f"- **Title** keeps {len(f['titles'])} normalised titles with at least {MIN_TITLE} training postings. "
      f"That leaves {100 * f['unseen_title_tr']:.0f}% of training postings (and {100 * f['unseen_title']:.0f}% "
      "of test postings) under *Other*: titles are a long tail (D7). **`title_level`** recovers what the "
      "title says about pay for every posting, rare titles included, by reading the seniority words:")
    a("")
    a("  | Level | Training postings | Median salary |")
    a("  |---|---|---|")
    for lvl in [l for l, _ in TITLE_LEVELS] + ["other"]:
        if lvl in f["by_level"]:
            n, m = f["by_level"][lvl]
            a(f"  | {lvl} | {n:,} | {lakhs(m)} |")
    a("")
    a(f"- **Experience** is missing for some postings. Filling it with 0 would make them look like "
      f"fresher jobs, so it gets the training median ({f['exp_fill']:.1f} years) and `exp_missing` = 1 "
      "tells the model it was filled.")
    a(f"- **Company columns** come back from the raw file by job ID: the job board's review count (a "
      f"company-size signal, log-scaled) and rating, missing for companies without a profile "
      f"(rating filled with the training median, {f['rating_fill']:.1f}, plus `has_company_profile`).")
    a(f"- **Skills** become a binary vector: position *i* is 1 if the posting asks for skill *i*. "
      f"The vocabulary is the skills on at least {MIN_SKILL_DF} training postings, most common first and "
      "ties in name order, saved as a `CountVectorizerModel`, so the test set and later batch predictions "
      f"(D13) are encoded with the same {len(f['vocab'])} positions, and position *i* is the same skill on "
      "every run (`CountVectorizer.fit` breaks ties arbitrarily; the first D11 run found JIRA and "
      "Databricks swapping places between runs). "
      f"A training posting asks for {f['vec_density']:.1f} skills on average; "
      f"{f['no_vec']:,} ask for none and get an all-zero vector.")
    a("- **Categorical columns stay as text** in the sets. Turning them into indexes and one-hot "
      "vectors is the D12 pipeline (StringIndexer, OneHotEncoder, VectorAssembler), fitted on the "
      "training set and saved as one reusable model.\n")

    a("### Signal, on the training set\n")
    a("| Numeric feature | Correlation with log salary |")
    a("|---|---|")
    for c, r in sorted(f["corr"].items(), key=lambda kv: -abs(kv[1] or 0)):
        a(f"| `{c}` | {r:+.2f} |")
    a("")
    a("Experience dominates, as D8 found. The company columns are weak on their own, but they are "
      "cheap and the tree models in D12 can use them in combination.\n")

    a("## The split\n")
    a(f"A posting goes to the test set when `pmod(xxhash64(job_id, {SPLIT_SEED}), 100) >= {TRAIN_PCT}`. "
      "The hash depends only on the job ID, so a posting is in the same set on every run, on any "
      "cluster, however Spark partitions the data. `randomSplit([0.8, 0.2], seed=42)` does not "
      "guarantee that: it draws a random number per row within each partition, so the same seed "
      "gives a different split when the partitioning changes. Measured on these postings:\n")
    a("| Split method | Postings that change sets between 3 and 11 partitions |")
    a("|---|---|")
    a(f"| `randomSplit(seed=42)` | {f['random_moved']:,} |")
    a(f"| hash of `job_id` | {f['hash_moved']} |")
    a("")
    a("A stable split matters because D12 tunes models and D13 compares them: if the test set moved "
      "between runs, a better score could just be an easier test set.\n")
    a("| | Training set | Test set |")
    a("|---|---|---|")
    a(f"| Postings | {f['n_train']:,} | {f['n_test']:,} |")
    a(f"| Median salary | {lakhs(f['ptr']['median'])} | {lakhs(f['pte']['median'])} |")
    a(f"| Mean experience (years) | {f['ptr']['exp']:.2f} | {f['pte']['exp']:.2f} |")
    a(f"| Mean skills per posting | {f['ptr']['skills']:.2f} | {f['pte']['skills']:.2f} |")
    a(f"| With a company profile | {100 * f['ptr']['profile']:.1f}% | {100 * f['pte']['profile']:.1f}% |")
    a("")
    a("### Near-twins across the split\n")
    a(f"{f['twins']:,} test postings ({100 * f['twins'] / max(f['n_test'], 1):.1f}%) have a twin in the "
      "training set: the same company, the same title, the same pay, usually one vacancy advertised in "
      "several cities (D4 keeps those, since the city differs). The model sees the answer for these "
      "in training, which flatters the test score a little. Splitting by company instead removes them "
      f"by construction ({100 * f['twins_co_rate']:.1f}% left: no company is on both sides), but then the "
      "test set measures something else, pay at employers the model has never seen. The job-ID split "
      "answers the question the dashboard asks (what does a posting like this pay?); D13 can report "
      "the score both ways to show how much the twins matter.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit src/ml_features.py")
    a(f"hdfs dfs -du -s -h {ML_DIR}/*")
    a("```\n")
    a("## Hand-off\n")
    a(f"- **Preethi (model):** `data/samples/ml_features_sample.csv` is a {SAMPLE_TRAIN + SAMPLE_TEST}-row "
      f"sample ({SAMPLE_TRAIN} train, {SAMPLE_TEST} test, skills joined with `|`) to build against before "
      f"the full sets. The full sets are `{ML_DIR}/train` and `/test`; reading them instead of calling "
      "`randomSplit` in `train_salary.py` gives every model the same, stable test set. Her script fills "
      "missing experience with 0; the sets fill it with the training median and flag it.")
    a("- **D12 (Pragna):** the Spark ML pipeline (StringIndexer, OneHotEncoder, VectorAssembler) over these "
      "columns, fitted on the training set and saved.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
