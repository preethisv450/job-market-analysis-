"""
D4-D5 — PySpark cleaning job: raw CSV in HDFS -> cleaned Parquet for Hive.

D4 (`clean()`): trim text and null out placeholders, drop untitled rows,
remove identical rows and re-posts, make job_id unique, apply the D4 salary
and experience parsing rules, standardise titles, cities and companies.
D5 (`main()`): canonical skills from the skills dictionary, write Parquet.

It is the single place where raw text becomes numbers, so Hive, the MLlib
model and the dashboard all agree on what a row means. `src/clean_audit.py`
runs the same `clean()` and checks every step (D4 evidence).

Local test:
    spark-submit --master "local[*]" src/clean_jobs_spark.py \
        --input data/raw/jobs.csv --output out/jobs_clean --local

On the cluster (source cluster/env.sh first), from the original file D2
landed in HDFS, which keeps titles with line breaks intact:
    spark-submit --py-files src/parse_rules.py,src/skills.py,src/config.py \
        src/clean_jobs_spark.py \
        --input hdfs:///data/jobmarket/landing/jobs.csv \
        --output hdfs:///user/hive/warehouse/jobs_clean

--py-files matters: without it the executors cannot import parse_rules and the
job dies with ModuleNotFoundError on the first task.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from config import C, resolve_columns
from parse_rules import parse_salary, parse_experience, experience_band
from skills import extract_skills

# ---------------------------------------------------------------------------
# UDF return schemas. Declared once so Spark does not have to infer them.
# ---------------------------------------------------------------------------

SALARY_SCHEMA = T.StructType([
    T.StructField("salary_min", T.DoubleType()),
    T.StructField("salary_max", T.DoubleType()),
    T.StructField("salary_mid", T.DoubleType()),
    T.StructField("salary_flag", T.StringType()),
])

EXP_SCHEMA = T.StructType([
    T.StructField("exp_min", T.DoubleType()),
    T.StructField("exp_max", T.DoubleType()),
    T.StructField("exp_mid", T.DoubleType()),
    T.StructField("exp_flag", T.StringType()),
])


@F.udf(returnType=SALARY_SCHEMA)
def salary_udf(raw):
    p = parse_salary(raw)
    return (p.salary_min, p.salary_max, p.salary_mid, p.salary_flag)


@F.udf(returnType=EXP_SCHEMA)
def experience_udf(raw):
    p = parse_experience(raw)
    return (p.exp_min, p.exp_max, p.exp_mid, p.exp_flag)


@F.udf(returnType=T.ArrayType(T.StringType()))
def skills_udf(raw):
    return extract_skills(raw)


@F.udf(returnType=T.StringType())
def band_udf(exp_mid):
    return experience_band(exp_mid)


# ---------------------------------------------------------------------------
# Title normalisation. "SR. SOFTWARE ENGINEER-II" and "Senior Software
# Engineer II" must land in the same bucket or the D7 salary-by-role query
# produces one row per typo.
# ---------------------------------------------------------------------------

# The optional dot sits AFTER the word boundary. With `\bsr\.?\b` the regex
# cannot end on "." before a space (no boundary there), so it backtracks, matches
# "sr" alone and leaves "Senior. Software Engineer" (D4 audit found 45 such rows).
TITLE_REPLACEMENTS = [
    (r"\bsr\b\.?", "senior"),
    (r"\bjr\b\.?", "junior"),
    (r"\bassoc\b\.?", "associate"),
    (r"\bmgr\b\.?", "manager"),
    (r"\bdev\b", "developer"),
    (r"\bengg?\b\.?", "engineer"),
    (r"\bi{2,3}\b", ""),       # trailing II / III level markers
    (r"[-_/]+", " "),
    (r"[^a-z0-9+#. ]+", " "),
    # Dots are kept inside tokens (".net", "vue.js", "4.3 lpa", "b.tech") but a
    # dot before a space or the end is sentence punctuation: "Key Accounts Manager."
    (r"\.+(?=\s|$)", ""),
    (r"\s+", " "),
]


def normalise_title(col):
    out = F.lower(F.trim(col))
    for pattern, replacement in TITLE_REPLACEMENTS:
        out = F.regexp_replace(out, pattern, replacement)
    return F.initcap(F.trim(out))


def first_city(col):
    """'Bengaluru, Hyderabad' -> 'Bengaluru'. Postings list the primary city first."""
    col = F.regexp_replace(col, r"(?i)^\s*(hybrid|remote|work from home|wfh)\s*-\s*", "")
    city = F.trim(F.split(col, r"[,/(]")[0])
    city = F.regexp_replace(city, r"\s+", " ")
    # Common aliases so the city breakdown does not split one city in two.
    city = F.initcap(city)
    return (
        F.when(city.isin("Bangalore", "Bengaluru", "Bangalore City"), F.lit("Bengaluru"))
        .when(city.isin("Delhi", "New Delhi", "Delhi Ncr", "Ncr"), F.lit("Delhi NCR"))
        .when(city.isin("Gurugram", "Gurgaon"), F.lit("Gurgaon"))
        .when(city.isin("Bombay", "Mumbai", "Mumbai Suburban", "Mumbai City"), F.lit("Mumbai"))
        .when(city.isin("Madras", "Chennai"), F.lit("Chennai"))
        .when(city.isin("Calcutta", "Kolkata"), F.lit("Kolkata"))
        .when(city.isin("Trivandrum", "Thiruvananthapuram"), F.lit("Thiruvananthapuram"))
        .when(city == "", F.lit(None))
        .otherwise(city)
    )


# ---------------------------------------------------------------------------
# D4 cleaning helpers.
# ---------------------------------------------------------------------------

# Values that mean "nothing here" but are not empty. The dataset has company
# names "NA" (4 rows) and "." (2 rows); left alone they become real companies.
PLACEHOLDERS = ["", "NA", "N/A", "NULL", "NONE", "NIL", "-", "."]


def blank_to_null(col):
    """Trim, and turn blanks and placeholder text into a real NULL."""
    trimmed = F.trim(col)
    return F.when(trimmed.isNull() | F.upper(trimmed).isin(*PLACEHOLDERS), F.lit(None)).otherwise(trimmed)


def match_key(col):
    """Case- and whitespace-insensitive form of a text column, for duplicate matching."""
    return F.coalesce(F.lower(F.regexp_replace(F.trim(col), r"\s+", " ")), F.lit(""))


# Columns that identify one vacancy. Two rows that agree on all of these are
# the same job re-posted, even if the job board gave them different IDs.
REPOST_KEY = ["job_title", "company", "location", "experience_raw", "salary_raw"]


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """The raw CSV exactly as D3 reads it: quoted fields may span lines."""
    return (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .csv(path)
    )


def ship_helpers(spark: SparkSession) -> None:
    """
    Ship the helper modules to the executors. Without this the UDFs fail with
    ModuleNotFoundError on the first task, because the executor JVMs start a
    fresh Python process that has never seen this repo. Doing it here means
    the job works whether or not you remembered --py-files.
    """
    import os as _os

    _here = _os.path.dirname(_os.path.abspath(__file__))
    # clean_jobs_spark.py itself too: when clean_audit.py imports clean(), the
    # UDFs are pickled by module name and the executors must be able to import it.
    for _module in ("config.py", "parse_rules.py", "skills.py", "clean_jobs_spark.py"):
        _path = _os.path.join(_here, _module)
        if _os.path.exists(_path):
            try:
                spark.sparkContext.addPyFile(_path)
            except Exception as exc:  # already shipped via --py-files
                print(f"note: addPyFile({_module}) skipped - {exc}")


def clean(raw: DataFrame) -> tuple[DataFrame, dict]:
    """
    D4: raw postings -> one clean row per vacancy. Returns the cleaned
    DataFrame (not yet written anywhere) and the row counts after each step.

    Cache `raw` before calling: the step counts each re-read it.
    """
    cols = resolve_columns(raw.columns)
    missing = [k for k in (C.TITLE, C.SKILLS_RAW) if k not in cols]
    if missing:
        raise SystemExit(
            f"Dataset lacks required column(s) {missing}. Found: {raw.columns}. "
            "Add the header to COLUMN_ALIASES in src/config.py."
        )

    stats = {"rows_in": raw.count()}

    def col_or_null(key):
        return F.col(f"`{cols[key]}`") if key in cols else F.lit(None).cast("string")

    # ---- Step 0: trim text; placeholders and blanks become NULL ----
    df = raw.select(
        F.trim(col_or_null(C.JOB_ID)).alias("job_id_src"),
        blank_to_null(col_or_null(C.TITLE)).alias("job_title"),
        blank_to_null(col_or_null(C.COMPANY)).alias("company"),
        blank_to_null(col_or_null(C.LOCATION)).alias("location"),
        blank_to_null(col_or_null(C.INDUSTRY)).alias("industry"),
        blank_to_null(col_or_null(C.FUNCTIONAL_AREA)).alias("functional_area"),
        blank_to_null(col_or_null(C.ROLE_CATEGORY)).alias("role_category"),
        col_or_null(C.POSTED_DATE).alias("posted_raw"),
        blank_to_null(col_or_null(C.SALARY_RAW)).alias("salary_raw"),
        blank_to_null(col_or_null(C.EXPERIENCE_RAW)).alias("experience_raw"),
        blank_to_null(col_or_null(C.SKILLS_RAW)).alias("skills_raw"),
    )

    # ---- Step 1: drop rows with no title, they carry no analytic value ----
    df = df.filter(F.col("job_title").isNotNull())
    stats["after_title"] = df.count()

    # ---- Step 2: de-duplicate ----
    # Byte-identical rows first, then genuine re-posts of the same vacancy.
    # Re-posts are matched ignoring case and spacing: "SENIOR SOFTWARE ENGINEER"
    # and "Senior Software Engineer" at the same company, city and pay are one
    # job (80 rows in this dataset that an exact-text match misses). The row
    # with the smallest source ID is kept, so every run keeps the same one.
    df = df.dropDuplicates()
    stats["after_exact"] = df.count()
    keys = [match_key(F.col(c)).alias(f"_k_{c}") for c in REPOST_KEY]
    first = Window.partitionBy(*[f"_k_{c}" for c in REPOST_KEY]).orderBy(
        F.col("job_id_src").asc_nulls_last(), *[F.col(c).asc_nulls_last() for c in REPOST_KEY])
    df = (df.select("*", *keys)
            .withColumn("_rn", F.row_number().over(first))
            .filter("_rn = 1")
            .drop("_rn", *[f"_k_{c}" for c in REPOST_KEY]))
    stats["after_repost"] = df.count()

    # ---- Step 3: stable key, unique per row ----
    df = df.withColumn(
        "job_id",
        F.when(F.col("job_id_src").isNotNull() & (F.col("job_id_src") != ""), F.col("job_id_src"))
        .otherwise(F.sha2(F.concat_ws("||",
                                      F.coalesce(F.col("job_title"), F.lit("")),
                                      F.coalesce(F.col("company"), F.lit("")),
                                      F.coalesce(F.col("location"), F.lit("")),
                                      F.coalesce(F.col("salary_raw"), F.lit(""))), 256)),
    ).drop("job_id_src")
    # A few source IDs label two slightly different rows (an edited re-post).
    # MongoDB and every join downstream need one row per ID: keep the first.
    by_id = Window.partitionBy("job_id").orderBy(*[F.col(c).asc_nulls_last() for c in REPOST_KEY])
    df = (df.withColumn("_rn", F.row_number().over(by_id))
            .filter("_rn = 1").drop("_rn"))
    stats["after_id"] = df.count()

    # ---- Step 4: apply the D4 parsing rules ----
    df = (
        df.withColumn("sal", salary_udf(F.col("salary_raw")))
          .withColumn("exp", experience_udf(F.col("experience_raw")))
          .select(
              "*",
              F.col("sal.salary_min").alias("salary_min"),
              F.col("sal.salary_max").alias("salary_max"),
              F.col("sal.salary_mid").alias("salary_mid"),
              F.col("sal.salary_flag").alias("salary_flag"),
              F.col("exp.exp_min").alias("exp_min"),
              F.col("exp.exp_max").alias("exp_max"),
              F.col("exp.exp_mid").alias("exp_mid"),
              F.col("exp.exp_flag").alias("exp_flag"),
          )
          .drop("sal", "exp")
    )
    df = df.withColumn("exp_band", band_udf(F.col("exp_mid")))

    # ---- Step 5: canonical skills ----
    df = (
        df.withColumn("skills", skills_udf(F.col("skills_raw")))
          .withColumn("skill_count", F.size(F.col("skills")))
    )

    # ---- Step 6: tidy text columns and dates ----
    df = (
        df.withColumn("job_title_norm", normalise_title(F.col("job_title")))
          .withColumn("city", first_city(F.col("location")))
          .withColumn("company", F.initcap(F.col("company")))
          .withColumn(
              "posted_date",
              F.coalesce(
                  F.to_date(F.col("posted_raw")),
                  F.to_date(F.col("posted_raw"), "dd-MM-yyyy"),
                  F.to_date(F.col("posted_raw"), "MM/dd/yyyy"),
                  F.to_date(F.substring(F.col("posted_raw"), 1, 10)),
              ),
          )
          .drop("posted_raw")
    )

    final = df.select(
        "job_id", "job_title", "job_title_norm", "company", "location", "city",
        "industry", "functional_area", "role_category", "posted_date",
        "salary_raw", "salary_min", "salary_max", "salary_mid", "salary_flag",
        "experience_raw", "exp_min", "exp_max", "exp_mid", "exp_flag", "exp_band",
        "skills", "skill_count",
    )
    return final, stats


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="raw CSV path or HDFS dir")
    ap.add_argument("--output", required=True, help="Parquet output dir")
    ap.add_argument("--local", action="store_true", help="run with a local master")
    ap.add_argument("--partitions", type=int, default=8, help="output file count")
    args = ap.parse_args()

    builder = SparkSession.builder.appName("JobMarket-Clean-D5")
    if args.local:
        builder = builder.master("local[*]")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ship_helpers(spark)

    print(f"Reading {args.input}")
    raw = read_raw(spark, args.input).cache()
    final, s = clean(raw)
    print(f"Rows in: {s['rows_in']:,}")

    print(f"Writing Parquet to {args.output}")
    (final.repartition(args.partitions)
          .write.mode("overwrite")
          .parquet(args.output))

    # ---- Step 7: the numbers that go in the D5 hand-off note ----
    written = spark.read.parquet(args.output)
    rows_out = written.count()
    with_salary = written.filter(F.col("salary_mid").isNotNull()).count()
    with_skills = written.filter(F.col("skill_count") > 0).count()
    avg_skills = written.agg(F.avg("skill_count")).collect()[0][0] or 0
    cities = written.select("city").distinct().count()

    print("\n" + "=" * 62)
    print("D5 CLEANING SUMMARY")
    print("=" * 62)
    print(f"  rows read                      {s['rows_in']:,}")
    print(f"  dropped: no job title          {s['rows_in'] - s['after_title']:,}")
    print(f"  dropped: identical rows        {s['after_title'] - s['after_exact']:,}")
    print(f"  dropped: duplicate re-posts    {s['after_exact'] - s['after_repost']:,}")
    print(f"  dropped: repeated job ID       {s['after_repost'] - s['after_id']:,}")
    print(f"  rows written                   {rows_out:,}")
    print(f"  with a usable salary           {with_salary:,} ({with_salary / max(rows_out,1) * 100:.1f}%)")
    print(f"  with at least one skill        {with_skills:,} ({with_skills / max(rows_out,1) * 100:.1f}%)")
    print(f"  average skills per posting     {avg_skills:.2f}")
    print(f"  distinct cities                {cities:,}")
    print("=" * 62)
    print("\nNext: point the Hive table at this directory and run")
    print("  hive -e 'USE jobmarket; MSCK REPAIR TABLE jobs_clean; SELECT COUNT(*) FROM jobs_clean;'")

    spark.stop()


if __name__ == "__main__":
    main()
