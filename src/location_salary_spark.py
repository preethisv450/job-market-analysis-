"""
D8 — Salary mean and median by location, in Spark on YARN.

    source cluster/env.sh
    spark-submit src/location_salary_spark.py

Reads the D5 Parquet from HDFS, groups the cleaned postings by city and
computes, per city: postings, how many disclose a salary, mean, exact median,
25th and 75th percentiles, spread, and whether the sample is big enough to
rank. Writes the location salary table to:

  * /user/hive/warehouse/res_location_salary       Parquet, for a Hive external table
  * out/results/res_location_salary.csv            src/load_results.py loads it into
                                                   MongoDB as `location_salary` (D9)
  * data/docs/results/res_location_salary.csv      committed copy, like the other result tables
  * data/docs/d8-location-salary.md                the D8 report

Salaries are annual INR from src/parse_rules.py (salary_mid, the midpoint of
the advertised range). Only postings that disclose a salary count towards the
salary columns; every posting counts towards posting_count.
"""

from __future__ import annotations

import argparse
import csv
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT

HDFS_OUT = "/user/hive/warehouse/res_location_salary"
CSV_NAME = "res_location_salary.csv"
# Same floor as Preethi's findings note (src/generate_findings.py): below it, one
# outlier can put a town at the top of the pay ranking.
MIN_SALARY_SAMPLE = 200

COLUMNS = [
    "city", "posting_count", "pct_of_postings", "salary_sample_size", "pct_disclosed",
    "avg_salary", "median_salary", "median_salary_approx", "p25_salary", "p75_salary",
    "min_salary", "max_salary", "stddev_salary", "mean_to_median", "avg_experience",
    "hiring_companies", "reliable",
]


def location_salary(pq):
    """The D8 table: one row per city, sorted by posting count."""
    total = pq.count()
    sal = F.col("salary_mid")
    q = F.percentile(sal, [0.25, 0.5, 0.75])           # exact: sorts each city's salaries
    return (
        pq.filter(F.col("city").isNotNull())
          .groupBy("city")
          .agg(
              F.count(F.lit(1)).alias("posting_count"),
              F.count(sal).alias("salary_sample_size"),
              F.avg(sal).alias("avg_salary"),
              q.alias("_q"),
              # What Hive's PERCENTILE_APPROX gives, kept to show the two agree.
              F.percentile_approx(sal, 0.5).alias("median_salary_approx"),
              F.min(sal).alias("min_salary"),
              F.max(sal).alias("max_salary"),
              F.stddev(sal).alias("stddev_salary"),
              F.avg("exp_mid").alias("avg_experience"),
              F.countDistinct("company").alias("hiring_companies"),
          )
          .select(
              "city", "posting_count",
              F.round(100 * F.col("posting_count") / F.lit(total), 2).alias("pct_of_postings"),
              "salary_sample_size",
              F.round(100 * F.col("salary_sample_size") / F.col("posting_count"), 1).alias("pct_disclosed"),
              F.round("avg_salary", 0).alias("avg_salary"),
              F.round(F.col("_q")[1], 0).alias("median_salary"),
              F.round("median_salary_approx", 0).alias("median_salary_approx"),
              F.round(F.col("_q")[0], 0).alias("p25_salary"),
              F.round(F.col("_q")[2], 0).alias("p75_salary"),
              F.round("min_salary", 0).alias("min_salary"),
              F.round("max_salary", 0).alias("max_salary"),
              F.round("stddev_salary", 0).alias("stddev_salary"),
              F.round(F.col("avg_salary") / F.col("_q")[1], 2).alias("mean_to_median"),
              F.round("avg_experience", 2).alias("avg_experience"),
              "hiring_companies",
              (F.col("salary_sample_size") >= MIN_SALARY_SAMPLE).alias("reliable"),
          )
          .orderBy(F.desc("posting_count"), "city")
    )


def py_median(xs: list[float]) -> float:
    return statistics.median(xs)


def py_percentile(xs: list[float], p: float) -> float:
    """Linear interpolation between closest ranks, as Spark's exact percentile does."""
    s = sorted(xs)
    pos = p * (len(s) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--output", default=f"hdfs://{HDFS_OUT}")
    ap.add_argument("--mr-cities", default=str(OUT_DIR / "mr_city_counts.tsv"),
                    help="D7 MapReduce city counts, to cross-check posting_count")
    ap.add_argument("--doc", default=str(DOCS_DIR / "d8-location-salary.md"))
    args = ap.parse_args()

    t0 = time.time()
    spark = SparkSession.builder.appName("d8-location-salary").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    run = {"app_id": sc.applicationId, "master": sc.master, "version": spark.version}

    pq = spark.read.parquet(args.parquet).cache()
    n_clean = pq.count()
    n_city = pq.filter(F.col("city").isNotNull()).count()
    n_salary = pq.filter(F.col("salary_mid").isNotNull()).count()
    flags = {r[0]: r[1] for r in pq.groupBy("salary_flag").count().collect()}
    overall = pq.agg(F.avg("salary_mid").alias("mean"),
                     F.percentile("salary_mid", 0.5).alias("median")).first()

    table = location_salary(pq).cache()
    t_agg = time.time()
    rows = [r.asDict() for r in table.collect()]
    run["agg_seconds"] = time.time() - t_agg

    # Write the table: Parquet in HDFS, CSV for MongoDB and the repo.
    table.coalesce(1).write.mode("overwrite").parquet(args.output)
    back = spark.read.parquet(args.output)
    back_rows, back_cols = back.count(), back.columns
    csv_paths = [OUT_DIR / "results" / CSV_NAME, REPO_ROOT / "data" / "docs" / "results" / CSV_NAME]
    for path in csv_paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=COLUMNS)
            w.writeheader()
            for r in rows:
                w.writerow({k: ("" if r[k] is None else r[k]) for k in COLUMNS})

    # Independent recomputation in plain Python, from the raw (city, salary) pairs.
    by_city: dict[str, list[float]] = defaultdict(list)
    for r in pq.filter(F.col("city").isNotNull() & F.col("salary_mid").isNotNull()) \
               .select("city", "salary_mid").collect():
        by_city[r.city].append(r.salary_mid)
    spark.stop()
    run["seconds"] = time.time() - t0

    bad_stats = []
    for r in rows:
        xs = by_city.get(r["city"], [])
        if not xs:
            if r["avg_salary"] is not None or r["median_salary"] is not None:
                bad_stats.append((r["city"], "salary without samples"))
            continue
        exp = {"avg_salary": sum(xs) / len(xs), "median_salary": py_median(xs),
               "p25_salary": py_percentile(xs, 0.25), "p75_salary": py_percentile(xs, 0.75)}
        for k, v in exp.items():
            if abs(r[k] - round(v)) > 1:
                bad_stats.append((r["city"], k, r[k], round(v)))
        if r["salary_sample_size"] != len(xs):
            bad_stats.append((r["city"], "sample", r["salary_sample_size"], len(xs)))

    order_bad = [r["city"] for r in rows if r["median_salary"] is not None and not (
        r["min_salary"] <= r["p25_salary"] <= r["median_salary"] <= r["p75_salary"] <= r["max_salary"])]

    mr_path = Path(args.mr_cities)
    mr = {}
    if mr_path.exists():
        for line in mr_path.read_text(encoding="utf-8").splitlines():
            k, _, v = line.rpartition("\t")
            mr[k] = int(v)
    mr_diff = [(r["city"], r["posting_count"], mr.get(r["city"])) for r in rows
               if mr and mr.get(r["city"]) != r["posting_count"]]
    if mr:
        mr_diff += [(k, None, v) for k, v in mr.items() if k not in {r["city"] for r in rows}]

    reliable = [r for r in rows if r["reliable"]]
    approx_gap = max((abs(r["median_salary_approx"] - r["median_salary"]) / r["median_salary"]
                      for r in reliable), default=0.0)

    checks = [
        ("Every cleaned posting with a city is counted once",
         sum(r["posting_count"] for r in rows) == n_city,
         f"{sum(r['posting_count'] for r in rows):,} postings in {len(rows):,} cities; "
         f"{n_city:,} of the {n_clean:,} cleaned postings have a city"),
        ("Salary samples add up", sum(r["salary_sample_size"] for r in rows) == n_salary,
         f"{sum(r['salary_sample_size'] for r in rows):,} across cities vs {n_salary:,} postings with a salary"),
        ("Mean, median, p25, p75 match an independent Python recomputation", not bad_stats,
         f"{len(by_city):,} cities recomputed from the raw salary values, all within ₹1"
         if not bad_stats else f"{len(bad_stats)} differ, e.g. {bad_stats[:3]}"),
        ("min ≤ p25 ≤ median ≤ p75 ≤ max in every city", not order_bad,
         "holds for all cities with a salary" if not order_bad else f"broken in {order_bad[:5]}"),
        ("posting_count equals the D7 MapReduce city counts", bool(mr) and not mr_diff,
         (f"{len(rows) - len(mr_diff):,} of {len(rows):,} cities identical to {mr_path.relative_to(REPO_ROOT)}"
          if mr else f"{mr_path} not found; run D7 first")
         + (f"; differ: {mr_diff[:4]}" if mr_diff else "")),
        ("Hive's approximate median agrees with the exact one", approx_gap <= 0.02,
         f"largest gap among the {len(reliable)} reliable cities: {100 * approx_gap:.2f}%"),
        ("Table written to HDFS and readable", back_rows == len(rows) and back_cols == COLUMNS,
         f"{back_rows:,} rows, {len(back_cols)} columns in {HDFS_OUT}"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    Path(args.doc).write_text(build_doc(rows, run, n_clean, n_salary, flags, overall, checks, ok, csv_paths))
    print(f"\nD8 {'DONE' if ok else 'FAILED'}: {len(rows):,} cities, {len(reliable)} with at least "
          f"{MIN_SALARY_SAMPLE} salaries; report {args.doc}")
    return 0 if ok else 1


def lakhs(v) -> str:
    return "—" if v is None else f"₹{v / 1e5:.1f} L"


def build_doc(rows, run, n_clean, n_salary, flags, overall, checks, ok, csv_paths) -> str:
    L: list[str] = []
    a = L.append
    reliable = [r for r in rows if r["reliable"]]
    by_median = sorted(reliable, key=lambda r: -r["median_salary"])
    by_mean = sorted(reliable, key=lambda r: -r["avg_salary"])
    mean_rank = {r["city"]: i for i, r in enumerate(by_mean, 1)}
    covered = sum(r["salary_sample_size"] for r in reliable)

    a("# D8 — Salary mean and median by location (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/location_salary_spark.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("Spark groups the cleaned postings by city and computes the salary mean, exact median and "
      "quartiles for each. The result is the **location salary table**, written to HDFS for Hive and "
      "to CSV for the MongoDB load (D9).\n")

    a("## The run\n")
    a("| | |")
    a("|---|---|")
    a(f"| Spark | {run['version']} on `{run['master']}`, application `{run['app_id']}` |")
    a(f"| Input | D5 Parquet `{HDFS_CLEAN_DIR}`, {n_clean:,} cleaned postings |")
    a(f"| Postings that disclose a salary | {n_salary:,} ({100 * n_salary / n_clean:.1f}%) |")
    a("| Salary flags | " + ", ".join(f"{k} {v:,}" for k, v in sorted(flags.items(), key=lambda kv: -kv[1])) + " |")
    a(f"| Output | {len(rows):,} cities → `{HDFS_OUT}` (Parquet), `{csv_paths[0].relative_to(REPO_ROOT)}` |")
    a(f"| Time | {run['seconds']:.0f} s in total, {run['agg_seconds']:.1f} s for the grouping itself |")
    a("")
    a("```python")
    a("pq.filter(city IS NOT NULL).groupBy(\"city\").agg(")
    a("    count(*),  count(salary_mid),  avg(salary_mid),")
    a("    percentile(salary_mid, [0.25, 0.5, 0.75]),   # exact")
    a("    percentile_approx(salary_mid, 0.5),          # what Hive's PERCENTILE_APPROX gives")
    a("    min, max, stddev, avg(exp_mid), countDistinct(company))")
    a("```\n")
    a("**Exact median.** `percentile` sorts every city's salaries, so it needs all of a city's values "
      "in one task: a wider shuffle than `avg`, which only moves a running (sum, count) per partition. "
      f"At {n_salary:,} salaries that costs nothing, and the exact value can be checked against a plain "
      "Python median, which check 3 does. `percentile_approx` (the Hive query's function) keeps a "
      "compact summary instead and always returns one of the actual salaries, where the exact median "
      "of an even-sized sample is the average of the middle two. Check 6 shows how close it gets.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Mean or median?\n")
    a(f"Across India the mean advertised salary is **{lakhs(overall['mean'])}** but the median is "
      f"**{lakhs(overall['median'])}**: the mean is {overall['mean'] / overall['median']:.1f}× the median. "
      "Pay is right-skewed. A minority of senior and specialist roles advertise very high ranges and pull "
      "the mean up, while the typical posting sits near the median. **The median is the figure to quote "
      "for \"what a job in this city pays\"**; the mean is kept because the gap between them is itself "
      "a finding (column `mean_to_median`).\n")

    a("## Location salary table\n")
    a(f"Cities with at least {MIN_SALARY_SAMPLE} salary-disclosing postings (`reliable = true`), "
      f"ranked by median: {len(reliable)} of {len(rows):,} cities, holding {covered:,} of the "
      f"{n_salary:,} disclosed salaries ({100 * covered / max(n_salary, 1):.0f}%). The full table, "
      "every city, is in the CSV.\n")
    a("| Rank | City | Postings | Disclose salary | Median | Mean | Mean ÷ median | 25th–75th percentile | Rank by mean |")
    a("|---|---|---|---|---|---|---|---|---|")
    for i, r in enumerate(by_median, 1):
        a(f"| {i} | {r['city']} | {r['posting_count']:,} | {r['salary_sample_size']:,} ({r['pct_disclosed']:.0f}%) | "
          f"**{lakhs(r['median_salary'])}** | {lakhs(r['avg_salary'])} | {r['mean_to_median']:.2f} | "
          f"{lakhs(r['p25_salary'])} – {lakhs(r['p75_salary'])} | {mean_rank[r['city']]} |")
    a("")
    moved = [r["city"] for i, r in enumerate(by_median, 1) if mean_rank[r["city"]] != i]
    if moved:
        a(f"**Ranking by mean instead of median reorders {len(moved)} of {len(reliable)} cities.** "
          "Where the rank by mean is higher than the rank by median, a few high-paying postings are "
          "lifting the city's average above what its typical posting pays.\n")
    low = sorted(reliable, key=lambda r: r["pct_disclosed"])[:3]
    high = sorted(reliable, key=lambda r: -r["pct_disclosed"])[:3]
    a("**Disclosure differs by city.** Only "
      f"{100 * n_salary / n_clean:.0f}% of postings state a salary, and the rate ranges from "
      + ", ".join(f"{r['city']} {r['pct_disclosed']:.0f}%" for r in low) + " to "
      + ", ".join(f"{r['city']} {r['pct_disclosed']:.0f}%" for r in high)
      + ". Every salary figure describes the postings that disclose one, which may not pay like those "
        "that do not. The report should say so once.\n")
    if any(r["city"] == "Remote" for r in rows):
        rem = next(r for r in rows if r["city"] == "Remote")
        a(f"**Remote** (not a city, see D7) has {rem['posting_count']:,} postings and "
          f"{rem['salary_sample_size']:,} disclosed salaries, median {lakhs(rem['median_salary'])}.\n")

    small = [r for r in rows if not r["reliable"] and r["salary_sample_size"] > 0]
    if small:
        top_small = max(small, key=lambda r: r["avg_salary"])
        a("## Why the sample-size floor\n")
        a(f"{len(small):,} cities have some disclosed salaries but fewer than {MIN_SALARY_SAMPLE}. Ranked "
          f"without the floor, the top city by mean would be **{top_small['city']}** at "
          f"{lakhs(top_small['avg_salary'])} from {top_small['salary_sample_size']} "
          f"posting{'s' if top_small['salary_sample_size'] != 1 else ''}. The rows stay in the table, "
          "flagged `reliable = false`, so the dashboard can show them with a warning or filter them out.\n")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit src/location_salary_spark.py")
    a(f"hdfs dfs -ls {HDFS_OUT}")
    a(f"column -s, -t < {csv_paths[0].relative_to(REPO_ROOT)} | head")
    a("```\n")
    a("## Hand-off\n")
    a(f"- **D9 (MongoDB):** `src/load_results.py` loads every CSV in `out/results/`, so this table "
      "becomes the collection **`location_salary`**, one document per city.")
    a("- **Nishanth (dashboard):** chart `median_salary` and filter on `reliable`. The column names "
      "match Preethi's `city_demand` (`posting_count`, `avg_salary`, `median_salary`, "
      "`salary_sample_size`, `avg_experience`, `hiring_companies`), so the existing city chart can "
      "read either collection.")
    a("- **Preethi (Hive):** the Parquet is ready for an external table:")
    a("")
    a("```sql")
    a("CREATE EXTERNAL TABLE IF NOT EXISTS res_location_salary (")
    a("  city STRING, posting_count BIGINT, pct_of_postings DOUBLE, salary_sample_size BIGINT,")
    a("  pct_disclosed DOUBLE, avg_salary DOUBLE, median_salary DOUBLE, median_salary_approx DOUBLE,")
    a("  p25_salary DOUBLE, p75_salary DOUBLE, min_salary DOUBLE, max_salary DOUBLE, stddev_salary DOUBLE,")
    a("  mean_to_median DOUBLE, avg_experience DOUBLE, hiring_companies BIGINT, reliable BOOLEAN)")
    a(f"STORED AS PARQUET LOCATION '{HDFS_OUT}';")
    a("```")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
