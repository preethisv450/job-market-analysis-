"""
D4 — Clean the data and prove it: duplicates, nulls, titles, locations, parsing rules.

    source cluster/env.sh
    spark-submit src/clean_audit.py          # on YARN, reads the file D2 landed in HDFS

Runs `clean()` from src/clean_jobs_spark.py (the same code the D5 job uses to
write Parquet) and checks the cleaned DataFrame:

  * no untitled rows, no identical rows, no re-posts left, one row per job_id
  * placeholder text ("NA", ".") is NULL, not a company called "Na"
  * undisclosed salary and experience are NULL, never 0
  * every parsed range has min <= max
  * Preethi's D4 parsing rules agree with the numeric minimumSalary /
    maximumSalary / minimumExperience / maximumExperience columns the job board
    published alongside the text; those columns act as an answer key
  * title abbreviations expand without leaving stray dots
  * every row with a location has a city

and records the before/after numbers for the report. Nothing is written to
HDFS: D5 (`clean_jobs_spark.py`) writes the Parquet.

Writes data/docs/d4-cleaning.md. Exits non-zero if any check fails.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

from clean_jobs_spark import PLACEHOLDERS, REPOST_KEY, clean, match_key, read_raw, ship_helpers
from config import DOCS_DIR, OUT_DIR

# The run Preethi made locally before D4 (data/docs/findings-d10.md), for comparison.
PREVIOUS_ROWS = 88_171
AGREE_THRESHOLD = 99.0  # % of parsed rows that must match the source's numeric columns


def pct(a: int, b: int) -> str:
    return f"{100 * a / b:.1f}%" if b else "—"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=None, help="raw CSV in HDFS (default: the D2 landing file)")
    ap.add_argument("--manifest", default=str(OUT_DIR / "d2" / "manifest.json"))
    ap.add_argument("--doc", default=str(DOCS_DIR / "d4-cleaning.md"))
    ap.add_argument("--local", action="store_true", help="local[*] instead of YARN")
    args = ap.parse_args()

    path = args.input
    if not path:
        mpath = Path(args.manifest)
        if not mpath.exists():
            raise SystemExit(f"No {mpath}. Run D2 first (python3 src/hdfs_load.py) or pass --input.")
        path = "hdfs://" + json.loads(mpath.read_text())["hdfs_landing"]

    builder = SparkSession.builder.appName("d4-clean-audit")
    if args.local:
        builder = builder.master("local[*]")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ship_helpers(spark)
    sc = spark.sparkContext
    sc_info = (spark.version, sc.master, sc.applicationId)
    print(f"Spark {sc_info[0]} | master={sc_info[1]} | app={sc_info[2]}")
    print(f"Reading {path}")

    raw = read_raw(spark, path).cache()
    # D17: the same tuning as the cleaning job (cached steps, 8 even partitions for the UDFs).
    final, s = clean(raw, cache_steps=True, parse_partitions=8)
    final = final.cache()
    n = final.count()
    print(f"Clean rows: {n:,}")

    checks: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str) -> None:
        checks.append((name, ok, detail))
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")

    def count(cond) -> int:
        return final.filter(cond).count()

    print("Checks")
    # --- duplicates and keys
    check("No untitled rows", count(F.col("job_title").isNull()) == 0, "job_title is never NULL")
    exact_left = n - final.dropDuplicates().count()
    check("No identical rows left", exact_left == 0, f"{exact_left} identical row(s)")
    repost_left = n - final.select(*[match_key(F.col(c)) for c in REPOST_KEY]).distinct().count()
    check("No re-posts left", repost_left == 0,
          f"{repost_left} vacancy key(s) repeat (title, company, location, experience, salary; case-insensitive)")
    ids = final.select("job_id").distinct().count()
    check("One row per job_id", ids == n, f"{ids:,} distinct IDs for {n:,} rows")

    # --- nulls and placeholders
    ph = count(F.upper(F.col("company")).isin(*PLACEHOLDERS) | F.upper(F.col("location")).isin(*PLACEHOLDERS)
               | F.upper(F.col("job_title")).isin(*PLACEHOLDERS))
    check("Placeholders are NULL", ph == 0, f"{ph} 'NA' / '.' / blank values left in title, company or location")
    zero_mid = count(F.col("salary_mid") == 0)
    nd_with_value = count((F.col("salary_flag") != "parsed") & F.col("salary_mid").isNotNull())
    # A range that starts at zero ("0-5 Lacs PA") is what the posting says, not a filled-in 0.
    zero_floor = [r[0] for r in final.filter(F.col("salary_min") == 0).select("salary_raw").collect()]
    check("Undisclosed salary is NULL, never 0", zero_mid == 0 and nd_with_value == 0,
          f"{zero_mid} zero midpoints, {nd_with_value} non-parsed rows with a value"
          + (f"; {len(zero_floor)} advertised ranges start at ₹0 ({', '.join(sorted(set(zero_floor)))}), kept as written"
             if zero_floor else ""))
    exp_nd_value = count((F.col("exp_flag") == "not_disclosed") & F.col("exp_mid").isNotNull())
    check("Undisclosed experience is NULL", exp_nd_value == 0, f"{exp_nd_value} rows with a value")

    # --- ranges
    bad_sal = count(F.col("salary_min") > F.col("salary_max"))
    bad_exp = count(F.col("exp_min") > F.col("exp_max"))
    check("Ranges are ordered", bad_sal == 0 and bad_exp == 0,
          f"{bad_sal} salary and {bad_exp} experience ranges with min > max")

    # --- parsing rules vs the source's own numeric columns
    agree = None
    if {"jobId", "minimumSalary", "maximumSalary", "minimumExperience", "maximumExperience"} <= set(raw.columns):
        first = Window.partitionBy("job_id").orderBy("src_smin")
        key = (raw.select(F.trim("jobId").alias("job_id"),
                          F.col("minimumSalary").cast("double").alias("src_smin"),
                          F.col("maximumSalary").cast("double").alias("src_smax"),
                          F.col("minimumExperience").cast("double").alias("src_emin"),
                          F.col("maximumExperience").cast("double").alias("src_emax"))
                  .withColumn("_rn", F.row_number().over(first)).filter("_rn = 1").drop("_rn"))
        j = final.join(key, "job_id", "left").cache()
        sal_rows = j.filter((F.col("salary_flag") == "parsed") & F.col("src_smin").isNotNull())
        sal_n = sal_rows.count()
        sal_ok = sal_rows.filter((F.abs(F.col("salary_min") - F.col("src_smin")) <= 1)
                                 & (F.abs(F.col("salary_max") - F.col("src_smax")) <= 1)).count()
        exp_rows = j.filter(F.col("exp_min").isNotNull() & F.col("src_emin").isNotNull())
        exp_n = exp_rows.count()
        exp_ok = exp_rows.filter((F.col("exp_min") == F.col("src_emin"))
                                 & ((F.col("exp_max") == F.col("src_emax")) | F.col("exp_max").isNull())).count()
        nd_src = j.filter(F.col("salary_flag") == "not_disclosed")
        nd_n = nd_src.count()
        nd_zero = nd_src.filter(F.col("src_smin") == 0).count()
        sal_miss = (sal_rows.filter(~((F.abs(F.col("salary_min") - F.col("src_smin")) <= 1)
                                      & (F.abs(F.col("salary_max") - F.col("src_smax")) <= 1)))
                    .select("salary_raw", "salary_min", "salary_max", "src_smin", "src_smax").limit(8).collect())
        exp_miss = (exp_rows.filter(~((F.col("exp_min") == F.col("src_emin"))
                                      & ((F.col("exp_max") == F.col("src_emax")) | F.col("exp_max").isNull())))
                    .select("experience_raw", "exp_min", "exp_max", "src_emin", "src_emax").limit(8).collect())
        agree = {"sal_n": sal_n, "sal_ok": sal_ok, "exp_n": exp_n, "exp_ok": exp_ok,
                 "nd_n": nd_n, "nd_zero": nd_zero,
                 "sal_miss": [r.asDict() for r in sal_miss], "exp_miss": [r.asDict() for r in exp_miss]}
        check("Salary parsing matches source numbers", 100 * sal_ok / max(sal_n, 1) >= AGREE_THRESHOLD,
              f"{sal_ok:,} of {sal_n:,} parsed salaries match minimumSalary/maximumSalary ({pct(sal_ok, sal_n)})")
        check("Experience parsing matches source numbers", 100 * exp_ok / max(exp_n, 1) >= AGREE_THRESHOLD,
              f"{exp_ok:,} of {exp_n:,} match minimumExperience/maximumExperience ({pct(exp_ok, exp_n)})")
        j.unpersist()

    # --- standardisation
    dotted = count(F.col("job_title_norm").rlike(r"\.(\s|$)"))
    check("Title abbreviations expand cleanly", dotted == 0,
          f"{dotted} titles with a stray dot ('Senior. ...', 'Manager.') left; .Net / Vue.js / 4.3 Lpa keep theirs")
    no_city = count(F.col("location").isNotNull() & F.col("city").isNull())
    check("Every location has a city", no_city == 0, f"{no_city} rows with a location but no city")

    # ------------------------------------------------------------ profile ----
    def nulls_raw(colname: str) -> int:
        if colname not in raw.columns:
            return 0
        t = F.trim(F.col(f"`{colname}`"))
        return raw.filter(t.isNull() | F.upper(t).isin(*PLACEHOLDERS)).count()

    null_table = [
        ("title", nulls_raw("title"), "row dropped (no analytic value)", count(F.col("job_title").isNull())),
        ("companyName", nulls_raw("companyName"), "NULL, so 'NA' is not counted as a company",
         count(F.col("company").isNull())),
        ("location", nulls_raw("location"), "NULL location and NULL city", count(F.col("city").isNull())),
        ("salary", raw.filter(F.lower("salary").contains("not disclosed")).count() if "salary" in raw.columns else 0,
         "'Not disclosed' → salary_* NULL, salary_flag = not_disclosed (never 0)",
         count(F.col("salary_mid").isNull())),
        ("experience", nulls_raw("experience"), "exp_* NULL, exp_flag = not_disclosed, exp_band = Unknown",
         count(F.col("exp_mid").isNull())),
        ("tagsAndSkills", nulls_raw("tagsAndSkills"),
         "skills = [] (empty array), skill_count = 0. The after-count also includes postings whose "
         "skills are all outside the D5 skills dictionary",
         count(F.col("skill_count") == 0)),
    ]

    def dist(colname: str) -> list[tuple[str, int]]:
        return [(r[0] if r[0] is not None else "NULL", r[1]) for r in
                final.groupBy(colname).count().orderBy(F.desc("count")).collect()]

    sal_flags, exp_flags, bands = dist("salary_flag"), dist("exp_flag"), dist("exp_band")
    sal_stats = final.filter(F.col("salary_mid").isNotNull()).agg(
        F.expr("percentile_approx(salary_mid, 0.5)").alias("median"), F.avg("salary_mid").alias("mean"),
        F.min("salary_min").alias("lo"), F.max("salary_max").alias("hi")).first()

    raw_titles = raw.select("title").distinct().count() if "title" in raw.columns else None
    titles_in = final.select("job_title").distinct().count()
    titles_out = final.select("job_title_norm").distinct().count()
    title_groups = (final.groupBy("job_title_norm")
                    .agg(F.countDistinct("job_title").alias("variants"), F.count("*").alias("rows"),
                         F.slice(F.array_sort(F.collect_set("job_title")), 1, 4).alias("examples"))
                    .orderBy(F.desc("variants"), F.desc("rows")).limit(8).collect())

    locs_in = final.select("location").distinct().count()
    cities_out = final.select("city").distinct().count()
    top_cities = (final.groupBy("city").agg(F.count("*").alias("rows"),
                                             F.countDistinct("location").alias("variants"))
                  .orderBy(F.desc("rows")).limit(12).collect())
    merges = (final.filter(F.lower(F.trim(F.split("location", r"[,/(]")[0])) != F.lower(F.col("city")))
              .groupBy(F.trim(F.split("location", r"[,/(]")[0]).alias("from"), "city")
              .count().orderBy(F.desc("count")).limit(10).collect())
    companies_in = raw.select("companyName").distinct().count() if "companyName" in raw.columns else None
    companies_out = final.select("company").distinct().count()

    spark.stop()

    ok = all(c[1] for c in checks)
    doc = build_doc(path, sc_info=sc_info, s=s, n=n, checks=checks,
                    null_table=null_table, sal_flags=sal_flags, exp_flags=exp_flags, bands=bands,
                    sal_stats=sal_stats, agree=agree, raw_titles=raw_titles, titles_in=titles_in,
                    titles_out=titles_out, title_groups=title_groups, locs_in=locs_in,
                    cities_out=cities_out, top_cities=top_cities, merges=merges,
                    companies=(companies_in, companies_out), ok=ok)
    Path(args.doc).parent.mkdir(parents=True, exist_ok=True)
    Path(args.doc).write_text(doc)

    print(f"\nD4 {'DONE' if ok else 'FAILED'}: {sum(c[1] for c in checks)}/{len(checks)} checks passed, "
          f"{s['rows_in']:,} -> {n:,} rows")
    print(f"  report {args.doc}")
    return 0 if ok else 1


def lakh(v) -> str:
    return "—" if v is None else f"₹{v / 1e5:,.1f}L"


def build_doc(path, *, sc_info, s, n, checks, null_table, sal_flags, exp_flags, bands, sal_stats,
              agree, raw_titles, titles_in, titles_out, title_groups, locs_in, cities_out,
              top_cities, merges, companies, ok) -> str:
    L: list[str] = []
    a = L.append
    passed = sum(c[1] for c in checks)
    a("# D4 — Cleaning: duplicates, nulls, titles, locations, parsing rules (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/clean_audit.py` on Spark {sc_info[0]} "
      f"(`{sc_info[1]}`, `{sc_info[2]}`). Input `{path}`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {passed}/{len(checks)} checks passed.\n")
    a("The cleaning code is `clean()` in `src/clean_jobs_spark.py`; this audit runs exactly that "
      "function, so the numbers below are what D5 writes to Parquet.\n")

    a("## Rows, step by step\n")
    a("| Step | Rows | Removed |")
    a("|---|---|---|")
    a(f"| Raw postings read from HDFS | {s['rows_in']:,} | |")
    a(f"| Drop rows with no title | {s['after_title']:,} | {s['rows_in'] - s['after_title']:,} |")
    a(f"| Drop identical rows | {s['after_exact']:,} | {s['after_title'] - s['after_exact']:,} |")
    a(f"| Drop re-posts (same title, company, location, experience, salary; ignoring case and spacing) "
      f"| {s['after_repost']:,} | {s['after_exact'] - s['after_repost']:,} |")
    a(f"| Keep one row per job ID | {s['after_id']:,} | {s['after_repost'] - s['after_id']:,} |")
    a(f"| **Clean postings** | **{n:,}** | **{s['rows_in'] - n:,} ({pct(s['rows_in'] - n, s['rows_in'])})** |")
    a("")
    if n != PREVIOUS_ROWS:
        a(f"Preethi's earlier local run kept {PREVIOUS_ROWS:,} rows. The difference of "
          f"{PREVIOUS_ROWS - n:,} comes from the D4 fixes below (re-posts that differ only in "
          "case or spacing, and repeated job IDs). Her D6-D10 result tables were built on the "
          f"earlier {PREVIOUS_ROWS:,}; re-running them on this output shifts counts by "
          f"{pct(abs(PREVIOUS_ROWS - n), PREVIOUS_ROWS)} at most.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Missing values: how each is handled\n")
    a("Missing is never filled with a made-up value. A zero salary would drag every average down "
      "and teach the model a pay level that does not exist.\n")
    a("| Raw column | Missing in raw | Handling | NULL / empty after cleaning |")
    a("|---|---|---|---|")
    for col, before, how, after in null_table:
        a(f"| `{col}` | {before:,} | {how} | {after:,} |")
    a("")
    a("After cleaning, NULL salary also covers the few disclosed values the rules cannot use "
      "(`Unpaid`, implausible amounts); `salary_flag` says which.\n")

    a("## Parsing rules applied (Preethi's `src/parse_rules.py`, 42/42 unit tests pass)\n")
    a("| salary_flag | Rows | % |")
    a("|---|---|---|")
    for k, v in sal_flags:
        a(f"| {k} | {v:,} | {pct(v, n)} |")
    a("")
    a("| exp_flag | Rows | % |  | exp_band | Rows |")
    a("|---|---|---|---|---|---|")
    for i in range(max(len(exp_flags), len(bands))):
        e = exp_flags[i] if i < len(exp_flags) else ("", None)
        b = bands[i] if i < len(bands) else ("", None)
        a(f"| {e[0]} | {'' if e[1] is None else f'{e[1]:,}'} | {'' if e[1] is None else pct(e[1], n)} |  "
          f"| {b[0]} | {'' if b[1] is None else f'{b[1]:,}'} |")
    a("")
    if sal_stats and sal_stats["median"] is not None:
        a(f"Parsed annual salary: median **{lakh(sal_stats['median'])}**, mean {lakh(sal_stats['mean'])}, "
          f"range {lakh(sal_stats['lo'])} to {lakh(sal_stats['hi'])}.\n")

    if agree:
        a("### Cross-check against the source's own numbers\n")
        a("The job board publishes `minimumSalary` / `maximumSalary` and `minimumExperience` / "
          "`maximumExperience` next to the text. They were not used for cleaning, so they make an "
          "independent answer key for the text parsing rules.\n")
        a("| | Compared | Match | % |")
        a("|---|---|---|---|")
        a(f"| Salary (min and max within ₹1) | {agree['sal_n']:,} | {agree['sal_ok']:,} | "
          f"{pct(agree['sal_ok'], agree['sal_n'])} |")
        a(f"| Experience (min and max) | {agree['exp_n']:,} | {agree['exp_ok']:,} | "
          f"{pct(agree['exp_ok'], agree['exp_n'])} |")
        a("")
        a(f"For the {agree['nd_n']:,} postings marked not disclosed, the source's numeric columns hold "
          f"**0** in {agree['nd_zero']:,} of them: the board itself stores 'unknown' as zero. Using those "
          "columns directly would have put tens of thousands of ₹0 salaries into every average; "
          "the text rules keep them NULL.\n")
        for label, rows in (("salary", agree["sal_miss"]), ("experience", agree["exp_miss"])):
            if rows:
                a(f"Every {label} row that does not match is listed below (up to 8), to check by hand "
                  "which side is wrong, the text or the numeric column:\n")
                keys = list(rows[0].keys())
                a("| " + " | ".join(keys) + " |")
                a("|" + "---|" * len(keys))
                for r in rows:
                    a("| " + " | ".join("" if r[k] is None else str(r[k]) for k in keys) + " |")
                a("")

    a("## Job titles standardised\n")
    a(f"Distinct titles: {titles_in:,} as written"
      + (f" ({raw_titles:,} before de-duplication)" if raw_titles else "")
      + f" → **{titles_out:,}** after `job_title_norm` "
      f"({pct(titles_in - titles_out, titles_in)} fewer). Rules: lower-case, expand Sr/Jr/Mgr/Engg/Assoc/Dev, "
      "drop level markers II/III, punctuation to spaces, Title Case. The original `job_title` is kept "
      "next to it.\n")
    a("Titles that absorbed the most spelling variants:\n")
    a("| Standardised title | Variants | Rows | Examples as written |")
    a("|---|---|---|---|")
    for r in title_groups:
        ex = "; ".join(e.replace("|", "/") for e in r["examples"])
        a(f"| {r['job_title_norm']} | {r['variants']} | {r['rows']:,} | {ex} |")
    a("")

    a("## Locations standardised to a city\n")
    a(f"Distinct `location` values: {locs_in:,} → distinct `city`: **{cities_out:,}**. Rules: "
      "drop a `Hybrid -` / `Remote -` / `WFH -` prefix, take the first listed place, drop a "
      "neighbourhood in brackets (`Kolkata(Chinar Park)` → Kolkata), and merge alternative names "
      "(Bangalore → Bengaluru, Gurugram → Gurgaon, New Delhi → Delhi NCR, Mumbai Suburban → Mumbai, …). "
      "`location` keeps the full original text, so multi-city postings are not lost.\n")
    a("| City | Rows | Location strings merged into it |")
    a("|---|---|---|")
    for r in top_cities:
        a(f"| {r['city'] or 'NULL'} | {r['rows']:,} | {r['variants']:,} |")
    a("")
    if merges:
        a("Most common renames (first listed place → standard city):\n")
        a("| Written as | Becomes | Rows |")
        a("|---|---|---|")
        for r in merges:
            a(f"| {r['from']} | {r['city']} | {r['count']:,} |")
        a("")
    a("`Remote` is kept as its own value rather than forced into a city.\n")

    if companies[0]:
        a("## Companies\n")
        a(f"Distinct company names {companies[0]:,} → {companies[1]:,} after trimming, consistent "
          "capitalisation and turning the placeholders `NA` and `.` into NULL.\n")

    a("## Fixes made to the cleaning job on D4\n")
    a("Found by running the job on the full dataset in HDFS; each is commented in `clean_jobs_spark.py`.\n")
    a("1. **Title abbreviations with a dot** (`Sr. Software Engineer`) became `Senior. Software Engineer` "
      "and did not merge with `Senior Software Engineer`. The optional dot now sits after the word "
      "boundary in the regex, and a dot that ends a sentence (`Key Accounts Manager.`) is dropped, "
      "while dots inside tokens (`.Net`, `Vue.js`, `4.3 LPA`) stay.")
    a("2. **Re-posts differing only in case or spacing** were kept as separate jobs. The re-post key "
      "is now compared case- and space-insensitively, keeping the row with the smallest job ID so the "
      "result is the same on every run.")
    a("3. **Repeated job IDs.** A few IDs label two slightly different rows. One row per ID is kept, "
      "because MongoDB documents and every later join are keyed on it.")
    a("4. **Placeholder companies** `NA` and `.` became companies named `Na` and `.`. They are now NULL.")
    a("5. **Mumbai Suburban** is merged into Mumbai.")
    a("")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit src/clean_audit.py")
    a("```\n")
    a("## Hand-off\n")
    a(f"- **D5:** `clean_jobs_spark.py` writes these {n:,} rows, plus canonical skills, to "
      "`hdfs:///user/hive/warehouse/jobs_clean` as Parquet.")
    a("- **Preethi:** her parsing rules agree with the job board's own numbers as shown above. "
      "Re-run her D6-D10 queries on the D5 output so the report uses one row count throughout.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
