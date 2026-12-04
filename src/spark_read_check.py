"""
D3 — Start a Spark session, read the data from HDFS and check the schema.

    source cluster/env.sh
    spark-submit src/spark_read_check.py            # on YARN, reads what D2 uploaded

Reads both HDFS copies that src/hdfs_load.py wrote and proves Spark sees the
same dataset as the source file:

  * row count of each copy equals the record count D2 measured locally
  * column names and order match the CSV header
  * the two copies hold the same postings (anti-join on the job ID, both ways)
  * src/config.py resolves every column the pipeline needs
  * no row is entirely empty (a sign of a broken multi-line parse)

and records what the rest of the pipeline needs to know: the schema as read
(all strings, on purpose) and as Spark would infer it, nulls and blanks per
column, duplicate job IDs, and how many partitions each read produces.

Writes data/docs/d3-spark-read-check.md. Exits non-zero if any check fails.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from config import C, DOCS_DIR, OUT_DIR, REQUIRED, OPTIONAL, resolve_columns


def read_original(spark: SparkSession, path: str, infer: bool = False) -> DataFrame:
    """The untouched CSV: quoted fields may contain newlines, quotes are doubled."""
    return (spark.read.option("header", True)
            .option("multiLine", True)
            .option("quote", '"').option("escape", '"')
            .option("mode", "PERMISSIVE")
            .option("inferSchema", infer)
            .csv(path))


def read_hive_copy(spark: SparkSession, path: str) -> DataFrame:
    """One record per line, every field quoted (prepare_hive_csv.py output)."""
    return (spark.read.option("header", True)
            .option("quote", '"').option("escape", '"')
            .csv(path))


def q(name: str) -> str:
    return f"`{name}`"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest", default=str(OUT_DIR / "d2" / "manifest.json"),
                    help="written by src/hdfs_load.py; supplies paths and expected counts")
    ap.add_argument("--doc", default=str(DOCS_DIR / "d3-spark-read-check.md"))
    ap.add_argument("--local", action="store_true", help="local[*] instead of YARN")
    args = ap.parse_args()

    mpath = Path(args.manifest)
    if not mpath.exists():
        raise SystemExit(f"No {mpath}. Run D2 first: python3 src/hdfs_load.py")
    m = json.loads(mpath.read_text())
    landing = "hdfs://" + m["hdfs_landing"]
    hive = "hdfs://" + m["hdfs_hive"]
    expected = m["records"]

    builder = SparkSession.builder.appName("d3-spark-read-check")
    if args.local:
        builder = builder.master("local[*]")
    spark = builder.getOrCreate()
    sc = spark.sparkContext
    session = {"spark": spark.version, "master": sc.master, "app_id": sc.applicationId,
               "parallelism": sc.defaultParallelism}
    print(f"Spark {spark.version} | master={sc.master} | app={sc.applicationId}")

    checks: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str) -> None:
        checks.append((name, ok, detail))
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")

    # 1. Read both copies ------------------------------------------------------
    t0 = time.time()
    raw = read_original(spark, landing).cache()
    n_raw = raw.count()
    t_raw = time.time() - t0

    t0 = time.time()
    hv = read_hive_copy(spark, hive).cache()
    n_hive = hv.count()
    t_hive = time.time() - t0

    parts_raw = raw.rdd.getNumPartitions()
    parts_hive = hv.rdd.getNumPartitions()
    print(f"Original : {n_raw:,} rows, {len(raw.columns)} columns, {parts_raw} partition(s), {t_raw:.1f}s")
    print(f"Hive copy: {n_hive:,} rows, {len(hv.columns)} columns, {parts_hive} partition(s), {t_hive:.1f}s")

    # 2. Checks ---------------------------------------------------------------
    print("Checks")
    check("Row count, original", n_raw == expected, f"{n_raw:,} read vs {expected:,} in the source file")
    check("Row count, Hive copy", n_hive == m["hive_records"] == expected,
          f"{n_hive:,} read vs {m['hive_records']:,} written")
    check("Header, original", raw.columns == m["header"],
          f"{len(raw.columns)} columns in source order" if raw.columns == m["header"]
          else f"read {raw.columns} vs file {m['header']}")
    check("Header, Hive copy", hv.columns == m["hive_header"], f"{len(hv.columns)} columns (jobDescription dropped)")

    cols = resolve_columns(raw.columns)
    missing_req = [k for k in REQUIRED if k not in cols]
    check("Required columns resolve (src/config.py)", not missing_req,
          ", ".join(f"{k} <- {cols[k]}" for k in REQUIRED if k in cols) or f"missing {missing_req}")

    all_null = raw.where(F.coalesce(*[F.col(q(c)) for c in raw.columns]).isNull()).count()
    check("No entirely empty rows", all_null == 0, f"{all_null} empty row(s)")

    id_col = cols.get(C.JOB_ID)
    if id_col:
        only_raw = raw.select(q(id_col)).subtract(hv.select(q(id_col))).count()
        only_hive = hv.select(q(id_col)).subtract(raw.select(q(id_col))).count()
        check("Both copies hold the same postings", only_raw == 0 and only_hive == 0,
              f"{only_raw} job ID(s) only in the original, {only_hive} only in the Hive copy")

    # 3. Profile for D4 -------------------------------------------------------
    total = n_raw or 1
    agg = raw.agg(*[
        F.sum(F.when(F.col(q(c)).isNull(), 1).otherwise(0)).alias(f"n__{i}") for i, c in enumerate(raw.columns)
    ], *[
        F.sum(F.when(F.trim(F.col(q(c))) == "", 1).otherwise(0)).alias(f"b__{i}") for i, c in enumerate(raw.columns)
    ]).first()
    profile = [(c, agg[f"n__{i}"] or 0, agg[f"b__{i}"] or 0) for i, c in enumerate(raw.columns)]

    dup = None
    if id_col:
        distinct_ids = raw.select(q(id_col)).distinct().count()
        dup = {"distinct": distinct_ids, "repeated_rows": n_raw - distinct_ids}
    full_dups = n_raw - raw.dropDuplicates().count()

    inferred = read_original(spark, landing, infer=True).schema
    sample_cols = [cols[k] for k in (C.TITLE, C.COMPANY, C.EXPERIENCE_RAW, C.SALARY_RAW, C.LOCATION) if k in cols]
    sample = [r.asDict() for r in raw.select(*[q(c) for c in sample_cols]).limit(5).collect()]
    desc_col = cols.get(C.DESCRIPTION)
    multiline = (raw.where(F.col(q(desc_col)).rlike("[\\r\\n]")).count() if desc_col else None)

    spark.stop()

    ok = all(c[1] for c in checks)
    doc = build_doc(session, m, landing, hive, n_raw, n_hive, parts_raw, parts_hive, t_raw, t_hive,
                    raw_schema=[(f.name, f.dataType.simpleString()) for f in raw.schema],
                    inferred={f.name: f.dataType.simpleString() for f in inferred},
                    cols=cols, checks=checks, profile=profile, total=total, dup=dup,
                    full_dups=full_dups, sample=sample, multiline=multiline, ok=ok)
    Path(args.doc).parent.mkdir(parents=True, exist_ok=True)
    Path(args.doc).write_text(doc)

    print(f"\nD3 {'DONE' if ok else 'FAILED'}: {sum(c[1] for c in checks)}/{len(checks)} checks passed")
    print(f"  report {args.doc}")
    return 0 if ok else 1


def build_doc(session, m, landing, hive, n_raw, n_hive, p_raw, p_hive, t_raw, t_hive, *, raw_schema,
              inferred, cols, checks, profile, total, dup, full_dups, sample, multiline, ok) -> str:
    L: list[str] = []
    a = L.append
    passed = sum(c[1] for c in checks)
    a("# D3 — Spark reads the data from HDFS: schema and row count (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/spark_read_check.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {passed}/{len(checks)} checks passed.\n")

    a("## Spark session\n")
    a("| | |")
    a("|---|---|")
    a(f"| Spark | {session['spark']} |")
    a(f"| Master | `{session['master']}` |")
    a(f"| Application | `{session['app_id']}` |")
    a(f"| Default parallelism | {session['parallelism']} |")
    a("")

    a("## What was read\n")
    a("| | Original (Spark's copy) | Hive-safe copy |")
    a("|---|---|---|")
    a(f"| HDFS path | `{landing}` | `{hive}` |")
    a(f"| Rows | {n_raw:,} | {n_hive:,} |")
    a(f"| Columns | {len(raw_schema)} | {len(m['hive_header'])} |")
    a(f"| Partitions after read | {p_raw} | {p_hive} |")
    a(f"| Read + count time | {t_raw:.1f} s | {t_hive:.1f} s |")
    a("| CSV options | `header`, `multiLine`, `quote`/`escape` = `\"` | `header`, `quote`/`escape` = `\"` |")
    a("")
    a(f"The original reads as **{p_raw} partition** per file: a `multiLine` CSV cannot be split at "
      "block boundaries, because a record may straddle two blocks, so one task reads the whole file. "
      "That is fine at this size; the cleaning job writes Parquet, which splits freely, and D17 can "
      "`repartition()` after the read if this step ever dominates the run time.\n"
      if p_raw == 1 else
      f"The original reads as {p_raw} partitions.\n")
    if multiline is not None:
        a(f"{multiline:,} postings have a line break inside `jobDescription`. They parse as one row each, "
          "which the row-count match above confirms.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Schema\n")
    a("Read with every column as `string` on purpose: the raw layer keeps the text exactly as published, "
      "and turning text into numbers is the D4 parsing step. The *inferred* column shows what Spark "
      "would guess with `inferSchema`. Guessing costs an extra full pass over the file and only helps "
      "the columns that are already clean numbers; `salary` and `experience` stay text either way "
      "(`2-4 Lacs PA`, `2-4 Yrs`), so D4's parsing rules do that conversion explicitly.\n")
    a("| # | Column | Read as | Spark would infer | Pipeline name |")
    a("|---|---|---|---|---|")
    rev = {v: k for k, v in cols.items()}
    for i, (name, typ) in enumerate(raw_schema, 1):
        a(f"| {i} | `{name}` | {typ} | {inferred.get(name, '?')} | {rev.get(name, '—')} |")
    a("")
    unmapped = [k for k in OPTIONAL if k not in cols]
    if unmapped:
        a("Pipeline columns this dataset does not have (their queries are skipped): "
          + ", ".join(f"`{k}`" for k in unmapped) + ".\n")

    a("## Nulls and blanks (input for D4 cleaning)\n")
    a("| Column | Null | Blank | Missing % |")
    a("|---|---|---|---|")
    for name, nulls, blanks in profile:
        a(f"| `{name}` | {nulls:,} | {blanks:,} | {100 * (nulls + blanks) / total:.1f}% |")
    a("")

    a("## Duplicates (input for D4 cleaning)\n")
    a(f"- Fully identical rows: **{full_dups:,}**")
    if dup:
        a(f"- Distinct job IDs: {dup['distinct']:,} of {n_raw:,} rows, so **{dup['repeated_rows']:,}** rows repeat an ID")
    a("")

    if sample:
        a("## First rows\n")
        keys = list(sample[0].keys())
        a("| " + " | ".join(keys) + " |")
        a("|" + "---|" * len(keys))
        for r in sample:
            a("| " + " | ".join(str(r[k] or "").replace("|", "/")[:60] for k in keys) + " |")
        a("")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit src/spark_read_check.py")
    a("```\n")
    a("## Hand-off\n")
    a("- **D4 cleaning** reads the original copy with the same CSV options as `read_original()` here "
      "(they match `src/clean_jobs_spark.py`), and starts from the null and duplicate counts above.")
    a(f"- **Preethi (Hive, D3):** her `jobs_raw` count should equal **{n_hive:,}**, the number Spark read "
      "from the same file.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
