"""
Run the D6-D8 queries from src/hive_queries.sql without a Hive cluster.

Why this exists
---------------
Two reasons, both practical. It lets you develop and check the SQL on your
laptop before the cluster is up, and it is the fallback if Hive misbehaves
during the demo: the same SQL, the same result tables, the same CSVs for the
dashboard, executed by Spark SQL over the Parquet.

It reads the real .sql file rather than keeping a second copy of the queries,
so the two can never drift apart.

    python3 src/run_queries_local.py
    python3 src/run_queries_local.py --parquet out/jobs_clean --out out/results

Outputs one CSV per result table in out/results/, plus results.json for
load_results.py and the dashboard.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

from pyspark.sql import SparkSession

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_FILE = REPO_ROOT / "src" / "hive_queries.sql"

# Statements the local runner skips: Hive session settings, database
# selection, the dropped tables and the MapReduce external table, which only
# exists on the cluster.
SKIP_PREFIXES = ("set ", "use ", "drop table", "create external table")


def split_statements(sql_text: str) -> list[str]:
    """Split on semicolons, dropping comment-only fragments."""
    no_line_comments = "\n".join(
        line for line in sql_text.splitlines() if not line.strip().startswith("--")
    )
    return [s.strip() for s in no_line_comments.split(";") if s.strip()]


def extract_result_queries(sql_text: str) -> list[tuple[str, str]]:
    """
    Pull out every `CREATE TABLE res_x AS SELECT ...` as (table_name, select_sql).

    Keeps file order, so res_top_skills is built before res_reconciliation
    refers to it.
    """
    pairs: list[tuple[str, str]] = []
    pattern = re.compile(r"^create\s+table\s+(\w+)\s+as\s+(select\b.*)$", re.I | re.S)
    for statement in split_statements(sql_text):
        lowered = statement.lower()
        if any(lowered.startswith(p) for p in SKIP_PREFIXES):
            continue
        match = pattern.match(statement)
        if match:
            pairs.append((match.group(1), match.group(2)))
    return pairs


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default=str(REPO_ROOT / "out" / "jobs_clean"))
    ap.add_argument("--out", default=str(REPO_ROOT / "out" / "results"))
    ap.add_argument("--sql", default=str(SQL_FILE))
    ap.add_argument("--show", type=int, default=10, help="rows to print per table")
    args = ap.parse_args()

    parquet_path = Path(args.parquet)
    if not parquet_path.exists():
        raise SystemExit(
            f"No Parquet at {parquet_path}. Run the cleaning job first:\n"
            "  python3 src/clean_jobs_spark.py --input data/raw/jobs.csv "
            "--output out/jobs_clean --local"
        )

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("JobMarket-Queries-Local")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    jobs = spark.read.parquet(str(parquet_path))
    jobs.createOrReplaceTempView("jobs_clean")
    print(f"Loaded {jobs.count():,} cleaned postings from {parquet_path}\n")

    sql_text = Path(args.sql).read_text(encoding="utf-8")
    queries = extract_result_queries(sql_text)
    if not queries:
        raise SystemExit(f"No `CREATE TABLE res_* AS SELECT` found in {args.sql}")

    results: dict[str, list[dict]] = {}
    failures: list[tuple[str, str]] = []

    for name, select_sql in queries:
        if name == "res_reconciliation":
            print(f"-- {name}: skipped locally (needs the MapReduce output table on HDFS)\n")
            continue
        try:
            df = spark.sql(select_sql)
            rows = [r.asDict() for r in df.collect()]
            results[name] = rows

            # One CSV per table, written as a single file so it is readable
            # rather than a directory of part-files.
            csv_path = out_dir / f"{name}.csv"
            import csv as _csv

            if rows:
                with csv_path.open("w", newline="", encoding="utf-8") as fh:
                    writer = _csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
                    writer.writeheader()
                    writer.writerows(rows)

            print(f"-- {name}: {len(rows):,} rows -> {csv_path.name}")
            df.show(args.show, truncate=False)
        except Exception as exc:
            failures.append((name, str(exc).split("\n")[0]))
            print(f"-- {name}: FAILED - {str(exc).splitlines()[0]}\n")

    json_path = out_dir / "results.json"
    with json_path.open("w", encoding="utf-8") as fh:
        json.dump(results, fh, indent=2, default=str)

    print("=" * 62)
    print(f"{len(results)} result tables written to {out_dir}")
    print(f"Combined JSON: {json_path}")
    if failures:
        print("\nFailed queries:")
        for name, err in failures:
            print(f"  {name}: {err}")
        print("\nFix these in src/hive_queries.sql before running on the cluster.")
    print("=" * 62)

    spark.stop()
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()
