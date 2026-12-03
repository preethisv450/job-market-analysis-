"""
Ad-hoc SQL scratchpad over the cleaned Parquet.

Runs HiveQL against jobs_clean without a Hive cluster. The table is always
called jobs_clean, the same name as in Hive, so a query developed here pastes
straight into `hive -e` once the cluster exists.

    python3 src/sql.py "SELECT city, COUNT(*) AS n FROM jobs_clean GROUP BY city ORDER BY n DESC"
    python3 src/sql.py -f query.sql
    python3 src/sql.py --csv out/my_result.csv "SELECT ..."
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    ap = argparse.ArgumentParser(description="Run HiveQL against the cleaned Parquet")
    ap.add_argument("query", nargs="?", help="SQL text, quoted")
    ap.add_argument("-f", "--file", help="read the query from a file instead")
    ap.add_argument("--parquet", default=str(REPO_ROOT / "out" / "jobs_clean"))
    ap.add_argument("--rows", type=int, default=20, help="rows to print")
    ap.add_argument("--csv", help="also write the full result to this CSV")
    ap.add_argument("--wide", action="store_true", help="do not truncate columns")
    args = ap.parse_args()

    if args.file:
        sql_text = Path(args.file).read_text(encoding="utf-8")
    elif args.query:
        sql_text = args.query
    else:
        ap.error("give a query as an argument, or -f FILE")

    sql_text = sql_text.strip().rstrip(";")
    if not sql_text:
        ap.error("empty query")

    parquet = Path(args.parquet)
    if not parquet.exists():
        raise SystemExit(
            f"No cleaned data at {parquet}. Run the cleaning job first:\n"
            "  python3 src/clean_jobs_spark.py --input data/raw/jobs.csv "
            "--output out/jobs_clean --local"
        )

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("JobMarket-SQL")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    spark.read.parquet(str(parquet)).createOrReplaceTempView("jobs_clean")

    try:
        df = spark.sql(sql_text)
    except Exception as exc:
        print(f"\nQuery failed:\n  {str(exc).splitlines()[0]}\n", file=sys.stderr)
        spark.stop()
        raise SystemExit(1)

    df.show(args.rows, truncate=not args.wide)

    if args.csv:
        out = Path(args.csv)
        out.parent.mkdir(parents=True, exist_ok=True)
        rows = [r.asDict() for r in df.collect()]
        if rows:
            import csv as _csv

            with out.open("w", newline="", encoding="utf-8") as fh:
                writer = _csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
                writer.writeheader()
                writer.writerows(rows)
            print(f"Wrote {len(rows):,} rows to {out}")
        else:
            print("Query returned no rows; nothing written.")

    spark.stop()


if __name__ == "__main__":
    main()
