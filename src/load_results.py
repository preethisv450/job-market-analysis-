"""
Push the Hive result tables and model metrics into MongoDB for the dashboard.

The dashboard must not run Hive queries at page load: a Hive query takes tens
of seconds and the demo would stall in front of the examiners. So the pipeline
writes small result collections to MongoDB once, and the dashboard reads those.

    python3 src/load_results.py                          # from out/results/*.csv
    python3 src/load_results.py --uri mongodb://localhost:27017 --db jobmarket
    python3 src/load_results.py --dry-run                 # show what would load

Each CSV becomes one collection named after the file, with the res_ prefix
dropped. Collections are replaced, not appended, so re-running after a fresh
Hive run leaves no stale rows behind.
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

# Numeric columns are converted so the dashboard can sort and chart them
# without casting every value itself.
NUMERIC_HINTS = (
    "count", "salary", "pct", "avg", "median", "p25", "p75", "min", "max",
    "degree", "pagerank", "lift", "pmi", "conf", "cooccurrence", "size",
    "years", "experience", "stddev", "importance", "sample", "postings",
    "companies", "cities", "roles", "skills", "cluster_id", "n",
)


def coerce(key: str, value: str):
    """Turn CSV strings into numbers where the column name says they are numbers."""
    if value is None or value == "":
        return None
    # Spark writes booleans to CSV as True/False; keep them booleans, so the
    # dashboard can filter on them (location_salary.reliable, D8).
    if value in ("True", "true"):
        return True
    if value in ("False", "false"):
        return False
    lowered = key.lower()
    if any(hint in lowered for hint in NUMERIC_HINTS):
        try:
            number = float(value)
            return int(number) if number.is_integer() else number
        except ValueError:
            return value
    return value


def read_csv(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as fh:
        return [
            {k: coerce(k, v) for k, v in row.items()}
            for row in csv.DictReader(fh)
        ]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=str(REPO_ROOT / "out" / "results"))
    ap.add_argument("--uri", default="mongodb://localhost:27017")
    ap.add_argument("--db", default="jobmarket")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    results_dir = Path(args.results)
    if not results_dir.exists():
        raise SystemExit(
            f"No results at {results_dir}. Run the queries first:\n"
            "  python3 src/run_queries_local.py"
        )

    payloads: dict[str, list[dict]] = {}

    for csv_path in sorted(results_dir.glob("*.csv")):
        collection = csv_path.stem
        if collection.startswith("res_"):
            collection = collection[4:]
        rows = read_csv(csv_path)
        if rows:
            payloads[collection] = rows

    metrics_path = results_dir / "model_metrics.json"
    if metrics_path.exists():
        metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
        flattened = []
        for key, m in metrics.get("models", {}).items():
            row = dict(m)
            row["chosen"] = key == metrics.get("chosen_model")
            flattened.append(row)
        if flattened:
            payloads["model_metrics"] = flattened
        payloads["model_run"] = [{
            k: v for k, v in metrics.items() if k != "models"
        }]

    if not payloads:
        raise SystemExit(f"Nothing to load from {results_dir}")

    print(f"Collections to load into {args.db}:")
    for name, rows in payloads.items():
        print(f"  {name:<24} {len(rows):>6,} documents")

    if args.dry_run:
        print("\n--dry-run, nothing written.")
        return

    try:
        from pymongo import MongoClient
    except ImportError:
        raise SystemExit(
            "pymongo is not installed. Either install it:\n"
            "  pip install pymongo\n"
            "or skip MongoDB entirely: the dashboard falls back to reading the "
            "CSVs in out/results/ directly."
        )

    client = MongoClient(args.uri, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")
    except Exception as exc:
        raise SystemExit(
            f"Cannot reach MongoDB at {args.uri}: {exc}\n"
            "Start it with:  sudo systemctl start mongod\n"
            "The dashboard also runs without MongoDB, straight off the CSVs."
        )

    db = client[args.db]
    loaded_at = datetime.now(timezone.utc)

    for name, rows in payloads.items():
        for row in rows:
            row["_loaded_at"] = loaded_at
        db[name].drop()
        db[name].insert_many(rows)
        print(f"  loaded {name} ({len(rows):,} documents)")

    # Indexes the dashboard's sorts actually use.
    index_plan = {
        "top_skills": "posting_count",
        "skill_premium": "avg_salary",
        "city_demand": "posting_count",
        "salary_by_role": "avg_salary",
        "skill_nodes": "pagerank",
        "skill_edges": "cooccurrence",
    }
    for collection, field in index_plan.items():
        if collection in payloads:
            try:
                db[collection].create_index([(field, -1)])
            except Exception as exc:
                print(f"  note: index on {collection}.{field} skipped - {exc}")

    db["meta"].replace_one(
        {"_id": "last_load"},
        {"_id": "last_load", "loaded_at": loaded_at,
         "collections": {k: len(v) for k, v in payloads.items()}},
        upsert=True,
    )

    print(f"\nDone. {len(payloads)} collections in {args.db} at {args.uri}")
    print("Check from the shell:")
    print(f"  mongosh {args.db} --eval 'db.getCollectionNames()'")


if __name__ == "__main__":
    main()
