"""
Check that MongoDB holds every collection the dashboard reads, in the shape it expects.

This is the dashboard's side of the collection design (D2, Nishanth). Each
collection is listed with the view that uses it and the fields those charts
need. The check reads the database itself, never the files, and compares each
collection's document count with the result file it was loaded from.

    python src/dashboard/check_mongo.py
    python src/dashboard/check_mongo.py --results data/docs/results
    python src/dashboard/check_mongo.py --uri mongodb://localhost:27017 --db jobmarket

Load the committed results first (no Hadoop or Spark needed):

    python src/load_results.py --results data/docs/results

Exit code 0 when every required collection passes, 1 otherwise, so the check
can gate a demo run.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

# view, collection, source file (in the results folder), required fields.
# "required" collections must pass; "later" ones come from a later day and are
# reported but do not fail the check.
CONTRACT = [
    # --- shared header -------------------------------------------------------
    ("All views", "headline", "res_headline.csv",
     ["total_postings", "total_companies", "total_cities", "median_salary",
      "pct_salary_disclosed"], "required"),
    ("All views", "meta", None, ["loaded_at"], "required"),

    # --- View 1: Skills -------------------------------------------------------
    ("Skills", "top_skills", "res_top_skills.csv",
     ["skill", "posting_count", "pct_of_postings", "avg_salary",
      "salary_sample_size"], "required"),
    ("Skills", "skill_premium", "res_skill_premium.csv",
     ["skill", "n", "avg_salary", "premium_pct"], "required"),

    # --- View 2: Locations ----------------------------------------------------
    ("Locations", "city_demand", "res_city_demand.csv",
     ["city", "posting_count", "pct_of_postings", "median_salary"], "required"),
    ("Locations", "location_salary", "res_location_salary.csv",
     ["city", "median_salary", "p25_salary", "p75_salary", "reliable"], "required"),
    ("Locations", "role_city_salary", "res_role_city_salary.csv",
     ["role", "city", "posting_count", "avg_salary"], "required"),
    ("Locations", "top_companies", "res_top_companies.csv",
     ["company", "posting_count", "avg_salary"], "required"),

    # --- View 3: Salary -------------------------------------------------------
    ("Salary", "exp_vs_salary", "res_exp_vs_salary.csv",
     ["exp_band", "median_salary", "p25_salary", "p75_salary"], "required"),
    ("Salary", "salary_by_exp_year", "res_salary_by_exp_year.csv",
     ["years_experience", "median_salary", "avg_salary"], "required"),
    ("Salary", "salary_by_role", "res_salary_by_role.csv",
     ["role", "median_salary", "salary_sample_size"], "required"),
    ("Salary: Predict", "model_metrics", "model_metrics.json",
     ["model", "rmse_lakhs", "r2", "chosen"], "required"),
    ("Salary: Predict", "model_run", "model_metrics.json",
     ["dataset_rows_total", "dataset_rows_with_salary", "chosen_model"], "required"),
    ("Salary: Predict", "feature_importance", "feature_importance.csv",
     ["feature", "importance"], "required"),
    ("Salary: Predict", "salary_predictions", None,
     ["job_id", "city", "exp_band", "skills", "advertised_salary",
      "predicted_salary", "predicted_low", "predicted_high"], "later"),

    # --- View 4: Skill graph --------------------------------------------------
    ("Skill graph", "skill_nodes", "skill_nodes.csv",
     ["skill", "postings", "pagerank", "cluster_id", "cluster_name"], "required"),
    ("Skill graph", "skill_edges", "skill_edges.csv",
     ["skill_a", "skill_b", "cooccurrence", "lift"], "required"),
    ("Skill graph", "skill_clusters", "skill_clusters.csv",
     ["cluster_id", "cluster_name", "size", "central_skill", "members"], "required"),

    # --- Filters (D8): requested from Pragna on D2 -----------------------------
    ("Filters", "skill_city_exp_counts", None,
     ["skill", "city", "exp_band", "posting_count", "salary_sample_size",
      "avg_salary"], "later"),
]

NUMERIC_FIELDS = {
    "posting_count", "pct_of_postings", "avg_salary", "median_salary",
    "p25_salary", "p75_salary", "salary_sample_size", "n", "premium_pct",
    "pagerank", "cooccurrence", "lift", "importance", "rmse_lakhs", "r2",
    "total_postings", "postings", "years_experience", "predicted_salary",
}

BOOLEAN_FIELDS = {"reliable", "chosen"}


def expected_count(results_dir: Path, collection: str, source: str | None) -> int | None:
    """Rows in the file a collection was loaded from, or None if unknown."""
    if source is None:
        return None
    path = results_dir / source
    if not path.exists():
        return None
    if source == "model_metrics.json":
        metrics = json.loads(path.read_text(encoding="utf-8"))
        return len(metrics.get("models", {})) if collection == "model_metrics" else 1
    with path.open(encoding="utf-8") as fh:
        return sum(1 for _ in csv.DictReader(fh))


def check_collection(db, view, name, source, fields, level, results_dir):
    count = db[name].count_documents({})
    if count == 0:
        status = "PENDING" if level == "later" else "FAIL"
        return status, view, name, 0, None, "collection is empty or missing"

    expected = expected_count(results_dir, name, source)
    sample = db[name].find_one({}, {"_id": 0})
    missing = [f for f in fields if f not in sample]
    not_numeric = [
        f for f in fields
        if f in NUMERIC_FIELDS and f in sample and sample[f] is not None
        and not isinstance(sample[f], (int, float))
    ]

    not_boolean = [
        f for f in fields
        if f in BOOLEAN_FIELDS and f in sample and not isinstance(sample[f], bool)
    ]

    problems = []
    if expected is not None and count != expected:
        problems.append(f"{count:,} documents, file has {expected:,}")
    if missing:
        problems.append("missing fields: " + ", ".join(missing))
    if not_numeric:
        problems.append("stored as text, not numbers: " + ", ".join(not_numeric))
    if not_boolean:
        problems.append("not true/false: " + ", ".join(
            f"{f}={sample[f]!r}" for f in not_boolean))

    status = "PASS" if not problems else "FAIL"
    return status, view, name, count, expected, "; ".join(problems) or "fields and count OK"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--uri", default="mongodb://localhost:27017")
    ap.add_argument("--db", default="jobmarket")
    ap.add_argument("--results", default=str(REPO_ROOT / "data" / "docs" / "results"),
                    help="folder the collections were loaded from, for the count check")
    args = ap.parse_args()

    try:
        from pymongo import MongoClient
    except ImportError:
        print("pymongo is not installed: pip install pymongo")
        return 1

    client = MongoClient(args.uri, serverSelectionTimeoutMS=3000)
    try:
        info = client.server_info()
    except Exception as exc:
        print(f"Cannot reach MongoDB at {args.uri}: {exc}")
        print("Windows: check the service with  Get-Service MongoDB")
        return 1

    db = client[args.db]
    results_dir = Path(args.results)
    print(f"MongoDB {info.get('version')} at {args.uri}, database '{args.db}'")
    print(f"Counts compared with: {results_dir}\n")

    rows = [check_collection(db, *entry, results_dir) for entry in CONTRACT]

    print(f"{'Status':<8} {'View':<16} {'Collection':<22} {'Docs':>7} {'File':>7}  Detail")
    print("-" * 100)
    for status, view, name, count, expected, detail in rows:
        exp = f"{expected:,}" if expected is not None else "-"
        print(f"{status:<8} {view:<16} {name:<22} {count:>7,} {exp:>7}  {detail}")

    required = [r for r, entry in zip(rows, CONTRACT) if entry[4] == "required"]
    passed = sum(1 for r in required if r[0] == "PASS")
    pending = [r[2] for r in rows if r[0] == "PENDING"]
    total_docs = sum(r[3] for r in rows)

    print("-" * 100)
    print(f"{passed} of {len(required)} required collections pass, "
          f"{total_docs:,} documents checked.")
    if pending:
        print("Still to come: " + ", ".join(pending))

    meta = db["meta"].find_one({"_id": "last_load"})
    if meta and meta.get("loaded_at"):
        print(f"Last load: {meta['loaded_at']}")

    return 0 if passed == len(required) else 1


if __name__ == "__main__":
    sys.exit(main())
