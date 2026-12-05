"""
Load the sample documents into MongoDB and read them back (D5).

    python src/dashboard/load_samples.py
    python src/dashboard/load_samples.py --uri mongodb://localhost:27017

Writes the dummy frames from dummy.samples() into their own database,
`jobmarket_sample`, one collection per real collection name (top_skills,
city_demand, ...). The real `jobmarket` database is never touched.

Then it reads every collection back from MongoDB and compares it value by
value with what was written. The dashboard's chart previews read these
documents, so after this runs the charts draw from MongoDB end to end:
MongoDB -> pymongo -> DataFrame -> Plotly.

Re-running replaces the collections, so it never leaves duplicates.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import dummy  # noqa: E402
from store import SAMPLE_DB  # noqa: E402

INDEXES = {
    "top_skills": "posting_count",
    "city_demand": "posting_count",
    "skill_nodes": "pagerank",
    "skill_edges": "lift",
}


def same(written: pd.DataFrame, read: pd.DataFrame) -> bool:
    """True when two frames hold the same rows and values, in any column order."""
    if len(written) != len(read) or set(written.columns) != set(read.columns):
        return False
    a = written.sort_values(list(written.columns)).reset_index(drop=True)
    b = read[list(written.columns)].sort_values(list(written.columns)).reset_index(drop=True)
    try:
        pd.testing.assert_frame_equal(a, b, check_dtype=False)
        return True
    except AssertionError:
        return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--uri", default="mongodb://localhost:27017")
    ap.add_argument("--db", default=SAMPLE_DB)
    args = ap.parse_args()

    from pymongo import DESCENDING, MongoClient

    client = MongoClient(args.uri, serverSelectionTimeoutMS=3000)
    try:
        version = client.server_info()["version"]
    except Exception as exc:
        print(f"Cannot reach MongoDB at {args.uri}: {exc}")
        print("Windows: check the service with  Get-Service MongoDB")
        return 1

    db = client[args.db]
    now = datetime.now(timezone.utc)
    frames = dummy.samples()

    print(f"MongoDB {version} at {args.uri}, database '{args.db}'\n")
    print(f"{'Status':<7} {'Collection':<20} {'Written':>8} {'Read back':>10}  Detail")
    print("-" * 78)

    ok = 0
    for name, frame in frames.items():
        docs = frame.to_dict("records")
        db[name].drop()
        db[name].insert_many([dict(d, _sample=True, _loaded_at=now) for d in docs])
        if name in INDEXES:
            db[name].create_index([(INDEXES[name], DESCENDING)])

        read = pd.DataFrame(list(db[name].find({}, {"_id": 0, "_sample": 0,
                                                    "_loaded_at": 0})))
        match = same(frame, read)
        ok += match
        print(f"{'PASS' if match else 'FAIL':<7} {name:<20} {len(docs):>8} "
              f"{len(read):>10}  {'every value identical' if match else 'values differ'}")

    db["meta"].replace_one(
        {"_id": "last_load"},
        {"_id": "last_load", "loaded_at": now, "sample": True,
         "collections": {k: len(v) for k, v in frames.items()}},
        upsert=True,
    )

    print("-" * 78)
    total = sum(len(f) for f in frames.values())
    print(f"{ok} of {len(frames)} sample collections round-trip exactly, "
          f"{total:,} documents.")
    print("The real database 'jobmarket' was not touched.")
    return 0 if ok == len(frames) else 1


if __name__ == "__main__":
    sys.exit(main())
