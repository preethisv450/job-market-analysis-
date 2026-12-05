"""
Where the dashboard gets its data: MongoDB first, result files second.

Every view calls load("<collection>") and gets a DataFrame back, without
knowing which source answered. The order is:

1. MongoDB, database `jobmarket` (Pragna's cluster or a local copy, D2).
2. out/results/        written by a fresh pipeline run on this machine.
3. data/docs/results/  committed to the repo, so a fresh clone always works.

The third source is what lets the dashboard open on any laptop, with no
MongoDB and no Hadoop, five minutes before the demo.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parents[2]
MONGO_URI = os.environ.get("JOBS_MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("JOBS_MONGO_DB", "jobmarket")
SAMPLE_DB = os.environ.get("JOBS_SAMPLE_DB", "jobmarket_sample")

RESULT_DIRS = [
    REPO_ROOT / "out" / "results",
    REPO_ROOT / "data" / "docs" / "results",
]
if os.environ.get("JOBS_RESULTS"):
    RESULT_DIRS.insert(0, Path(os.environ["JOBS_RESULTS"]))


@st.cache_resource(show_spinner=False)
def _client():
    """One MongoDB connection for the whole app, or None when it cannot be reached."""
    if os.environ.get("JOBS_NO_MONGO"):
        return None
    try:
        from pymongo import MongoClient

        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=1500)
        client.admin.command("ping")
        return client
    except Exception:
        return None


def mongo_db():
    """The real jobmarket database, or None when MongoDB is down or not loaded."""
    client = _client()
    if client is None:
        return None
    try:
        db = client[MONGO_DB]
        # An empty database is no better than none: fall through to the files.
        return db if "headline" in db.list_collection_names() else None
    except Exception:
        return None


def sample_db():
    """The jobmarket_sample database (D5), or None when it is not loaded."""
    client = _client()
    if client is None:
        return None
    try:
        db = client[SAMPLE_DB]
        return db if "top_skills" in db.list_collection_names() else None
    except Exception:
        return None


def _shown(path: Path) -> str:
    """A path as it should appear on screen: relative to the repo when inside it."""
    try:
        return path.relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return path.as_posix()


def _from_files(collection: str) -> tuple[pd.DataFrame, str | None]:
    for folder in RESULT_DIRS:
        for name in (f"res_{collection}.csv", f"{collection}.csv"):
            path = folder / name
            if path.exists():
                return pd.read_csv(path), _shown(path)

        # model_metrics and model_run both live in one JSON file.
        metrics = folder / "model_metrics.json"
        if collection in ("model_metrics", "model_run") and metrics.exists():
            data = json.loads(metrics.read_text(encoding="utf-8"))
            if collection == "model_metrics":
                rows = [dict(m, chosen=(k == data.get("chosen_model")))
                        for k, m in data.get("models", {}).items()]
            else:
                rows = [{k: v for k, v in data.items() if k != "models"}]
            return pd.DataFrame(rows), _shown(metrics)
    return pd.DataFrame(), None


@st.cache_data(ttl=300, show_spinner=False)
def load(collection: str) -> pd.DataFrame:
    """One collection as a DataFrame, from MongoDB or the matching result file."""
    db = mongo_db()
    if db is not None:
        try:
            rows = list(db[collection].find({}, {"_id": 0, "_loaded_at": 0}))
            if rows:
                return pd.DataFrame(rows)
        except Exception:
            pass
    frame, _ = _from_files(collection)
    return frame


@st.cache_data(ttl=300, show_spinner=False)
def sample(collection: str) -> tuple[pd.DataFrame, str]:
    """
    Sample documents for a chart preview, and where they came from.

    Reads `jobmarket_sample` in MongoDB when load_samples.py has filled it,
    so the previews exercise the same MongoDB -> DataFrame path as the real
    charts. Without it, falls back to the same frames built in memory.
    """
    db = sample_db()
    if db is not None:
        try:
            rows = list(db[collection].find({}, {"_id": 0, "_sample": 0,
                                                 "_loaded_at": 0}))
            if rows:
                return pd.DataFrame(rows), f"MongoDB · {SAMPLE_DB}.{collection}"
        except Exception:
            pass
    import dummy

    return dummy.samples()[collection], "built in memory (dummy.py)"


def source_label() -> str:
    """Short text for the header: which source the numbers come from."""
    if mongo_db() is not None:
        return f"MongoDB · {MONGO_DB}"
    _, path = _from_files("headline")
    if path is None:
        return "no data found"
    return f"files · {Path(path).parent.as_posix()}/"


def loaded_at() -> str | None:
    """When the data was loaded into MongoDB, if that is the source."""
    db = mongo_db()
    if db is None:
        return None
    try:
        meta = db["meta"].find_one({"_id": "last_load"})
        if meta and meta.get("loaded_at"):
            return pd.Timestamp(meta["loaded_at"]).strftime("%d %b %Y, %H:%M UTC")
    except Exception:
        pass
    return None


def lakhs(value) -> str:
    """Annual rupees as ₹X.XL; missing or zero pay shows as n/a, never ₹0."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return "n/a"
    if pd.isna(v) or v == 0:
        return "n/a"
    return f"₹{v / 100000:.1f}L"
