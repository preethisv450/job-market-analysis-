"""
Single place where the project decides what the dataset columns are called.

Why this file exists
--------------------
The Indian job-market CSVs on Kaggle (Naukri scrapes, LinkedIn scrapes,
"India job postings") all carry the same information under different header
names: "Job Title" / "job_title" / "title", "Key Skills" / "skills", and so on.
Every other script in this repo asks this module for a column instead of
hard-coding a header, so switching datasets is a one-file change.

Usage
-----
    from config import resolve_columns, C
    cols = resolve_columns(df.columns)     # pandas or Spark column list
    title_col = cols[C.TITLE]
"""

from __future__ import annotations

import re
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths. Everything is relative to the repo root so the scripts run the same
# on your laptop and on the cluster.
# ---------------------------------------------------------------------------

REPO_ROOT = Path(__file__).resolve().parents[1]

RAW_DIR = REPO_ROOT / "data" / "raw"
DOCS_DIR = REPO_ROOT / "data" / "docs"
OUT_DIR = REPO_ROOT / "out"
REPORT_DIR = REPO_ROOT / "report"

# The one CSV the project treats as the source of truth. Override with the
# JOBS_CSV environment variable if your file is named something else.
RAW_CSV_NAME = "jobs.csv"

# HDFS locations (D3 and D5 use these; keep them in step with hive_ddl.sql).
HDFS_RAW_DIR = "/user/hive/warehouse/jobs_raw"
HDFS_CLEAN_DIR = "/user/hive/warehouse/jobs_clean"
HIVE_DB = "jobmarket"


# ---------------------------------------------------------------------------
# Canonical column names used inside the code.
# ---------------------------------------------------------------------------

class C:
    """Canonical keys. Code refers to these, never to raw CSV headers."""

    JOB_ID = "job_id"
    TITLE = "job_title"
    COMPANY = "company"
    LOCATION = "location"
    SALARY_RAW = "salary_raw"
    EXPERIENCE_RAW = "experience_raw"
    SKILLS_RAW = "skills_raw"
    ROLE = "role"
    ROLE_CATEGORY = "role_category"
    INDUSTRY = "industry"
    FUNCTIONAL_AREA = "functional_area"
    POSTED_DATE = "posted_date"
    DESCRIPTION = "description"


# Aliases seen in the wild, lower-cased and stripped of punctuation.
# First match wins, so order matters: put the most specific alias first.
COLUMN_ALIASES: dict[str, list[str]] = {
    C.JOB_ID: ["uniq id", "unique id", "job id", "id", "jobid"],
    C.TITLE: ["job title", "jobtitle", "title", "position", "designation"],
    C.COMPANY: ["company", "company name", "employer", "organisation", "organization"],
    C.LOCATION: ["location", "job location", "city", "place"],
    C.SALARY_RAW: ["job salary", "salary", "salary range", "ctc", "pay", "compensation"],
    C.EXPERIENCE_RAW: [
        "job experience required",
        "experience required",
        "experience",
        "exp",
        "years of experience",
    ],
    C.SKILLS_RAW: ["key skills", "skills", "skill", "skills required", "tags"],
    C.ROLE: ["role", "job role"],
    C.ROLE_CATEGORY: ["role category", "rolecategory", "category"],
    C.INDUSTRY: ["industry", "industry type", "sector"],
    C.FUNCTIONAL_AREA: ["functional area", "department", "function"],
    C.POSTED_DATE: [
        "crawl timestamp",
        "posted date",
        "date posted",
        "posted",
        "date",
        "scraped date",
    ],
    C.DESCRIPTION: ["job description", "description", "jd", "about the job"],
}

# Columns the analytics genuinely cannot run without.
REQUIRED = [C.TITLE, C.SKILLS_RAW]

# Columns that are nice to have; their absence only disables one query.
OPTIONAL = [
    C.JOB_ID,
    C.COMPANY,
    C.LOCATION,
    C.SALARY_RAW,
    C.EXPERIENCE_RAW,
    C.ROLE,
    C.ROLE_CATEGORY,
    C.INDUSTRY,
    C.FUNCTIONAL_AREA,
    C.POSTED_DATE,
    C.DESCRIPTION,
]


def _normalise(name: str) -> str:
    """'Job  Experience_Required!' -> 'job experience required'."""
    cleaned = re.sub(r"[^a-z0-9]+", " ", str(name).lower())
    return cleaned.strip()


def resolve_columns(actual_columns) -> dict[str, str]:
    """
    Map canonical keys to the real header names in this dataset.

    Returns only the keys that were actually found, so callers can test
    `if C.SALARY_RAW in cols:` before building a salary query.
    """
    lookup = {_normalise(c): c for c in actual_columns}
    resolved: dict[str, str] = {}

    for canonical, aliases in COLUMN_ALIASES.items():
        for alias in aliases:
            if alias in lookup:
                resolved[canonical] = lookup[alias]
                break

    # Second pass: substring match for headers like "job_title_full".
    for canonical, aliases in COLUMN_ALIASES.items():
        if canonical in resolved:
            continue
        for alias in aliases:
            for norm, original in lookup.items():
                if alias in norm:
                    resolved[canonical] = original
                    break
            if canonical in resolved:
                break

    return resolved


def require(cols: dict[str, str], *keys: str) -> list[str]:
    """Raise a readable error if a script needs a column the dataset lacks."""
    missing = [k for k in keys if k not in cols]
    if missing:
        raise SystemExit(
            "Dataset is missing required column(s): "
            + ", ".join(missing)
            + "\nFound: "
            + ", ".join(sorted(cols.keys()))
            + "\nAdd the real header name to COLUMN_ALIASES in src/config.py."
        )
    return [cols[k] for k in keys]


def raw_csv_path() -> Path:
    """Where the raw CSV lives, honouring the JOBS_CSV override."""
    import os

    override = os.environ.get("JOBS_CSV")
    if override:
        return Path(override)
    return RAW_DIR / RAW_CSV_NAME


if __name__ == "__main__":
    # Quick self-check: python3 src/config.py
    import pandas as pd

    path = raw_csv_path()
    if not path.exists():
        raise SystemExit(f"No CSV at {path}. Put the dataset there or set JOBS_CSV.")
    head = pd.read_csv(path, nrows=5)
    cols = resolve_columns(head.columns)
    print(f"Columns in {path.name}: {list(head.columns)}\n")
    print("Resolved mapping:")
    for key in [*REQUIRED, *OPTIONAL]:
        print(f"  {key:<16} -> {cols.get(key, '(not found)')}")
    missing = [k for k in REQUIRED if k not in cols]
    print("\nStatus:", "OK" if not missing else f"MISSING REQUIRED: {missing}")
