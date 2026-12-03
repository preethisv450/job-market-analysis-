"""
D1 — Build the data dictionary.

Reads the raw CSV, works out the type, fill rate, cardinality and an example
value for every column, and writes data/docs/data-dictionary.md.

    python3 src/make_data_dictionary.py
    python3 src/make_data_dictionary.py --rows 50000      # bigger sample

The "meaning" column is written by hand in MEANINGS below rather than guessed,
because a data dictionary whose descriptions are machine-generated is not a
data dictionary. Add a line to MEANINGS for any column your dataset has that
is not listed; anything missing is marked TODO in the output so the gap is
visible instead of silent.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

import pandas as pd

from config import C, DOCS_DIR, raw_csv_path, resolve_columns

MEANINGS: dict[str, str] = {
    C.JOB_ID: "Unique identifier for the posting, used to de-duplicate.",
    C.TITLE: "Job title as advertised. Free text, inconsistent casing.",
    C.COMPANY: "Hiring company or the consultancy posting on its behalf.",
    C.LOCATION: "Advertised work location. May hold several cities separated by commas.",
    C.SALARY_RAW: "Advertised pay as free text, including 'Not Disclosed'. Parsed by src/parse_rules.py.",
    C.EXPERIENCE_RAW: "Required experience as free text, usually a range in years.",
    C.SKILLS_RAW: "Skills required, usually delimited. Canonicalised by src/skills.py.",
    C.ROLE: "Specific role name assigned by the job board.",
    C.ROLE_CATEGORY: "Broader grouping the board places the role in.",
    C.INDUSTRY: "Industry of the hiring company.",
    C.FUNCTIONAL_AREA: "Department or function the role sits in.",
    C.POSTED_DATE: "When the posting was published or crawled.",
    C.DESCRIPTION: "Full job description text.",
}

# Meanings for columns this dataset carries that have no canonical mapping.
# Keyed by the raw header. Verify these against your own copy of the data
# before you submit; they were read off the values, not off a spec sheet.
RAW_COLUMN_MEANINGS: dict[str, str] = {
    "currency": "Currency of the salary figures. Effectively constant (INR).",
    "jobUploaded": "Age of the posting as relative text ('6 Days Ago'), not an absolute date. No scrape date is given, so it cannot be converted to a calendar date.",
    "companyId": "The job board's internal identifier for the company. Use it, not the name, to count distinct employers.",
    "ReviewsCount": "Number of employee reviews the company has on the board. A property of the company, not the job.",
    "AggregateRating": "The company's average employee rating out of 5. A property of the company, not the job.",
    "minimumSalary": "The board's own parsed lower bound, annual INR. WARNING: undisclosed pay is stored as 0.0, not null.",
    "maximumSalary": "The board's own parsed upper bound, annual INR. Same 0.0-for-undisclosed problem.",
    "minimumExperience": "The board's own parsed lower bound of required experience, in years.",
    "maximumExperience": "The board's own parsed upper bound of required experience, in years.",
}

ANALYTICS_USE: dict[str, str] = {
    C.TITLE: "Grouping key for average salary by role (D7)",
    C.LOCATION: "Grouping key for postings by city (D7)",
    C.SALARY_RAW: "Target variable for the MLlib model (D11-D13)",
    C.EXPERIENCE_RAW: "Feature and the D8 experience-band grouping",
    C.SKILLS_RAW: "Source of the D6 skill counts and the D14 skill graph",
    C.INDUSTRY: "Secondary feature for the salary model",
    C.POSTED_DATE: "Trend line on the dashboard",
}


def infer_type(series: pd.Series) -> str:
    """Report the type the analytics will actually treat it as."""
    non_null = series.dropna()
    if non_null.empty:
        return "empty"
    if pd.api.types.is_numeric_dtype(series):
        return "integer" if (non_null % 1 == 0).all() else "decimal"
    sample = non_null.astype(str)
    if sample.str.len().max() > 200:
        return "long text"
    try:
        parsed = pd.to_datetime(sample.head(200), errors="raise", format="mixed")
        if parsed.notna().all():
            return "datetime (as string)"
    except Exception:
        pass
    return "string"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=20000, help="rows to sample")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    path = raw_csv_path()
    if not path.exists():
        raise SystemExit(f"No CSV at {path}. Put the dataset there or set JOBS_CSV.")

    print(f"Reading {path} (first {args.rows:,} rows)...")
    df = pd.read_csv(path, nrows=args.rows, low_memory=False)
    # Count real CSV records, not lines. Job descriptions contain embedded
    # newlines, so `wc -l` overstates this dataset by about 78%.
    total_rows = len(pd.read_csv(path, usecols=[0], low_memory=False))

    cols = resolve_columns(df.columns)
    canonical_of = {real: canon for canon, real in cols.items()}

    lines: list[str] = []
    lines.append("# Data dictionary — Indian job market dataset\n")
    lines.append(
        f"Source file `{path.name}` · {total_rows:,} rows · {len(df.columns)} columns · "
        f"profiled on a {min(args.rows, total_rows):,}-row sample · "
        f"generated {datetime.now(timezone.utc):%Y-%m-%d} by `src/make_data_dictionary.py`\n"
    )
    lines.append(
        "Column names in this dataset are mapped to the canonical names the code uses "
        "in `src/config.py`. Every script refers to the canonical name, so a different "
        "source CSV only needs a change there.\n"
    )

    lines.append("| # | Column | Canonical name | Type | Filled | Distinct | Example | Meaning | Used for |")
    lines.append("|---|--------|----------------|------|--------|----------|---------|---------|----------|")

    for i, col in enumerate(df.columns, start=1):
        series = df[col]
        canon = canonical_of.get(col, "")
        filled = series.notna().mean() * 100
        distinct = series.nunique(dropna=True)
        example = ""
        non_null = series.dropna()
        if not non_null.empty:
            example = str(non_null.iloc[0])[:60].replace("|", "\\|").replace("\n", " ")
        meaning = MEANINGS.get(canon) or RAW_COLUMN_MEANINGS.get(
            col, "TODO — describe this column"
        )
        used_for = ANALYTICS_USE.get(canon, "—")
        lines.append(
            f"| {i} | `{col}` | {canon or '—'} | {infer_type(series)} | {filled:.1f}% | "
            f"{distinct:,} | {example} | {meaning} | {used_for} |"
        )

    missing_required = [k for k in (C.TITLE, C.SKILLS_RAW) if k not in cols]
    lines.append("\n## Readiness check\n")
    if missing_required:
        lines.append(
            f"**Blocked.** The dataset has no column mapping to {', '.join(missing_required)}. "
            "Add the real header to `COLUMN_ALIASES` in `src/config.py` before continuing.\n"
        )
    else:
        lines.append("All columns the analytics requires are present.\n")

    optional_missing = [
        k for k in (C.SALARY_RAW, C.EXPERIENCE_RAW, C.LOCATION, C.POSTED_DATE) if k not in cols
    ]
    if optional_missing:
        lines.append(
            "Absent optional columns and the consequence: "
            + "; ".join(
                {
                    C.SALARY_RAW: "no salary model (D11-D13) and no salary queries (D7)",
                    C.EXPERIENCE_RAW: "no experience-band analysis (D8)",
                    C.LOCATION: "no city breakdown (D7)",
                    C.POSTED_DATE: "no trend chart on the dashboard",
                }[k]
                for k in optional_missing
            )
            + ".\n"
        )

    out_path = args.out or (DOCS_DIR / "data-dictionary.md")
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")

    print(f"Wrote {out_path}")
    print(f"{len(df.columns)} columns documented, {total_rows:,} rows in the source file")
    if missing_required:
        print(f"WARNING: missing required columns {missing_required}")


if __name__ == "__main__":
    main()
