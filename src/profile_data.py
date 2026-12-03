"""
D2 — Data profiling: missing values, duplicates, and every salary and
experience format that appears, with counts.

    python3 src/profile_data.py
    python3 src/profile_data.py --rows 0        # whole file, no sampling

Writes data/docs/data-quality-notes.md and prints the headline numbers. The
format tables are the useful part: they tell you which parsing rules D4 has to
cover and, afterwards, what share of rows each rule caught.
"""

from __future__ import annotations

import argparse
import re
from collections import Counter
from datetime import datetime, timezone

import pandas as pd

from config import C, DOCS_DIR, raw_csv_path, resolve_columns
from parse_rules import parse_salary, parse_experience


def shape_of(text) -> str:
    """
    Reduce a value to its format signature so variants collapse into groups.

    '2,00,000 - 4,00,000 PA.'  -> '9,99,999 - 9,99,999 AA.'
    'Not Disclosed by Recruiter' -> 'Aaa Aaaaaaaaa aa Aaaaaaaaa'
    """
    if pd.isna(text):
        return "(null)"
    s = str(text).strip()
    if not s:
        return "(empty)"
    out = []
    for ch in s[:40]:
        if ch.isdigit():
            out.append("9")
        elif ch.isalpha():
            out.append("A" if ch.isupper() else "a")
        else:
            out.append(ch)
    # Squeeze runs so '99999' and '999999' group together by pattern, not length
    return re.sub(r"(9|a|A)\1{2,}", lambda m: m.group(1) * 3, "".join(out))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=0, help="0 means read the whole file")
    args = ap.parse_args()

    path = raw_csv_path()
    if not path.exists():
        raise SystemExit(f"No CSV at {path}. Put the dataset there or set JOBS_CSV.")

    read_kwargs = {"low_memory": False}
    if args.rows:
        read_kwargs["nrows"] = args.rows

    print(f"Reading {path}...")
    df = pd.read_csv(path, **read_kwargs)
    cols = resolve_columns(df.columns)
    n = len(df)

    lines: list[str] = []
    lines.append("# Data quality notes\n")
    lines.append(
        f"Source `{path.name}` · {n:,} rows · {len(df.columns)} columns · "
        f"generated {datetime.now(timezone.utc):%Y-%m-%d} by `src/profile_data.py`\n"
    )

    # ---------------- Missing values ----------------
    lines.append("## Missing values per column\n")
    lines.append("| Column | Nulls | % null | Blank strings | Effectively missing % |")
    lines.append("|--------|-------|--------|---------------|-----------------------|")
    missing_summary = {}
    for col in df.columns:
        nulls = int(df[col].isna().sum())
        blanks = 0
        if df[col].dtype == object:
            blanks = int((df[col].astype(str).str.strip() == "").sum())
        eff = (nulls + blanks) / n * 100 if n else 0
        missing_summary[col] = eff
        lines.append(f"| `{col}` | {nulls:,} | {nulls / n * 100:.1f}% | {blanks:,} | {eff:.1f}% |")

    worst = sorted(missing_summary.items(), key=lambda kv: kv[1], reverse=True)[:3]
    lines.append(
        "\nMost incomplete columns: "
        + ", ".join(f"`{c}` at {p:.1f}%" for c, p in worst if p > 0)
        + ".\n"
        if any(p > 0 for _c, p in worst)
        else "\nNo column has missing values.\n"
    )

    # ---------------- Duplicates ----------------
    lines.append("## Duplicate rows\n")
    full_dupes = int(df.duplicated().sum())
    lines.append(f"- Fully identical rows: **{full_dupes:,}** ({full_dupes / n * 100:.2f}%)")

    if C.JOB_ID in cols:
        id_col = cols[C.JOB_ID]
        id_dupes = int(df.duplicated(subset=[id_col]).sum())
        lines.append(f"- Repeated `{id_col}`: **{id_dupes:,}**")

    dedupe_keys = [cols[k] for k in (C.TITLE, C.COMPANY, C.LOCATION) if k in cols]
    if len(dedupe_keys) >= 2:
        key_dupes = int(df.duplicated(subset=dedupe_keys).sum())
        lines.append(
            f"- Same {' + '.join(f'`{k}`' for k in dedupe_keys)}: **{key_dupes:,}** "
            f"({key_dupes / n * 100:.2f}%) — these are the re-posts the cleaning job drops."
        )
    lines.append("")

    # ---------------- Salary formats ----------------
    if C.SALARY_RAW in cols:
        sal_col = cols[C.SALARY_RAW]
        shapes = Counter(df[sal_col].map(shape_of))
        lines.append(f"## Salary formats in `{sal_col}`\n")
        lines.append(f"{df[sal_col].nunique(dropna=True):,} distinct raw values collapse into "
                     f"{len(shapes):,} format patterns. Top 15:\n")
        lines.append("| Format pattern | Rows | % | Example |")
        lines.append("|----------------|------|---|---------|")
        for pattern, count in shapes.most_common(15):
            example = ""
            match = df[df[sal_col].map(shape_of) == pattern][sal_col].dropna()
            if not match.empty:
                example = str(match.iloc[0])[:40].replace("|", "\\|")
            lines.append(f"| `{pattern}` | {count:,} | {count / n * 100:.1f}% | {example} |")

        parsed = df[sal_col].map(lambda v: parse_salary(v).salary_flag)
        flags = Counter(parsed)
        lines.append("\n### How the D4 rules handle them\n")
        lines.append("| Outcome | Rows | % |")
        lines.append("|---------|------|---|")
        for flag, count in flags.most_common():
            lines.append(f"| {flag} | {count:,} | {count / n * 100:.1f}% |")
        usable = flags.get("parsed", 0)
        lines.append(
            f"\n**{usable:,} rows ({usable / n * 100:.1f}%) have a usable salary.** "
            "That is the population the MLlib model in D11-D13 trains on; the rest are "
            "NULL and excluded rather than zero-filled.\n"
        )
    else:
        lines.append("## Salary\n\nNo salary column found, so D7 salary queries and the "
                     "D11-D13 model cannot run on this dataset.\n")

    # ---------------- Experience formats ----------------
    if C.EXPERIENCE_RAW in cols:
        exp_col = cols[C.EXPERIENCE_RAW]
        shapes = Counter(df[exp_col].map(shape_of))
        lines.append(f"## Experience formats in `{exp_col}`\n")
        lines.append(f"{df[exp_col].nunique(dropna=True):,} distinct raw values, "
                     f"{len(shapes):,} format patterns. Top 10:\n")
        lines.append("| Format pattern | Rows | % | Example |")
        lines.append("|----------------|------|---|---------|")
        for pattern, count in shapes.most_common(10):
            example = ""
            match = df[df[exp_col].map(shape_of) == pattern][exp_col].dropna()
            if not match.empty:
                example = str(match.iloc[0])[:40].replace("|", "\\|")
            lines.append(f"| `{pattern}` | {count:,} | {count / n * 100:.1f}% | {example} |")

        flags = Counter(df[exp_col].map(lambda v: parse_experience(v).exp_flag))
        lines.append("\n### How the D4 rules handle them\n")
        lines.append("| Outcome | Rows | % |")
        lines.append("|---------|------|---|")
        for flag, count in flags.most_common():
            lines.append(f"| {flag} | {count:,} | {count / n * 100:.1f}% |")
        lines.append("")

    # ---------------- Skills ----------------
    if C.SKILLS_RAW in cols:
        from skills import extract_skills

        sk_col = cols[C.SKILLS_RAW]
        sample = df[sk_col].dropna().head(5000)
        extracted = sample.map(extract_skills)
        empty = int((extracted.map(len) == 0).sum())
        lines.append(f"## Skills column `{sk_col}`\n")
        lines.append(f"- Rows with a skills value: {df[sk_col].notna().sum():,}")
        lines.append(f"- Average skills per posting (5k sample): {extracted.map(len).mean():.1f}")
        lines.append(
            f"- Rows where the dictionary matched nothing: {empty:,} of {len(sample):,} "
            f"({empty / max(len(sample), 1) * 100:.1f}%) — mostly non-technical postings. "
            "If this is high and the postings are technical, add the missing spellings to "
            "`SKILL_DICTIONARY` in `src/skills.py`."
        )
        lines.append("")

    # ---------------- Actions ----------------
    lines.append("## What the cleaning job must therefore do\n")
    lines.append("1. Drop fully duplicate rows and repeated title+company+location re-posts.")
    lines.append("2. Parse salary and experience with `src/parse_rules.py`; leave undisclosed values NULL.")
    lines.append("3. Canonicalise skills with `src/skills.py` and store them as an array column.")
    lines.append("4. Trim whitespace and normalise casing on title, company and location.")
    lines.append("5. Write Parquet partitioned for Hive, so the external table reads it directly.\n")

    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = DOCS_DIR / "data-quality-notes.md"
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")

    print(f"\nWrote {out_path}")
    print(f"Rows: {n:,} | fully duplicate: {full_dupes:,}")
    if C.SALARY_RAW in cols:
        usable = Counter(df[cols[C.SALARY_RAW]].map(lambda v: parse_salary(v).salary_flag)).get("parsed", 0)
        print(f"Usable salary rows: {usable:,} ({usable / n * 100:.1f}%)")


if __name__ == "__main__":
    main()
