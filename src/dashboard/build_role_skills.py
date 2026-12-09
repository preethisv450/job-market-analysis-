"""
Build role_skill_counts for the Career fit view ("Jobs that fit you").

One row per (role, skill): how many of the role's postings ask for the skill,
and how many postings the role has. Built from the job titles and skills in
salary_predictions, so run it where the full data is (MongoDB with the D13
predictions loaded), then commit the CSV so every laptop gets the list:

    python3 src/dashboard/build_role_skills.py
    python3 src/dashboard/build_role_skills.py --csv path/to/salary_predictions.csv

Writes data/docs/results/role_skill_counts.csv (a few hundred KB). The
dashboard reads it on its own; no other step is needed. The Hive query in
data/docs/dashboard/career-tools.md gives the same table from jobs_clean.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

OUT = HERE.parents[1] / "data" / "docs" / "results" / "role_skill_counts.csv"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", help="a salary_predictions CSV export instead of MongoDB")
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args()

    import pandas as pd
    import career
    import store

    if args.csv:
        frame = pd.read_csv(args.csv, dtype={"job_id": str})

        def load(name):
            return frame if name == "salary_predictions" else pd.DataFrame()
    else:
        def load(name):
            # build from the postings even if an older role_skill_counts exists
            return pd.DataFrame() if name == "role_skill_counts" else store.load(name)

    table, source = career.role_table(load)
    if table.empty:
        print(f"No roles with {career.MIN_ROLE_POSTINGS}+ postings in {source or 'the data'}. "
              "Is MongoDB running with salary_predictions loaded (D13)? "
              "Or pass --csv with a full export.")
        return 1
    if "sample" in source:
        print(f"Warning: built from {source}, the 2,000-row sample, not the full data.")
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    table.sort_values(["role_postings", "role", "postings"],
                      ascending=[False, True, False]).to_csv(out, index=False)
    roles = table["role"].nunique()
    print(f"Wrote {out}: {roles} roles, {len(table):,} rows, from {source}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
