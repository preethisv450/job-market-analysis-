"""
D9 — Reconcile your Hive skill counts against Pragna's MapReduce counts.

The timeline says "counts match, or differences explained". This script does
the comparison and, more usefully, suggests the likely cause for each class of
mismatch, so the conversation with Pragna starts from a diagnosis instead of
"the numbers are different".

    # after run_queries_local.py or after exporting the Hive table
    python3 src/reconcile_counts.py \
        --hive out/results/res_top_skills.csv \
        --mapreduce out/mr_skill_counts.tsv

Accepts CSV or TSV on either side and finds the skill and count columns by
name, so it does not care whether Pragna's reducer wrote a header.
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from config import DOCS_DIR


def load_counts(path: Path) -> dict[str, int]:
    """Read (skill, count) from CSV or TSV, with or without a header."""
    if not path.exists():
        raise SystemExit(f"No file at {path}")

    delimiter = "\t" if path.suffix.lower() in {".tsv", ".txt"} else ","
    counts: dict[str, int] = {}

    with path.open(encoding="utf-8") as fh:
        sample = fh.read(4096)
        fh.seek(0)
        has_header = any(
            token in sample.lower().split("\n")[0]
            for token in ("skill", "count", "posting")
        )
        reader = csv.reader(fh, delimiter=delimiter)
        header = next(reader, None) if has_header else None

        skill_idx, count_idx = 0, 1
        if header:
            lowered = [h.strip().lower() for h in header]
            for i, name in enumerate(lowered):
                if "skill" in name:
                    skill_idx = i
                    break
            # Take the FIRST genuine count column and stop. The old loop kept
            # overwriting, so in a header like
            #   skill,posting_count,pct_of_postings,avg_salary,salary_sample_size
            # pct_of_postings replaced posting_count and every Hive "count"
            # became a percentage - Sales read as 20 instead of 15,440.
            for i, name in enumerate(lowered):
                if i == skill_idx:
                    continue
                looks_like_count = "count" in name or "postings" in name
                is_decoy = any(bad in name for bad in
                               ("pct", "percent", "%", "sample", "avg", "mean"))
                if looks_like_count and not is_decoy:
                    count_idx = i
                    break

        for row in reader:
            if len(row) <= max(skill_idx, count_idx):
                continue
            skill = row[skill_idx].strip()
            if not skill:
                continue
            try:
                counts[skill] = int(float(row[count_idx]))
            except ValueError:
                continue

    return counts


def diagnose(skill: str, hive: int | None, mr: int | None) -> str:
    """The likely reason for one mismatch. This is the actual value of D9."""
    if mr is None:
        return (
            "Only Hive has it. Pragna's mapper probably does not canonicalise "
            "this spelling, or it appears only in rows her job filtered out."
        )
    if hive is None:
        return (
            "Only MapReduce has it. Likely a raw variant that src/skills.py "
            "folds into a canonical name, so check the dictionary mapping."
        )
    if hive == mr:
        return "Match."
    diff = hive - mr
    if diff > 0:
        return (
            f"Hive is higher by {diff}. Most likely her job counts each posting "
            "once per raw token while the cleaned array de-duplicates repeated "
            "skills within a posting."
        )
    return (
        f"MapReduce is higher by {abs(diff)}. Most likely the duplicate re-posts "
        "the D5 cleaning drops are still present in her input."
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hive", required=True, help="Hive res_top_skills export")
    ap.add_argument("--mapreduce", required=True, help="MapReduce part-r output")
    ap.add_argument("--tolerance", type=float, default=0.0,
                    help="percent difference treated as a match, e.g. 1.0")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    hive_counts = load_counts(Path(args.hive))
    mr_counts = load_counts(Path(args.mapreduce))

    all_skills = sorted(set(hive_counts) | set(mr_counts))
    rows = []
    matched = differing = hive_only = mr_only = 0

    for skill in all_skills:
        h = hive_counts.get(skill)
        m = mr_counts.get(skill)

        within_tolerance = False
        if h is not None and m is not None and args.tolerance > 0:
            base = max(h, m)
            within_tolerance = base > 0 and abs(h - m) / base * 100 <= args.tolerance

        if h is not None and m is not None and (h == m or within_tolerance):
            status = "match"
            matched += 1
        elif m is None:
            status = "only in Hive"
            hive_only += 1
        elif h is None:
            status = "only in MapReduce"
            mr_only += 1
        else:
            status = "count differs"
            differing += 1

        rows.append({
            "skill": skill,
            "hive_count": h if h is not None else "",
            "mapreduce_count": m if m is not None else "",
            "difference": (h or 0) - (m or 0),
            "status": status,
            "likely_cause": "" if status == "match" else diagnose(skill, h, m),
        })

    rows.sort(key=lambda r: abs(r["difference"]), reverse=True)

    total = len(all_skills)
    hive_total = sum(hive_counts.values())
    mr_total = sum(mr_counts.values())

    print("=" * 66)
    print("D9 RECONCILIATION: Hive vs MapReduce skill counts")
    print("=" * 66)
    print(f"  skills in Hive output          {len(hive_counts):,}")
    print(f"  skills in MapReduce output     {len(mr_counts):,}")
    print(f"  skills compared                {total:,}")
    print(f"  matching                       {matched:,} ({matched / max(total,1) * 100:.1f}%)")
    print(f"  counts differ                  {differing:,}")
    print(f"  only in Hive                   {hive_only:,}")
    print(f"  only in MapReduce              {mr_only:,}")
    print(f"  total mentions, Hive           {hive_total:,}")
    print(f"  total mentions, MapReduce      {mr_total:,}")
    if mr_total:
        print(f"  overall difference             {(hive_total - mr_total) / mr_total * 100:+.2f}%")
    print("=" * 66)

    mismatches = [r for r in rows if r["status"] != "match"]
    if mismatches:
        print(f"\nTop mismatches ({min(len(mismatches), 15)} of {len(mismatches)}):\n")
        for r in mismatches[:15]:
            print(f"  {r['skill']:<22} hive={r['hive_count'] or '-':<8} "
                  f"mr={r['mapreduce_count'] or '-':<8} {r['status']}")
            print(f"    {r['likely_cause']}")
    else:
        print("\nAll counts match. D9 is done; note the agreement in the report.")

    out_path = Path(args.out) if args.out else (DOCS_DIR / "d9-reconciliation.csv")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=["skill", "hive_count", "mapreduce_count", "difference",
                        "status", "likely_cause"],
        )
        writer.writeheader()
        writer.writerows(rows)

    print(f"\nWrote {out_path}")
    print("Open it in a spreadsheet, agree each explanation with Pragna, and "
          "paste the summary into the report's limitations section.")


if __name__ == "__main__":
    main()
