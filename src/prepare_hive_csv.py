"""
D3 prerequisite — make the raw CSV safe for a Hive external table.

Hive splits text files on line breaks before the SERDE sees them; it has no
concept of a quoted field spanning lines. This dataset has 174,148 line breaks
for 97,929 records, because 11,367 postings carry a newline inside
jobDescription or title. Loaded raw, the external table reports ~174,147 rows,
mostly fragments, and every count after that is wrong.

    python3 src/prepare_hive_csv.py --drop-description
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
LINE_BREAKS = re.compile(r"[\r\n]+")
EXTRA_SPACE = re.compile(r"[ \t]{2,}")


def clean_field(value) -> str:
    """Flatten to one line; backslash is OpenCSVSerde's escape char, so drop it."""
    if value is None:
        return ""
    v = LINE_BREAKS.sub(" ", str(value)).replace("\\", "/")
    return EXTRA_SPACE.sub(" ", v).strip()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=str(REPO_ROOT / "data" / "raw" / "jobs.csv"))
    ap.add_argument("--output", default=str(REPO_ROOT / "data" / "raw" / "jobs_hive.csv"))
    ap.add_argument("--drop-description", action="store_true",
                    help="omit jobDescription; shrinks the file by about 80%")
    args = ap.parse_args()

    src, dst = Path(args.input), Path(args.output)
    if not src.exists():
        raise SystemExit(f"No CSV at {src}")

    csv.field_size_limit(sys.maxsize)
    print(f"Reading  {src}")

    with src.open(newline="", encoding="utf-8", errors="replace") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        width = len(header)

        drop_idx = None
        out_header = list(header)
        if args.drop_description:
            for i, name in enumerate(header):
                if name.strip().lower() in {"jobdescription", "job description", "description"}:
                    drop_idx, out_header = i, [h for j, h in enumerate(header) if j != i]
                    print(f"Dropping column '{name}'")
                    break

        dst.parent.mkdir(parents=True, exist_ok=True)
        with dst.open("w", newline="", encoding="utf-8") as out:
            writer = csv.writer(out, quoting=csv.QUOTE_ALL, lineterminator="\n")
            writer.writerow(out_header)

            records = repaired = ragged = 0
            for row in reader:
                if len(row) != width:
                    ragged += 1
                    row = (row + [""] * width)[:width]
                if any("\n" in f or "\r" in f for f in row):
                    repaired += 1
                cleaned = [clean_field(f) for f in row]
                if drop_idx is not None:
                    cleaned = [f for j, f in enumerate(cleaned) if j != drop_idx]
                writer.writerow(cleaned)
                records += 1

    with dst.open("rb") as fh:
        lines = sum(c.count(b"\n") for c in iter(lambda: fh.read(1 << 20), b""))

    print(f"Wrote    {dst}\n")
    print(f"  records written        {records:,}")
    print(f"  rows with line breaks  {repaired:,}  (flattened to one line each)")
    print(f"  ragged rows padded     {ragged:,}")
    print(f"  lines in output file   {lines:,}  (expect {records + 1:,})")
    print(f"  size                   {src.stat().st_size/1e6:.1f} MB -> "
          f"{dst.stat().st_size/1e6:.1f} MB\n")

    if lines != records + 1:
        raise SystemExit(
            f"FAILED: {lines:,} lines for {records:,} records. Do not load this "
            "into Hive; the D3 row count check would fail."
        )

    print("OK: one record per line. Safe to load into HDFS.")
    print(f"\nThe number Hive must return is {records:,}.")


if __name__ == "__main__":
    main()
