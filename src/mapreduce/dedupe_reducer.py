#!/usr/bin/env python3
"""
D6 MapReduce job 1, reducer: one row per job ID.

Input: "jobId<TAB>line", sorted by jobId. Output: "jobId<TAB>line" once per ID.

When an ID has more than one row, keep the row that is first by
(title, company, location, experience, salary), the same tie-break the D4
cleaning uses, so MapReduce and Spark keep the same row.
"""

import csv
import os
import sys

csv.field_size_limit(sys.maxsize)
# title, companyName, location, experience, salary in the Hive-safe CSV
ORDER_COLS = [int(c) for c in os.environ.get("ORDER_COLS", "0,4,8,6,7").split(",")]


def sort_key(line: str):
    row = next(csv.reader([line]), [])
    # Spark sorts NULLs last; an empty field is NULL after cleaning.
    return tuple((1, "") if i >= len(row) or not row[i].strip() else (0, row[i].strip())
                 for i in ORDER_COLS)


current, lines = None, []
ids = repeated = 0


def flush():
    global ids, repeated
    if current is None:
        return
    ids += 1
    repeated += len(lines) - 1
    best = min(lines, key=sort_key)
    sys.stdout.write(f"{current}\t{best}\n")


for raw in sys.stdin:
    key, _, line = raw.rstrip("\n").partition("\t")
    if key != current:
        flush()
        current, lines = key, []
    lines.append(line)
flush()

sys.stderr.write(f"reporter:counter:D6 dedupe,job IDs written,{ids}\n")
sys.stderr.write(f"reporter:counter:D6 dedupe,repeated rows dropped,{repeated}\n")
