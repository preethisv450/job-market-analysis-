#!/usr/bin/env python3
"""
D6 MapReduce job 1, mapper: keep the cleaned postings, keyed by job ID.

Input: the Hive-safe CSV in HDFS, one quoted record per line.
Output: "jobId<TAB>original line" for every row whose job ID is in KEEP_IDS,
the list of job IDs the D4 cleaning kept (shipped to each task with -files).

Keying by job ID sends every copy of a posting to the same reducer, which
keeps exactly one. Doing that in the mapper instead would miss copies that
fall in different input splits.

Environment: JOBID_COL (column position), KEEP_IDS (file name in the task dir).
"""

import csv
import os
import sys

csv.field_size_limit(sys.maxsize)
ID_COL = int(os.environ.get("JOBID_COL", "1"))

with open(os.environ.get("KEEP_IDS", "clean_job_ids.txt"), encoding="utf-8") as fh:
    keep = {line.strip() for line in fh if line.strip()}

read = kept = dropped = 0
for line in sys.stdin:
    line = line.rstrip("\n")
    row = next(csv.reader([line]), [])
    if len(row) <= ID_COL or row[ID_COL].strip() == "jobId":
        continue
    read += 1
    job_id = row[ID_COL].strip()
    if job_id in keep:
        kept += 1
        sys.stdout.write(f"{job_id}\t{line}\n")
    else:
        dropped += 1

sys.stderr.write(f"reporter:counter:D6 dedupe,postings read,{read}\n")
sys.stderr.write(f"reporter:counter:D6 dedupe,rows of cleaned postings,{kept}\n")
sys.stderr.write(f"reporter:counter:D6 dedupe,rows removed by cleaning,{dropped}\n")
