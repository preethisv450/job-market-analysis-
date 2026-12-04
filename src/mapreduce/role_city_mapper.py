#!/usr/bin/env python3
"""
D7 MapReduce mapper (Hadoop Streaming): one posting in, (role, 1), (city, 1)
or (role, city, 1) out, depending on COUNT_BY.

Input: the cleaned postings from D6 job 1, "jobId<TAB>csv line" (INPUT_KEYED=1),
or the raw Hive-safe CSV.
Output, with the reducer summing the trailing 1s:
    COUNT_BY=role       "Senior Software Engineer<TAB>1"
    COUNT_BY=city       "Bengaluru<TAB>1"
    COUNT_BY=role_city  "Senior Software Engineer<TAB>Bengaluru<TAB>1"
                        (two key fields: stream.num.map.output.key.fields=2)

Titles and cities are normalised with src/normalise.py, the same rules the
Spark cleaning used to build job_title_norm and city in the D5 Parquet, so
"SR. Software Engg-II" and "Senior Software Engineer" count as one role and
"Bangalore" and "Bengaluru" as one city. Postings with no city are not
emitted for city keys, as in Hive's `WHERE city IS NOT NULL`; they are counted.

Environment (set with -cmdenv by src/mr_role_city_counts.py):
    COUNT_BY      role | city | role_city
    TITLE_COL     column position of title in the CSV
    LOCATION_COL  column position of location
    INPUT_KEYED   "1" when each line starts with "key<TAB>"

Progress is reported as Hadoop counters (group "D7 mapper") via stderr.
"""

import csv
import os
import sys

sys.path.insert(0, os.getcwd())  # -files puts normalise.py in the task's working dir
from normalise import blank_to_null, first_city, normalise_title  # noqa: E402

csv.field_size_limit(sys.maxsize)

COUNT_BY = os.environ.get("COUNT_BY", "role")
TITLE_COL = int(os.environ.get("TITLE_COL", "0"))
LOCATION_COL = int(os.environ.get("LOCATION_COL", "8"))
KEYED = os.environ.get("INPUT_KEYED") == "1"
if COUNT_BY not in ("role", "city", "role_city"):
    sys.exit(f"COUNT_BY must be role, city or role_city, not {COUNT_BY!r}")

counters = {"postings": 0, "header lines": 0, "malformed lines": 0,
            "postings with no role": 0, "postings with no city": 0, "keys emitted": 0}

for line in sys.stdin:
    line = line.rstrip("\n")
    if KEYED:
        line = line.partition("\t")[2]
    row = next(csv.reader([line]), [])
    if len(row) <= max(TITLE_COL, LOCATION_COL):
        counters["malformed lines"] += 1
        continue
    if row[TITLE_COL] == "title":
        counters["header lines"] += 1
        continue
    counters["postings"] += 1

    role = normalise_title(blank_to_null(row[TITLE_COL])) or None
    city = first_city(blank_to_null(row[LOCATION_COL]))
    if role is None:
        counters["postings with no role"] += 1
    if city is None:
        counters["postings with no city"] += 1

    if COUNT_BY == "role":
        key = role
    elif COUNT_BY == "city":
        key = city
    else:
        key = f"{role}\t{city}" if role and city else None
    if key:
        sys.stdout.write(f"{key}\t1\n")
        counters["keys emitted"] += 1

for name, value in counters.items():
    sys.stderr.write(f"reporter:counter:D7 mapper,{name},{value}\n")
