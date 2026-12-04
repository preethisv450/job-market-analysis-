#!/usr/bin/env python3
"""
D6 MapReduce job 2, mapper (Hadoop Streaming): one posting in, (skill, 1) out per skill.

Input: one posting per line as quoted CSV. Either the cleaned postings from
job 1 ("jobId<TAB>csv line", set INPUT_KEYED=1) or the raw Hive-safe CSV.
Output: "skill<TAB>1" for each canonical skill on the posting.

Skills are extracted with the same src/skills.py the Spark cleaning job uses,
shipped to every task with `-files`, so "JS", "Java Script" and "javascript"
all count as JavaScript here too. A posting lists each skill once
(extract_skills de-duplicates), so the summed count is a count of postings.

Environment (set with -cmdenv by src/mr_skill_counts.py):
    SKILLS_COL    column position of tagsAndSkills in the CSV
    INPUT_KEYED   "1" when each line starts with "key<TAB>"

Progress is reported as Hadoop counters (group "D6 mapper") via stderr.
"""

import csv
import os
import sys

sys.path.insert(0, os.getcwd())  # -files puts skills.py in the task's working dir
from skills import extract_skills  # noqa: E402

csv.field_size_limit(sys.maxsize)

SKILLS_COL = int(os.environ.get("SKILLS_COL", "5"))
KEYED = os.environ.get("INPUT_KEYED") == "1"

counters = {"postings": 0, "header lines": 0, "malformed lines": 0,
            "postings with no skill": 0, "skills emitted": 0}

for line in sys.stdin:
    line = line.rstrip("\n")
    if KEYED:
        line = line.partition("\t")[2]
    row = next(csv.reader([line]), [])
    if len(row) <= SKILLS_COL:
        counters["malformed lines"] += 1
        continue
    if row[SKILLS_COL] == "tagsAndSkills":
        counters["header lines"] += 1
        continue
    counters["postings"] += 1
    skills = extract_skills(row[SKILLS_COL])
    if not skills:
        counters["postings with no skill"] += 1
    for skill in skills:
        sys.stdout.write(f"{skill}\t1\n")
    counters["skills emitted"] += len(skills)

for name, value in counters.items():
    sys.stderr.write(f"reporter:counter:D6 mapper,{name},{value}\n")
