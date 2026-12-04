#!/usr/bin/env python3
"""
MapReduce reducer (Hadoop Streaming), also used as the combiner: sum the counts per key.

Input: "key<TAB>count" lines, sorted by key (Hadoop's shuffle guarantees that
all lines for one key arrive together, in order).
Output: "key<TAB>total" once per key.

The count is the last field, so a key can itself hold tabs: D7's role x city
job emits "role<TAB>city<TAB>1" and sets stream.num.map.output.key.fields=2.

Summing is associative, so the same program runs as the combiner on each map
task's output first: (Python, 1) x 4,000 leaves the mapper as one
(Python, 4000) line, which is what keeps the shuffle small.
"""

import sys

current, total = None, 0
for line in sys.stdin:
    key, _, value = line.rstrip("\n").rpartition("\t")
    if not key:
        continue
    if key != current:
        if current is not None:
            sys.stdout.write(f"{current}\t{total}\n")
        current, total = key, 0
    total += int(value or 0)

if current is not None:
    sys.stdout.write(f"{current}\t{total}\n")
