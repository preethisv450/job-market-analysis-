"""
D14 — Skill pairs for co-occurrence, in Spark on YARN.

    source cluster/env.sh && bash cluster/start_cluster.sh
    spark-submit src/skill_pairs_spark.py

Reads the D5 Parquet from HDFS and counts, for every two skills, how many postings ask
for both: the edge list of the skill co-occurrence graph (Preethi's GraphX and PageRank
work in D14-D15, and the MongoDB graph export in D15).

Pairs are made inside each posting, not by joining the postings to themselves. The
skills array is already sorted and de-duplicated (src/skills.py), so the pairs of one
posting are "each skill with every skill after it", a higher-order function on the
array. That touches only the pairs it keeps and needs one shuffle, the groupBy. The
self-join on job_id in src/skill_graph.py pairs every skill with every skill of the
posting first, and once the data is past Spark's broadcast limit it shuffles both sides
of the join as well. Both give the same table, which check 4 shows.

Columns are those of Preethi's skill_edges.csv, so her graph code and the dashboard
read either:

    skill_a, skill_b       the pair, skill_a < skill_b, each pair once
    cooccurrence           postings that ask for both
    count_a, count_b       postings that ask for each (among postings with 2+ skills)
    lift, pmi              together vs. what their popularity predicts (lift 2 = twice)
    conf_a_to_b / b_to_a   share of the postings asking for A that also ask for B

Writes:
  * /user/hive/warehouse/skill_pairs            every pair, Parquet, for Hive and GraphX
  * data/samples/skill_pairs_sample.csv         Preethi's sample, written first
  * out/skill_pairs.csv, data/docs/results/skill_pairs.csv
                                                pairs seen in >= 5 postings (graph-ready)
  * data/docs/d14-skill-pairs.md                the D14 report
"""

from __future__ import annotations

import argparse
import csv
import math
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT

HDFS_OUT = "/user/hive/warehouse/skill_pairs"
HDFS_MR_SKILLS = "/user/hive/warehouse/mr_skill_counts"
MIN_COUNT = 5          # Preethi's skill_graph.py default: rarer pairs are noise for the graph
SAMPLE_ROWS = 200
COLUMNS = ["skill_a", "skill_b", "cooccurrence", "count_a", "count_b",
           "lift", "pmi", "conf_a_to_b", "conf_b_to_a"]
OLD_EDGES = REPO_ROOT / "data" / "docs" / "results" / "skill_edges.csv"   # Preethi's earlier run

# The pairs of one posting: skill i with every skill after it. Needs 2+ skills; with one,
# sequence(1, 0) would count down and invent a pair.
PAIRS_SQL = """
flatten(transform(sequence(1, size(skills) - 1), i ->
    transform(slice(skills, i + 1, size(skills) - i),
              b -> named_struct('skill_a', skills[i - 1], 'skill_b', b))))
"""


def multi_skill(pq: DataFrame) -> DataFrame:
    """Postings with two or more skills: the only ones that can make a pair."""
    return pq.select("job_id", F.array_sort("skills").alias("skills")).filter(F.size("skills") >= 2)


def pair_counts(postings: DataFrame) -> DataFrame:
    """(skill_a, skill_b, cooccurrence) for every pair, one shuffle."""
    return (postings.select(F.explode(F.expr(PAIRS_SQL)).alias("p"))
                    .groupBy(F.col("p.skill_a").alias("skill_a"), F.col("p.skill_b").alias("skill_b"))
                    .agg(F.count(F.lit(1)).alias("cooccurrence")))


def with_scores(pairs: DataFrame, postings: DataFrame, n: int) -> DataFrame:
    """Add count_a/count_b, lift, PMI and confidence; same formulas as skill_graph.py."""
    counts = postings.select(F.explode("skills").alias("skill")).groupBy("skill").agg(
        F.count(F.lit(1)).alias("postings"))
    ca = counts.select(F.col("skill").alias("skill_a"), F.col("postings").alias("count_a"))
    cb = counts.select(F.col("skill").alias("skill_b"), F.col("postings").alias("count_b"))
    p_a, p_b = F.col("count_a") / F.lit(n), F.col("count_b") / F.lit(n)
    p_ab = F.col("cooccurrence") / F.lit(n)
    return (pairs.join(F.broadcast(ca), "skill_a").join(F.broadcast(cb), "skill_b")
                 .withColumn("lift", F.round(p_ab / (p_a * p_b), 3))
                 .withColumn("pmi", F.round(F.log(p_ab / (p_a * p_b)), 3))
                 .withColumn("conf_a_to_b", F.round(F.col("cooccurrence") / F.col("count_a"), 3))
                 .withColumn("conf_b_to_a", F.round(F.col("cooccurrence") / F.col("count_b"), 3))
                 .select(*COLUMNS)
                 .orderBy(F.desc("cooccurrence"), "skill_a", "skill_b"))


def exchanges(df: DataFrame) -> int:
    """Shuffles in the physical plan (broadcasts are not shuffles)."""
    plan = df._jdf.queryExecution().executedPlan().toString()
    return sum(1 for line in plan.splitlines() if "Exchange hashpartitioning" in line
               or "Exchange rangepartitioning" in line)


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows({k: r[k] for k in COLUMNS} for r in rows)


def read_old_edges(path: Path) -> dict[tuple[str, str], dict]:
    if not path.exists():
        return {}
    with open(path, encoding="utf-8") as fh:
        return {(r["skill_a"], r["skill_b"]): r for r in csv.DictReader(fh)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--output", default=f"hdfs://{HDFS_OUT}")
    ap.add_argument("--min-count", type=int, default=MIN_COUNT)
    ap.add_argument("--sample", default=str(REPO_ROOT / "data" / "samples" / "skill_pairs_sample.csv"))
    ap.add_argument("--docs-results", default=str(REPO_ROOT / "data" / "docs" / "results"),
                    help="folder for the committed copy of skill_pairs.csv")
    ap.add_argument("--doc", default=str(DOCS_DIR / "d14-skill-pairs.md"))
    args = ap.parse_args()

    t0 = time.time()
    spark = SparkSession.builder.appName("d14-skill-pairs").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    run = {"app_id": sc.applicationId, "master": sc.master, "version": spark.version}

    pq = spark.read.parquet(args.parquet).select("job_id", "skills").cache()
    n_clean = pq.count()
    k_dist = {r[0]: r[1] for r in pq.groupBy(F.size("skills")).count().collect()}
    not_set = pq.filter(F.size(F.array_distinct("skills")) != F.size("skills")).count()
    not_sorted = pq.filter(F.col("skills") != F.array_sort("skills")).count()
    with_null = pq.filter(F.exists("skills", lambda s: s.isNull() | (F.trim(s) == ""))).count()

    postings = multi_skill(pq).cache()
    n_multi = postings.count()
    expected_total = sum(v * k * (k - 1) // 2 for k, v in k_dist.items() if k >= 2)

    # ---- The pairs ----
    t = time.time()
    pairs = with_scores(pair_counts(postings), postings, n_multi).cache()
    n_pairs = pairs.count()
    run["pairs_seconds"] = time.time() - t
    run["pairs_exchanges"] = exchanges(pair_counts(postings))
    rows = [r.asDict() for r in pairs.collect()]

    # Preethi's sample first: she starts D15 from it.
    graph_rows = [r for r in rows if r["cooccurrence"] >= args.min_count]
    sample_path = Path(args.sample)
    write_csv(sample_path, graph_rows[:SAMPLE_ROWS])
    print(f"Sample for Preethi: {sample_path} ({min(SAMPLE_ROWS, len(graph_rows))} pairs)")

    pairs.coalesce(1).write.mode("overwrite").parquet(args.output)
    back = spark.read.parquet(args.output)
    back_rows, back_cols = back.count(), back.columns
    back_sum = back.agg(F.sum("cooccurrence")).first()[0]
    csv_paths = [OUT_DIR / "skill_pairs.csv", Path(args.docs_results) / "skill_pairs.csv"]
    for p in csv_paths:
        write_csv(p, graph_rows)

    # ---- Check: Preethi's self-join (src/skill_graph.py) on the same Parquet ----
    from skill_graph import build_edges
    t = time.time()
    theirs, _, theirs_n = build_edges(spark, args.parquet, args.min_count)
    theirs_rows = {(r.skill_a, r.skill_b): r.asDict() for r in theirs.collect()}
    run["selfjoin_seconds"] = time.time() - t
    def selfjoin():  # skill_graph.py's pair step; a new DataFrame each time, as Spark caches the plan
        raw = (spark.read.parquet(args.parquet).select("job_id", "skills")
               .filter(F.size("skills") > 1).select("job_id", F.explode("skills").alias("s")))
        return (raw.withColumnRenamed("s", "skill_a").join(raw.withColumnRenamed("s", "skill_b"), "job_id")
                   .filter(F.col("skill_a") < F.col("skill_b")).groupBy("skill_a", "skill_b").count())
    run["selfjoin_exchanges"] = exchanges(selfjoin())
    # At 88k postings the exploded table is under Spark's 10 MB broadcast limit, so the join
    # copies one side to every executor. Past that limit it becomes a sort-merge join:
    threshold = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    run["selfjoin_exchanges_large"] = exchanges(selfjoin())
    run["pairs_exchanges_large"] = exchanges(pair_counts(multi_skill(spark.read.parquet(args.parquet))))
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", threshold)
    ours = {(r["skill_a"], r["skill_b"]): r for r in graph_rows}
    sj_diff = [k for k in set(ours) | set(theirs_rows)
               if k not in ours or k not in theirs_rows
               or any(ours[k][c] != theirs_rows[k][c] for c in COLUMNS)]

    # ---- Check: D6 MapReduce skill counts (every posting, not only multi-skill) ----
    spark_skills = {r[0]: r[1] for r in pq.select(F.explode("skills").alias("s"))
                    .groupBy("s").count().collect()}
    mr_skills = {r[0]: r[1] for r in spark.read.csv(f"hdfs://{HDFS_MR_SKILLS}", sep="\t",
                                                     schema="skill STRING, n LONG").collect()}
    mr_diff = [(k, spark_skills.get(k), mr_skills.get(k))
               for k in set(spark_skills) | set(mr_skills) if spark_skills.get(k) != mr_skills.get(k)]

    # ---- Check: plain Python over the raw skill lists, with src/skills.py's skill_pairs ----
    from skills import skill_pairs
    py_counts: Counter = Counter()
    for r in postings.select("skills").toLocalIterator():
        py_counts.update(skill_pairs(r.skills))
    spark.stop()
    run["seconds"] = time.time() - t0

    got = {(r["skill_a"], r["skill_b"]): r["cooccurrence"] for r in rows}
    py_diff = [k for k in set(got) | set(py_counts) if got.get(k) != py_counts.get(k)]

    bad_score = []
    for r in rows:
        exp_lift = n_multi * r["cooccurrence"] / (r["count_a"] * r["count_b"])
        if not (r["skill_a"] < r["skill_b"]
                and r["cooccurrence"] <= min(r["count_a"], r["count_b"])
                and abs(r["lift"] - exp_lift) <= 0.0005 + 1e-9
                and abs(r["pmi"] - math.log(exp_lift)) <= 0.0005 + 1e-9
                # 3 decimals, as in skill_edges.csv: 2 of Sales's 12,000 postings shows as 0.0
                and abs(r["conf_a_to_b"] - r["cooccurrence"] / r["count_a"]) <= 0.0005 + 1e-9
                and abs(r["conf_b_to_a"] - r["cooccurrence"] / r["count_b"]) <= 0.0005 + 1e-9):
            bad_score.append((r["skill_a"], r["skill_b"]))

    total = sum(r["cooccurrence"] for r in rows)
    checks = [
        ("Each posting's skills are a sorted set", not_set == 0 and not_sorted == 0 and with_null == 0,
         f"{n_clean:,} postings: {not_set} with a repeated skill, {not_sorted} unsorted, {with_null} blank"),
        ("Every pair counted once per posting",
         total == expected_total and len(got) == n_pairs and theirs_n == n_multi,
         f"{total:,} skill pairs in {n_multi:,} postings with 2+ skills = Σ k(k−1)/2 over their skill "
         f"counts ({expected_total:,}); {n_pairs:,} distinct pairs, each once with skill_a < skill_b"),
        ("Counts match plain Python over the raw skill lists", not py_diff,
         f"all {len(py_counts):,} pairs identical to `skills.skill_pairs()` run on each posting"
         if not py_diff else f"{len(py_diff)} differ, e.g. {py_diff[:3]}"),
        ("Same table as Preethi's self-join in `skill_graph.py`", not sj_diff,
         f"all {len(ours):,} pairs seen in ≥ {args.min_count} postings identical in all {len(COLUMNS)} columns"
         if not sj_diff else f"{len(sj_diff)} pairs differ, e.g. {sj_diff[:3]}"),
        ("Skill counts equal the D6 MapReduce counts", bool(mr_skills) and not mr_diff,
         f"{len(spark_skills)} skills, every count identical to `{HDFS_MR_SKILLS}`"
         if mr_skills and not mr_diff else f"differ: {mr_diff[:4]}"),
        ("Lift, PMI and confidence are right", not bad_score,
         f"recomputed for all {n_pairs:,} pairs from the counts; every pair has "
         "cooccurrence ≤ min(count_a, count_b)" if not bad_score else f"{len(bad_score)} wrong, e.g. {bad_score[:3]}"),
        ("Written to HDFS and readable", back_rows == n_pairs and back_cols == COLUMNS and back_sum == total,
         f"{back_rows:,} pairs, {len(back_cols)} columns, {back_sum:,} co-occurrences in `{HDFS_OUT}`"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    facts = {"n_clean": n_clean, "n_multi": n_multi, "k_dist": k_dist, "n_pairs": n_pairs,
             "total": total, "n_skills": len(spark_skills), "min_count": args.min_count,
             "sample_path": sample_path, "csv_paths": csv_paths, "old": read_old_edges(OLD_EDGES)}
    Path(args.doc).write_text(build_doc(rows, graph_rows, facts, run, checks, ok), encoding="utf-8")
    print(f"\nD14 {'DONE' if ok else 'FAILED'}: {n_pairs:,} skill pairs ({len(graph_rows):,} seen in "
          f"≥ {args.min_count} postings); report {args.doc}")
    return 0 if ok else 1


def rel(p: Path) -> str:
    try:
        return str(Path(p).resolve().relative_to(REPO_ROOT))
    except ValueError:
        return str(p)


def build_doc(rows, graph_rows, f, run, checks, ok) -> str:
    L: list[str] = []
    a = L.append
    n_multi, min_count = f["n_multi"], f["min_count"]
    one_skill = f["k_dist"].get(1, 0)
    no_skill = f["k_dist"].get(0, 0)
    avg_k = sum(k * v for k, v in f["k_dist"].items() if k >= 2) / max(n_multi, 1)
    rare = [r for r in rows if r["cooccurrence"] < min_count]

    a("# D14 — Skill pairs for co-occurrence (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/skill_pairs_spark.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("Spark counts, for every two skills, how many postings ask for both. That is the edge list of "
      "the skill network: skills are the nodes, and an edge's weight is how often two skills are "
      "asked for together. Preethi's PageRank and clusters (D14–D15) and the MongoDB graph export "
      "(D15) start from this table.\n")

    a("## The run\n")
    a("| | |")
    a("|---|---|")
    a(f"| Spark | {run['version']} on `{run['master']}`, application `{run['app_id']}` |")
    a(f"| Input | D5 Parquet `{HDFS_CLEAN_DIR}`, {f['n_clean']:,} cleaned postings |")
    a(f"| Postings that can make a pair | {n_multi:,} with 2+ skills ({100 * n_multi / f['n_clean']:.1f}%), "
      f"{avg_k:.1f} skills on average; {one_skill:,} have one skill and {no_skill:,} none |")
    a(f"| Pairs | {f['total']:,} skill pairs inside postings → **{f['n_pairs']:,} distinct pairs** of "
      f"{f['n_skills']} skills; {len(graph_rows):,} seen in ≥ {min_count} postings |")
    a(f"| Output | every pair → `{HDFS_OUT}` (Parquet); pairs in ≥ {min_count} postings → "
      f"`{rel(f['csv_paths'][0])}`, `{rel(f['csv_paths'][1])}`; sample → `{rel(f['sample_path'])}` |")
    a(f"| Time | {run['seconds']:.0f} s in total; {run['pairs_seconds']:.1f} s for the pair table, "
      f"{run['selfjoin_seconds']:.1f} s for the self-join it is checked against |")
    a("")

    a("## How the pairs are made\n")
    a("`src/skills.py` stores each posting's skills sorted and without repeats (check 1), so the "
      "pairs of one posting are each skill with every skill after it. Spark builds them inside the "
      "row with a higher-order function, then counts them:\n")
    a("```python")
    a("postings.filter(size(skills) >= 2)")
    a("  .select(explode(flatten(transform(sequence(1, size(skills) - 1), i ->")
    a("      transform(slice(skills, i + 1, size(skills) - i),")
    a("                b -> named_struct('skill_a', skills[i - 1], 'skill_b', b))))))")
    a("  .groupBy(skill_a, skill_b).count()")
    a("```\n")
    sq = sum(v * k * k for k, v in f["k_dist"].items() if k >= 2)
    a("The usual way is to join the postings to themselves on `job_id` and keep `skill_a < skill_b`, "
      "which is what `src/skill_graph.py` does. Both give the same table (check 4). The difference is "
      "the work:\n")
    a("| | Pairs inside each row (this job) | Self-join on `job_id` |")
    a("|---|---|---|")
    a(f"| Row pairs looked at | {f['total']:,}, only the pairs kept | {sq:,}: every skill with every "
      "skill of the same posting, itself included, before `skill_a < skill_b` drops more than half |")
    a(f"| Shuffles now | {run['pairs_exchanges']} (the groupBy) | {run['selfjoin_exchanges']}: the "
      "exploded table is under Spark's 10 MB broadcast limit, so one side is copied to every executor |")
    a(f"| Shuffles past 10 MB | {run['pairs_exchanges_large']} | {run['selfjoin_exchanges_large']}: a "
      "sort-merge join shuffles both sides by `job_id`, then the groupBy shuffles again |")
    a("")
    a(f"At {f['n_clean']:,} postings both finish in seconds. The in-row version is the one that keeps "
      "working as the data grows, because it never moves a posting to meet itself. The skill counts "
      f"behind lift are joined on as broadcasts: there are only {f['n_skills']} skills.\n")
    a(f"**Which postings count.** A posting with one skill cannot pair, so `count_a`, `count_b` and "
      f"the probabilities behind lift are over the {n_multi:,} postings with two or more skills, as "
      "in Preethi's script. Check 5 uses every posting instead, to compare with the MapReduce counts.\n")
    a(f"**Why ≥ {min_count}.** {len(rare):,} of the {f['n_pairs']:,} pairs appear in fewer than "
      f"{min_count} postings. Kept in HDFS, they are left out of the CSVs and the graph: a pair seen "
      "twice can reach a very high lift by chance (two rare skills on the same posting), and they "
      "would crowd the network with edges nobody can rely on.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Most frequent pairs\n")
    a("| # | Pair | Postings together | Lift | Of A's postings, also B | Of B's postings, also A |")
    a("|---|---|---|---|---|---|")
    for i, r in enumerate(rows[:15], 1):
        a(f"| {i} | {r['skill_a']} + {r['skill_b']} | {r['cooccurrence']:,} | {r['lift']:.2f} | "
          f"{100 * r['conf_a_to_b']:.0f}% | {100 * r['conf_b_to_a']:.0f}% |")
    a("")
    a("Frequency mostly re-lists the popular skills: common skills pair with everything. Lift corrects "
      "for that by comparing each pair with what the two skills' popularity alone would predict.\n")

    strong_min = 20
    strong = sorted((r for r in rows if r["cooccurrence"] >= strong_min),
                    key=lambda r: (-r["lift"], -r["cooccurrence"], r["skill_a"], r["skill_b"]))
    a(f"## Strongest pairs by lift (seen in ≥ {strong_min} postings)\n")
    a("| # | Pair | Lift | Postings together | Of A's postings, also B |")
    a("|---|---|---|---|---|")
    for i, r in enumerate(strong[:15], 1):
        a(f"| {i} | {r['skill_a']} + {r['skill_b']} | {r['lift']:.1f} | {r['cooccurrence']:,} | "
          f"{100 * r['conf_a_to_b']:.0f}% |")
    a("")
    neg = sorted((r for r in rows if r["cooccurrence"] >= strong_min and r["lift"] < 1),
                 key=lambda r: r["lift"])
    if neg:
        a(f"**Lift below 1** means two skills appear together *less* than chance: {len(neg):,} pairs "
          f"seen in ≥ {strong_min} postings. The lowest, "
          + ", ".join(f"{r['skill_a']} + {r['skill_b']} ({r['lift']:.2f})" for r in neg[:3])
          + ", are skills from different kinds of job that still meet on a few general postings.\n")

    # Each popular skill's closest partner, by share of its postings.
    by_skill: dict[str, list[tuple[float, str, int]]] = {}
    count_of: dict[str, int] = {}
    for r in graph_rows:
        by_skill.setdefault(r["skill_a"], []).append((r["conf_a_to_b"], r["skill_b"], r["cooccurrence"]))
        by_skill.setdefault(r["skill_b"], []).append((r["conf_b_to_a"], r["skill_a"], r["cooccurrence"]))
        count_of[r["skill_a"]], count_of[r["skill_b"]] = r["count_a"], r["count_b"]
    top_skills = sorted(count_of, key=lambda s: (-count_of[s], s))[:12]
    a("## What each popular skill comes with\n")
    a("For the 12 skills on the most multi-skill postings, the three skills most often asked for "
      "alongside, as a share of that skill's postings.\n")
    a("| Skill | Postings | Most often with |")
    a("|---|---|---|")
    for s in top_skills:
        partners = sorted(by_skill[s], key=lambda t: (-t[0], t[1]))[:3]
        a(f"| {s} | {count_of[s]:,} | " + ", ".join(f"{p} {100 * c:.0f}%" for c, p, _ in partners) + " |")
    a("")

    old = f["old"]
    if old:
        ours = {(r["skill_a"], r["skill_b"]): r for r in graph_rows}
        both = set(ours) & set(old)
        only_new, only_old = set(ours) - set(old), set(old) - set(ours)
        old_top = [k for k, _ in sorted(old.items(), key=lambda kv: -int(kv[1]["cooccurrence"]))[:20]]
        new_top = [(r["skill_a"], r["skill_b"]) for r in graph_rows[:20]]
        same = sum(1 for k in both if all(str(ours[k][c]) == str(old[k][c]) for c in COLUMNS))
        a("## Compared with Preethi's committed edges\n")
        if same == len(ours) == len(old):
            a(f"`data/docs/results/skill_edges.csv`, from Preethi's run of `skill_graph.py`, is **identical** "
              f"to this table's pairs seen in ≥ {min_count} postings: the same {len(old):,} pairs, every "
              "column equal. Her graph was built from the same skill lists as the current D5 Parquet, so "
              "her nodes, PageRank and clusters stand as they are. This table adds what her CSV leaves "
              f"out: the {len(rare):,} rarer pairs, in HDFS where GraphX and Hive can read them.\n")
        else:
            a(f"`data/docs/results/skill_edges.csv`, from Preethi's run of `skill_graph.py`, against this "
              f"table with the same ≥ {min_count} cut: {len(both):,} pairs in both ({same:,} identical in "
              f"every column), {len(only_new):,} new, {len(only_old):,} gone; "
              f"{len(set(old_top) & set(new_top))} of her top 20 by frequency are still in the top 20. "
              "Her CSV was made from different postings than the current D5 Parquet, so her graph "
              "should be rebuilt from this table (D15).\n")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit src/skill_pairs_spark.py")
    a(f"hdfs dfs -ls {HDFS_OUT}")
    a(f"column -s, -t < {rel(f['sample_path'])} | head")
    a("```\n")

    a("## Hand-off\n")
    a(f"- **Preethi (D14–D15 graph):** the sample, `{rel(f['sample_path'])}` ({SAMPLE_ROWS} most "
      f"frequent pairs), has the same columns as her `skill_edges.csv`. The full table is in HDFS, "
      "so GraphX can read the edges instead of rebuilding them from the postings:")
    a("")
    a("```scala")
    a(f"val pairs = spark.read.parquet(\"{HDFS_OUT}\").filter($\"cooccurrence\" >= {min_count})")
    a("```")
    a("")
    a("  and Hive can query it:")
    a("")
    a("```sql")
    a("CREATE EXTERNAL TABLE IF NOT EXISTS skill_pairs (")
    a("  skill_a STRING, skill_b STRING, cooccurrence BIGINT, count_a BIGINT, count_b BIGINT,")
    a("  lift DOUBLE, pmi DOUBLE, conf_a_to_b DOUBLE, conf_b_to_a DOUBLE)")
    a(f"STORED AS PARQUET LOCATION '{HDFS_OUT}';")
    a("```")
    a("")
    a("- **D15 (Pragna):** the graph's nodes and edges, with PageRank and degree, go into MongoDB "
      "from this table, replacing the dashboard's network tab's CSV fallback.")
    a("- **Nishanth (dashboard):** nothing yet; the network tab's columns (`skill_a`, `skill_b`, "
      "`cooccurrence`, `lift`, `conf_a_to_b`) are unchanged, so it will read the D15 collections as is.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
