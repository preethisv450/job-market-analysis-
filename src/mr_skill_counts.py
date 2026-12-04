"""
D6 — MapReduce skill frequency on YARN: Map emits (skill, 1), Reduce sums.

    source cluster/env.sh
    spark-submit --master "local[*]" src/mr_skill_counts.py

Hadoop Streaming runs Python mappers and reducers (src/mapreduce/) as real
MapReduce jobs on YARN. Spark is only used around them, in local mode so it
holds no YARN containers while the MapReduce jobs need them: to list the job
IDs the D4 cleaning kept, and to cross-check the result.

  Job 1  dedupe        map: keep rows whose job ID survived cleaning, key by ID
                       reduce: one row per job ID
                       -> /data/jobmarket/mr/clean_postings
  Job 2  skill counts  map: (skill, 1) per skill on each posting
                       combine + reduce: sum
                       -> /user/hive/warehouse/mr_skill_counts   (Hive table mr_skill_counts)
  Job 3  raw counts    job 2's mapper and reducer over all raw rows, no cleaning
                       -> /data/jobmarket/mr/skill_counts_raw    (shows what duplicates do)

Then:
  * out/mr_skill_counts.tsv for Preethi's src/reconcile_counts.py (D9)
  * every count compared with Spark's count over the D5 Parquet
  * data/docs/d6-mapreduce-skill-counts.md
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT

MR_DIR = "/data/jobmarket/mr"
IDS_DIR = f"{MR_DIR}/clean_job_ids"
CLEAN_POSTINGS = f"{MR_DIR}/clean_postings"
RAW_COUNTS = f"{MR_DIR}/skill_counts_raw"
SKILL_COUNTS = "/user/hive/warehouse/mr_skill_counts"
MAPS = 4              # map tasks per job: one per YARN vcore, instead of one per 128 MB block
REDUCERS = 2


def hdfs(*args: str, check: bool = True) -> str:
    p = subprocess.run(["hdfs", "dfs", *args], capture_output=True, text=True)
    if check and p.returncode != 0:
        raise SystemExit(f"hdfs dfs {' '.join(args)} failed:\n{p.stderr}")
    return p.stdout


def stage_scripts() -> Path:
    """
    Copy the task scripts to a path without spaces. Hadoop's -files takes a
    comma-separated list of URIs and rejects the spaces in
    'Job Market Analysis'.
    """
    stage = Path(os.environ.get("BIGDATA_HOME", Path.home() / "bigdata")) / "tmp" / "mr_d6"
    stage.mkdir(parents=True, exist_ok=True)
    for f in ["mapreduce/dedupe_mapper.py", "mapreduce/dedupe_reducer.py",
              "mapreduce/skill_mapper.py", "mapreduce/sum_reducer.py", "skills.py"]:
        shutil.copy(REPO_ROOT / "src" / f, stage / Path(f).name)
    return stage


def streaming_jar() -> str:
    lib = Path(os.environ["HADOOP_HOME"]) / "share" / "hadoop" / "tools" / "lib"
    return str(next(lib.glob("hadoop-streaming-*.jar")))


def run_streaming(name: str, inp: str, out: str, mapper: str, reducer: str, files: list[str],
                  env: dict[str, str], combiner: str | None = None,
                  conf: dict[str, str] | None = None) -> dict:
    """Run one Hadoop Streaming job on YARN; return its counters and timing.
    `conf` adds -D settings, e.g. stream.num.map.output.key.fields for D7's two-field keys."""
    hdfs("-rm", "-r", "-f", "-skipTrash", out, check=False)
    cmd = ["hadoop", "jar", streaming_jar(),
           "-D", f"mapreduce.job.name={name}",
           "-D", f"mapreduce.job.reduces={REDUCERS}",
           # Streaming uses the old mapred API: it sizes splits as input size / mapreduce.job.maps
           # (capped at the block size) and ignores ...split.maxsize.
           "-D", f"mapreduce.job.maps={MAPS}",
           *[a for k, v in (conf or {}).items() for a in ("-D", f"{k}={v}")],
           "-files", ",".join(files),
           "-mapper", f"python3 {mapper}", "-reducer", f"python3 {reducer}",
           "-input", inp, "-output", out]
    if combiner:
        cmd[cmd.index("-reducer"):cmd.index("-reducer")] = ["-combiner", f"python3 {combiner}"]
    for k, v in env.items():
        cmd += ["-cmdenv", f"{k}={v}"]
    print(f"\n>> {name}\n   {inp} -> {out}")
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True)
    secs = time.time() - t0
    log = p.stdout + p.stderr
    if p.returncode != 0 or "completed successfully" not in log:
        tail = "\n".join(log.splitlines()[-40:])
        raise SystemExit(f"MapReduce job '{name}' failed:\n{tail}")
    counters = {m.group(1).strip(): int(m.group(2))
                for m in re.finditer(r"^\s+([A-Za-z][^=\n]*?)=(\d+)\s*$", log, re.M)}
    job_id = re.search(r"Running job: (job_\d+_\d+)", log)
    info = {"name": name, "input": inp, "output": out, "seconds": secs,
            "job_id": job_id.group(1) if job_id else "?", "counters": counters}
    c = counters
    print(f"   {info['job_id']}: {c.get('Launched map tasks', '?')} maps, "
          f"{c.get('Launched reduce tasks', '?')} reduces, {secs:.0f}s")
    return info


def read_counts(path: str) -> dict[str, int]:
    out = {}
    for line in hdfs("-cat", f"{path}/part-*").splitlines():
        k, _, v = line.partition("\t")
        if k:
            out[k] = int(v)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--manifest", default=str(OUT_DIR / "d2" / "manifest.json"))
    ap.add_argument("--tsv", default=str(OUT_DIR / "mr_skill_counts.tsv"))
    ap.add_argument("--doc", default=str(DOCS_DIR / "d6-mapreduce-skill-counts.md"))
    ap.add_argument("--skip-raw", action="store_true", help="skip job 3 (raw counts)")
    args = ap.parse_args()

    if not shutil.which("hadoop"):
        raise SystemExit("hadoop not on PATH. Run: source cluster/env.sh")
    m = json.loads(Path(args.manifest).read_text())
    hive_csv = m["hdfs_hive"]
    header = m["hive_header"]
    id_col, skills_col = header.index("jobId"), header.index("tagsAndSkills")
    order_cols = ",".join(str(header.index(c)) for c in
                          ("title", "companyName", "location", "experience", "salary"))

    spark = SparkSession.builder.appName("d6-mr-skill-counts").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if not spark.sparkContext.master.startswith("local"):
        print("note: run with --master local[*] so Spark does not hold YARN containers the "
              "MapReduce jobs need")

    # 0. The job IDs D4 kept, as one text file in HDFS for the distributed cache.
    pq = spark.read.parquet(args.parquet).cache()
    n_clean = pq.count()
    pq.select("job_id").coalesce(1).write.mode("overwrite").text(f"hdfs://{IDS_DIR}")
    ids_file = next(l.split()[-1] for l in hdfs("-ls", IDS_DIR).splitlines() if "/part-" in l)
    print(f"{n_clean:,} cleaned job IDs -> {ids_file}")

    stage = stage_scripts()
    s = lambda f: str(stage / f)  # noqa: E731

    jobs = []
    # 1. Dedupe: the cleaned postings, one row per job ID.
    jobs.append(run_streaming(
        "D6 job 1: cleaned postings", hive_csv, CLEAN_POSTINGS,
        "dedupe_mapper.py", "dedupe_reducer.py",
        [s("dedupe_mapper.py"), s("dedupe_reducer.py"), f"hdfs://{ids_file}#clean_job_ids.txt"],
        {"JOBID_COL": str(id_col), "KEEP_IDS": "clean_job_ids.txt", "ORDER_COLS": order_cols}))
    # 2. Skill counts over the cleaned postings.
    jobs.append(run_streaming(
        "D6 job 2: skill counts", CLEAN_POSTINGS, SKILL_COUNTS,
        "skill_mapper.py", "sum_reducer.py",
        [s("skill_mapper.py"), s("sum_reducer.py"), s("skills.py")],
        {"SKILLS_COL": str(skills_col), "INPUT_KEYED": "1"}, combiner="sum_reducer.py"))
    # 3. Same counting over every raw row, to show the effect of cleaning.
    raw_counts = None
    if not args.skip_raw:
        jobs.append(run_streaming(
            "D6 job 3: skill counts, raw rows", hive_csv, RAW_COUNTS,
            "skill_mapper.py", "sum_reducer.py",
            [s("skill_mapper.py"), s("sum_reducer.py"), s("skills.py")],
            {"SKILLS_COL": str(skills_col)}, combiner="sum_reducer.py"))
        raw_counts = read_counts(RAW_COUNTS)

    mr = read_counts(SKILL_COUNTS)
    parts = [l.split()[-1].rsplit("/", 1)[-1] for l in hdfs("-ls", SKILL_COUNTS).splitlines() if "/part-" in l]

    # 4. File for Preethi's reconcile_counts.py: skill<TAB>count, highest first.
    Path(args.tsv).parent.mkdir(parents=True, exist_ok=True)
    with open(args.tsv, "w", encoding="utf-8") as fh:
        for k, v in sorted(mr.items(), key=lambda kv: (-kv[1], kv[0])):
            fh.write(f"{k}\t{v}\n")

    # 5. Cross-check against Spark over the D5 Parquet.
    spark_counts = {r["skill"]: r["count"] for r in
                    pq.select(F.explode("skills").alias("skill")).groupBy("skill").count().collect()}
    spark.stop()

    all_skills = sorted(set(mr) | set(spark_counts))
    diffs = [(k, mr.get(k), spark_counts.get(k)) for k in all_skills if mr.get(k) != spark_counts.get(k)]
    j1 = jobs[0]["counters"]
    checks = [
        ("Job 1 keeps every cleaned posting once", j1.get("job IDs written") == n_clean,
         f"{j1.get('job IDs written', '?'):,} job IDs written vs {n_clean:,} in the D5 Parquet"
         if isinstance(j1.get("job IDs written"), int) else "counter missing"),
        ("Every skill count matches Spark over the Parquet", not diffs,
         f"{len(all_skills) - len(diffs)} of {len(all_skills)} skills identical"
         + (f"; differ: {diffs[:5]}" if diffs else "")),
        ("Output is Hive-readable TSV", all("\t" in l for l in hdfs("-cat", f"{SKILL_COUNTS}/part-*").splitlines()),
         f"{len(parts)} part files of skill<TAB>count in {SKILL_COUNTS}"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    doc = build_doc(jobs, mr, raw_counts, spark_counts, n_clean, m["records"], checks, parts, args.tsv, ok)
    Path(args.doc).write_text(doc)
    print(f"\nD6 {'DONE' if ok else 'FAILED'}: {len(mr)} skills counted; report {args.doc}")
    return 0 if ok else 1


def build_doc(jobs, mr, raw, spark_counts, n_clean, n_raw, checks, parts, tsv, ok) -> str:
    L: list[str] = []
    a = L.append
    a("# D6 — MapReduce: skill frequency (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/mr_skill_counts.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("Map emits `(skill, 1)` for every skill on a posting; Reduce sums them. Written as Python "
      "programs run by **Hadoop Streaming** as real MapReduce jobs on YARN, with the same skills "
      "dictionary (`src/skills.py`) as the Spark pipeline, so a skill means the same thing everywhere.\n")

    a("## The jobs\n")
    a("```")
    a("Hive-safe CSV in HDFS (97,929 rows)")
    a("   │  Job 1  map: keep rows whose job ID survived D4 cleaning, emit (jobId, row)")
    a("   │         reduce: one row per job ID")
    a("   ▼")
    a(f"{CLEAN_POSTINGS}  ({n_clean:,} postings)")
    a("   │  Job 2  map: (skill, 1) per skill   combine: sum per map task   reduce: sum")
    a("   ▼")
    a(f"{SKILL_COUNTS}  (skill<TAB>count, read by Hive table mr_skill_counts)")
    a("```\n")
    a("Job 1 exists because the input is split across several map tasks. A posting that appears "
      "twice in the raw file can land in two different splits; only a reducer, which receives every "
      "row for one job ID together, can keep exactly one. The list of kept job IDs comes from the D5 "
      "Parquet and reaches every map task through the **distributed cache** (`-files`).\n")
    a("| Job | YARN job ID | Map tasks | Reduce tasks | Time |")
    a("|---|---|---|---|---|")
    for j in jobs:
        c = j["counters"]
        a(f"| {j['name']} | `{j['job_id']}` | {c.get('Launched map tasks', '?')} | "
          f"{c.get('Launched reduce tasks', '?')} | {j['seconds']:.0f} s |")
    a("")
    a(f"`mapreduce.job.maps={MAPS}` makes Hadoop cut each input into about {MAPS} splits, one map task per "
      "YARN vcore, instead of one split per 128 MB block, so the map phase runs in parallel. "
      f"{REDUCERS} reducers each own part of the skills (Hadoop hashes the key), so the output is "
      f"{len(parts)} files: {', '.join(f'`{p}`' for p in parts)}.\n")

    a("## Hadoop counters\n")
    names = ["Map input records", "Map output records", "Combine input records", "Combine output records",
             "Reduce input groups", "Reduce input records", "Reduce output records", "Reduce shuffle bytes"]
    a("| Counter | " + " | ".join(f"Job {i + 1}" for i in range(len(jobs))) + " |")
    a("|---|" + "---|" * len(jobs))
    for nme in names:
        vals = [j["counters"].get(nme) for j in jobs]
        if any(v is not None for v in vals):
            a(f"| {nme} | " + " | ".join("—" if v is None else f"{v:,}" for v in vals) + " |")
    custom = ["postings read", "rows of cleaned postings", "rows removed by cleaning", "job IDs written",
              "repeated rows dropped", "postings", "postings with no skill", "skills emitted"]
    for nme in custom:
        vals = [j["counters"].get(nme) for j in jobs]
        if any(v is not None for v in vals):
            a(f"| *{nme}* | " + " | ".join("—" if v is None else f"{v:,}" for v in vals) + " |")
    a("")
    j2 = jobs[1]["counters"]
    if j2.get("Combine input records") and j2.get("Combine output records"):
        a(f"The **combiner** is the reducer run on each map task's own output first: "
          f"{j2['Combine input records']:,} `(skill, 1)` records left the mappers as "
          f"{j2['Combine output records']:,} partial sums, so the shuffle moved "
          f"{j2['Combine input records'] / max(j2['Combine output records'], 1):,.0f}× fewer records. "
          "That works because addition is associative.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Skill counts (top 30)\n")
    a("Count = number of cleaned postings that ask for the skill.\n")
    head = "| Rank | Skill | MapReduce | Spark (D5 Parquet) |"
    sep = "|---|---|---|---|"
    if raw:
        head += " Raw rows (job 3) | Inflation from duplicates |"
        sep += "---|---|"
    a(head)
    a(sep)
    for i, (k, v) in enumerate(sorted(mr.items(), key=lambda kv: (-kv[1], kv[0]))[:30], 1):
        row = f"| {i} | {k} | {v:,} | {spark_counts.get(k, 0):,} |"
        if raw:
            r = raw.get(k, 0)
            row += f" {r:,} | +{r - v:,} ({100 * (r - v) / max(v, 1):.1f}%) |"
        a(row)
    a("")
    a(f"All {len(mr)} skills are in `{SKILL_COUNTS}` and, sorted by count, in `{Path(tsv).relative_to(REPO_ROOT)}`.\n")
    if raw:
        tot_c, tot_r = sum(mr.values()), sum(raw.values())
        a("## What duplicates do to the counts\n")
        a(f"Job 3 counts every one of the {n_raw:,} raw rows, re-posts included. Total skill mentions: "
          f"{tot_r:,} raw vs {tot_c:,} clean (+{100 * (tot_r - tot_c) / max(tot_c, 1):.1f}%). "
          "The inflation is uneven: skills common in mass-reposted listings gain the most, so counting "
          "raw rows would not just scale the ranking, it would reorder it. This is the D9 "
          "reconciliation's first expected cause of a mismatch, measured in advance.\n")
        moved = sorted(((k, raw.get(k, 0) - mr.get(k, 0), mr.get(k, 0)) for k in mr),
                       key=lambda t: -t[1] / max(t[2], 1))
        a("| Skill | Clean | Raw | Inflation |")
        a("|---|---|---|---|")
        for k, d, c in [t for t in moved if t[2] >= 500][:8]:
            a(f"| {k} | {c:,} | {c + d:,} | +{100 * d / max(c, 1):.1f}% |")
        a("")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a('spark-submit --master "local[*]" src/mr_skill_counts.py')
    a(f"hdfs dfs -cat {SKILL_COUNTS}/part-* | sort -t$'\\t' -k2,2nr | head")
    a("```\n")
    a("Test the mapper and reducer without Hadoop, exactly as Streaming wires them:\n")
    a("```bash")
    a("cd src && SKILLS_COL=5 python3 mapreduce/skill_mapper.py < ../data/raw/jobs_hive.csv \\")
    a("    | LC_ALL=C sort | python3 mapreduce/sum_reducer.py | sort -t$'\\t' -k2,2nr | head")
    a("```\n")
    a("## Hand-off\n")
    a(f"- **Preethi (D9 reconciliation):** `{SKILL_COUNTS}` is the location of her Hive table "
      f"`mr_skill_counts`; `{Path(tsv).relative_to(REPO_ROOT)}` is the file `src/reconcile_counts.py` reads. "
      "Against Hive's `res_top_skills` built on the same D5 Parquet the counts should match exactly; "
      "her committed `res_top_skills.csv` predates the D4 fixes, so re-run it first.")
    a("- **D7:** the same streaming pattern counts job roles and locations.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
