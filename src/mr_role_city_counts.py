"""
D7 — MapReduce role and location counts on YARN.

    source cluster/env.sh
    spark-submit --master "local[*]" src/mr_role_city_counts.py

Run D6 first (src/mr_skill_counts.py): its job 1 writes the cleaned postings,
one row per job ID, that these jobs read. Three Hadoop Streaming jobs, each
map (key, 1) -> combine: sum -> reduce: sum, with src/mapreduce/sum_reducer.py:

  Job 1  roles        key = normalised title        -> /user/hive/warehouse/mr_role_counts
  Job 2  cities       key = primary city            -> /user/hive/warehouse/mr_city_counts
  Job 3  role x city  key = (title, city), 2 fields -> /user/hive/warehouse/mr_role_city_counts
  Job 4-5             roles and cities over all raw rows, re-posts included
                      -> /data/jobmarket/mr/{role,city}_counts_raw  (shows what duplicates do)

Titles and cities are normalised by src/normalise.py, the same rules the Spark
cleaning used, shipped to every map task with -files. Spark (local mode, so it
holds no YARN containers) is only used around the jobs, to check them:
  * the Python rules give the same title and city as the Parquet for every posting;
  * the Spark rules, now read from src/normalise.py, still reproduce the Parquet;
  * every MapReduce count equals Spark's GROUP BY over the D5 Parquet.

Writes out/mr_{role,city,role_city}_counts.tsv and data/docs/d7-mapreduce-role-city-counts.md.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

import clean_jobs_spark as spark_rules
from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT
from mr_skill_counts import CLEAN_POSTINGS, MAPS, MR_DIR, REDUCERS, hdfs, run_streaming
from normalise import CITY_ALIASES, first_city, normalise_title

WAREHOUSE = "/user/hive/warehouse"
OUTPUTS = {  # job key -> (HDFS dir, Hive table, local TSV)
    "role": (f"{WAREHOUSE}/mr_role_counts", "mr_role_counts", "mr_role_counts.tsv"),
    "city": (f"{WAREHOUSE}/mr_city_counts", "mr_city_counts", "mr_city_counts.tsv"),
    "role_city": (f"{WAREHOUSE}/mr_role_city_counts", "mr_role_city_counts", "mr_role_city_counts.tsv"),
}
LABELS = {"role": "roles", "city": "cities", "role_city": "role x city"}
MIN_ROLE = 20  # Preethi's res_salary_by_role keeps roles with at least this many postings


def stage_scripts() -> Path:
    """Copy the task scripts to a path without spaces (-files rejects 'Job Market Analysis')."""
    stage = Path(os.environ.get("BIGDATA_HOME", Path.home() / "bigdata")) / "tmp" / "mr_d7"
    stage.mkdir(parents=True, exist_ok=True)
    for f in ["mapreduce/role_city_mapper.py", "mapreduce/sum_reducer.py", "normalise.py"]:
        shutil.copy(REPO_ROOT / "src" / f, stage / Path(f).name)
    return stage


def read_counts(path: str) -> tuple[dict[str, int], int]:
    """
    'key<TAB>count' or 'role<TAB>city<TAB>count' -> {key: count}; the count is the last field.
    Also returns how many keys were written more than once, which a correct job never does.
    """
    out, repeats = {}, 0
    for line in hdfs("-cat", f"{path}/part-*").splitlines():
        k, _, v = line.rpartition("\t")
        if k:
            repeats += k in out
            out[k] = out.get(k, 0) + int(v)
    return out, repeats


def write_tsv(counts: dict[str, int], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for k, v in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
            fh.write(f"{k}\t{v}\n")


def compare(mr: dict[str, int], sp: dict[str, int]) -> tuple[int, list]:
    keys = set(mr) | set(sp)
    diffs = sorted(((k, mr.get(k), sp.get(k)) for k in keys if mr.get(k) != sp.get(k)),
                   key=lambda t: -abs((t[1] or 0) - (t[2] or 0)))
    return len(keys), diffs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--manifest", default=str(OUT_DIR / "d2" / "manifest.json"))
    ap.add_argument("--doc", default=str(DOCS_DIR / "d7-mapreduce-role-city-counts.md"))
    ap.add_argument("--skip-raw", action="store_true", help="skip jobs 4-5 (raw-row counts)")
    args = ap.parse_args()

    if not shutil.which("hadoop"):
        raise SystemExit("hadoop not on PATH. Run: source cluster/env.sh")
    if subprocess.run(["hdfs", "dfs", "-test", "-e", f"{CLEAN_POSTINGS}/_SUCCESS"]).returncode != 0:
        raise SystemExit(f"{CLEAN_POSTINGS} is missing. Run D6 first: "
                         'spark-submit --master "local[*]" src/mr_skill_counts.py')
    manifest = json.loads(Path(args.manifest).read_text())
    header, hive_csv = manifest["hive_header"], manifest["hdfs_hive"]
    title_col, loc_col = header.index("title"), header.index("location")

    spark = SparkSession.builder.appName("d7-mr-role-city-counts").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    pq = spark.read.parquet(args.parquet).cache()
    n_clean = pq.count()

    # 1-3. The MapReduce jobs.
    stage = stage_scripts()
    files = [str(stage / f) for f in ("role_city_mapper.py", "sum_reducer.py", "normalise.py")]
    env = {"TITLE_COL": str(title_col), "LOCATION_COL": str(loc_col), "INPUT_KEYED": "1"}
    jobs, mr, repeats = [], {}, {}
    for i, key in enumerate(OUTPUTS, 1):
        out_dir = OUTPUTS[key][0]
        # Two-field key. Both settings are needed: the combiner's output is parsed with the
        # *reduce* setting, so with only the map one the combined records are grouped by role
        # alone and one pair's partial sums reach the reducer apart (the first D7 run did this).
        conf = ({"stream.num.map.output.key.fields": "2", "stream.num.reduce.output.key.fields": "2"}
                if key == "role_city" else None)
        jobs.append(run_streaming(
            f"D7 job {i}: {LABELS[key]}", CLEAN_POSTINGS, out_dir,
            "role_city_mapper.py", "sum_reducer.py", files,
            {**env, "COUNT_BY": key}, combiner="sum_reducer.py", conf=conf))
        mr[key], repeats[key] = read_counts(out_dir)
        write_tsv(mr[key], OUT_DIR / OUTPUTS[key][2])
    # 4-5. The same counts over every raw row, to show what the D4 de-duplication changes.
    raw = {}
    if not args.skip_raw:
        for key in ("role", "city"):
            out_dir = f"{MR_DIR}/{key}_counts_raw"
            jobs.append(run_streaming(
                f"D7 job {len(jobs) + 1}: {LABELS[key]}, raw rows", hive_csv, out_dir,
                "role_city_mapper.py", "sum_reducer.py", files,
                {**env, "INPUT_KEYED": "0", "COUNT_BY": key}, combiner="sum_reducer.py"))
            raw[key] = read_counts(out_dir)[0]

    # 4. Spark's answer over the D5 Parquet, the same three GROUP BYs as Hive.
    has_role = F.col("job_title_norm").isNotNull() & (F.col("job_title_norm") != "")
    has_city = F.col("city").isNotNull()
    sp = {
        "role": {r[0]: r[1] for r in pq.filter(has_role).groupBy("job_title_norm").count().collect()},
        "city": {r[0]: r[1] for r in pq.filter(has_city).groupBy("city").count().collect()},
        "role_city": {f"{r[0]}\t{r[1]}": r[2] for r in
                      pq.filter(has_role & has_city).groupBy("job_title_norm", "city").count().collect()},
    }

    # 5. Rule equivalence, posting by posting.
    rows = pq.select("job_id", "job_title", "location", "job_title_norm", "city").collect()
    py_title_diff = [(r.job_title, r.job_title_norm, normalise_title(r.job_title)) for r in rows
                     if (normalise_title(r.job_title) or None) != (r.job_title_norm or None)]
    py_city_diff = [(r.location, r.city, first_city(r.location)) for r in rows
                    if first_city(r.location) != r.city]
    spark_now = pq.select(
        (~spark_rules.normalise_title(F.col("job_title")).eqNullSafe(F.col("job_title_norm"))).cast("int").alias("t"),
        (~spark_rules.first_city(F.col("location")).eqNullSafe(F.col("city"))).cast("int").alias("c"),
    ).agg(F.sum("t").alias("t"), F.sum("c").alias("c")).first()

    # 6. Facts for the doc.
    facts = {
        "raw_titles": pq.select("job_title").distinct().count(),
        "raw_locations": pq.select("location").distinct().count(),
        "no_city": pq.filter(~has_city).count(),
        "no_role": pq.filter(~has_role).count(),
        "spellings": {r[0]: r[1] for r in pq.filter(has_role).groupBy("job_title_norm")
                      .agg(F.countDistinct("job_title")).collect()},
        "examples": {},
    }
    top_roles = [k for k, _ in sorted(mr["role"].items(), key=lambda kv: (-kv[1], kv[0]))[:20]]
    spellings = (pq.filter(F.col("job_title_norm").isin(*top_roles))
                   .groupBy("job_title_norm", "job_title").count().collect())
    for r in sorted(spellings, key=lambda r: (-r["count"], r["job_title"])):
        ex = facts["examples"].setdefault(r["job_title_norm"], [])
        if len(ex) < 3:
            ex.append(r["job_title"])
    spark.stop()

    c1 = jobs[0]["counters"]
    checks = [
        ("MapReduce read every cleaned posting", c1.get("postings") == n_clean,
         f"{c1.get('postings', 0):,} postings read by job 1 vs {n_clean:,} in the D5 Parquet"),
        ("Python rules = Spark rules on every posting", not py_title_diff and not py_city_diff,
         f"src/normalise.py applied to the Parquet's job_title and location: {len(py_title_diff)} title and "
         f"{len(py_city_diff)} city differences in {len(rows):,} postings"
         + (f"; e.g. {(py_title_diff + py_city_diff)[:3]}" if py_title_diff or py_city_diff else "")),
        ("Spark rules read from src/normalise.py reproduce the Parquet", not spark_now["t"] and not spark_now["c"],
         f"{spark_now['t'] or 0} title and {spark_now['c'] or 0} city differences "
         "between clean_jobs_spark's columns now and the D5 Parquet"),
    ]
    for key in OUTPUTS:
        total, diffs = compare(mr[key], sp[key])
        checks.append((f"Every {LABELS[key]} count matches Spark", not diffs,
                       f"{total - len(diffs):,} of {total:,} keys identical"
                       + (f"; differ: {diffs[:4]}" if diffs else "")))
    checks.append(("Every key is written exactly once", not any(repeats.values()),
                   ", ".join(f"{LABELS[k]}: {repeats[k]} repeated" for k in OUTPUTS)
                   + " (a repeated key means the shuffle grouped it in pieces)"))
    fields_ok = all(line.count("\t") == (2 if key == "role_city" else 1)
                    for key in OUTPUTS for line in hdfs("-cat", f"{OUTPUTS[key][0]}/part-*").splitlines())
    checks.append(("Outputs are Hive-readable TSV", fields_ok,
                   "role<TAB>count, city<TAB>count, role<TAB>city<TAB>count in " + ", ".join(
                       f"`{OUTPUTS[k][0]}`" for k in OUTPUTS)))
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    Path(args.doc).write_text(build_doc(jobs, mr, raw, facts, n_clean, manifest['records'], checks, ok))
    print(f"\nD7 {'DONE' if ok else 'FAILED'}: {len(mr['role']):,} roles, {len(mr['city']):,} cities, "
          f"{len(mr['role_city']):,} role x city pairs; report {args.doc}")
    return 0 if ok else 1


def pct(x: int, n: int) -> str:
    return f"{100 * x / max(n, 1):.1f}%"


def build_doc(jobs, mr, raw, facts, n_clean, n_raw, checks, ok) -> str:
    L: list[str] = []
    a = L.append
    roles, cities, pairs = mr["role"], mr["city"], mr["role_city"]
    by = lambda d: sorted(d.items(), key=lambda kv: (-kv[1], kv[0]))  # noqa: E731
    n_city = sum(cities.values())

    a("# D7 — MapReduce: role and location counts (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/mr_role_city_counts.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("Three Hadoop Streaming jobs on YARN count the cleaned postings by **role** (normalised job "
      "title), by **city** and by **role and city together**. Each is the D6 pattern, map `(key, 1)`, "
      "combine and reduce by summing, over the cleaned postings D6 job 1 wrote.\n")

    a("## The jobs\n")
    a("```")
    a(f"{CLEAN_POSTINGS}  ({n_clean:,} postings, one per job ID, from D6 job 1)")
    a("   │  map: normalise title and city with src/normalise.py, emit (key, 1)")
    a("   │  combine: sum per map task      reduce: sum")
    a("   ├─ Job 1  key = role               -> " + OUTPUTS["role"][0])
    a("   ├─ Job 2  key = city               -> " + OUTPUTS["city"][0])
    a("   └─ Job 3  key = (role, city)       -> " + OUTPUTS["role_city"][0])
    a("```\n")
    a("**Same rules as Spark.** The title and city rules moved out of `clean_jobs_spark.py` into "
      "`src/normalise.py`, as plain data: a list of regex replacements for titles and an alias table for "
      "cities. Spark turns them into column expressions; the mapper applies them in Python, with Spark's "
      "string semantics where Python's differ (`trim` removes spaces only, `initcap` splits on spaces only, "
      "Java's `\\s` is ASCII). Checks 2 and 3 prove both sides agree on every posting.\n")
    a("**Two-field key.** Job 3 emits `role<TAB>city<TAB>1` and sets "
      "`stream.num.map.output.key.fields=2`, so Hadoop sorts, partitions and groups on role *and* city. "
      "The reducer takes the count from the last field, so the same `sum_reducer.py` serves all jobs.\n")
    a("The first run set only `stream.num.map.output.key.fields=2` and check 6 failed: 3,276 of the "
      "pairs came out in pieces (Senior Software Engineer in Bengaluru as 23 instead of 83). Streaming "
      "parses the **combiner's** output with the *reduce* setting, `stream.num.reduce.output.key.fields`, "
      "which defaults to 1, so after combining, records were sorted and grouped by role alone and one "
      "pair's partial sums reached the reducer apart. Setting both to 2 fixed it, and check 7 now "
      "catches any key written twice.\n")
    a("| Job | YARN job ID | Map tasks | Reduce tasks | Time |")
    a("|---|---|---|---|---|")
    for j in jobs:
        c = j["counters"]
        a(f"| {j['name']} | `{j['job_id']}` | {c.get('Launched map tasks', '?')} | "
          f"{c.get('Launched reduce tasks', '?')} | {j['seconds']:.0f} s |")
    a(f"\n{MAPS} map tasks per job (`mapreduce.job.maps`), {REDUCERS} reducers. Jobs 4 and 5 run "
      "jobs 1 and 2 over the raw Hive-safe CSV, re-posts included, for the comparison at the end.\n")

    a("## Hadoop counters\n")
    names = ["Map input records", "Map output records", "Combine input records", "Combine output records",
             "Reduce input groups", "Reduce output records", "Reduce shuffle bytes",
             "postings", "postings with no role", "postings with no city", "keys emitted"]
    a("| Counter | " + " | ".join(f"Job {i + 1}" for i in range(len(jobs))) + " |")
    a("|---|" + "---|" * len(jobs))
    for nme in names:
        vals = [j["counters"].get(nme) for j in jobs]
        if any(v is not None for v in vals):
            label = f"*{nme}*" if nme[0].islower() else nme
            a(f"| {label} | " + " | ".join("—" if v is None else f"{v:,}" for v in vals) + " |")
    a("")
    a("The combiner helps less here than for skills in D6. It can only merge repeats of a key within one "
      "map task, and there are far more distinct titles than distinct skills: "
      + "; ".join(f"{LABELS[k]} {j['counters'].get('Combine input records', 0):,} → "
                  f"{j['counters'].get('Combine output records', 0):,} records"
                  for k, j in zip(OUTPUTS, jobs)) + ". Cities, with few distinct keys, "
      "still shrink about 30×.\n")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Postings by city\n")
    top5 = sum(v for _, v in by(cities)[:5])
    a(f"{len(cities):,} cities across {n_city:,} postings that name one "
      f"({facts['no_city']:,} postings have no usable location). The {facts['raw_locations']:,} distinct "
      f"location strings collapse to {len(cities):,} cities: the first city listed is kept and "
      f"{sum(len(v) for v in CITY_ALIASES.values())} spellings map to {len(CITY_ALIASES)} names "
      "(Bangalore → Bengaluru, Gurugram → Gurgaon, New Delhi → Delhi NCR, …). "
      f"The top 5 cities hold **{pct(top5, n_city)}** of postings.\n")
    if "Remote" in cities:
        a(f"**\"Remote\" is not a city** but ranks among them with {cities['Remote']:,} postings: it is "
          "what the job board writes as the location of fully remote jobs. It is kept, because remote "
          "work is a real share of demand, but charts of cities should label or exclude it.\n")
    a("| Rank | City | Postings | Share | Cumulative |")
    a("|---|---|---|---|---|")
    cum = 0
    for i, (k, v) in enumerate(by(cities)[:15], 1):
        cum += v
        a(f"| {i} | {k} | {v:,} | {pct(v, n_city)} | {pct(cum, n_city)} |")
    a("")

    a("## Postings by role\n")
    big = {k: v for k, v in roles.items() if v >= MIN_ROLE}
    singles = sum(1 for v in roles.values() if v == 1)
    n_role = sum(roles.values())
    a(f"{len(roles):,} roles, from {facts['raw_titles']:,} distinct raw titles. Titles are a long tail: "
      f"{singles:,} roles ({pct(singles, len(roles))}) appear on a single posting, and only "
      f"**{len(big):,} roles have {MIN_ROLE} or more postings**, together {pct(sum(big.values()), n_role)} of "
      f"postings. That is the cut-off Preethi's average-salary-by-role query uses (`HAVING COUNT(*) >= "
      f"{MIN_ROLE}`), so her table describes about {pct(sum(big.values()), n_role)} of the market.\n")
    a("| Rank | Role | Postings | Raw spellings merged | Most common spellings |")
    a("|---|---|---|---|---|")
    for i, (k, v) in enumerate(by(roles)[:20], 1):
        ex = facts["examples"].get(k)
        ex_s = ", ".join(f"`{e}`" for e in ex) if ex else ""
        a(f"| {i} | {k} | {v:,} | {facts['spellings'].get(k, 0):,} | {ex_s} |")
    a("")

    a("## Role x city\n")
    dense = sum(1 for v in pairs.values() if v >= 10)
    a(f"{len(pairs):,} role and city pairs; {dense:,} have 10 or more postings, the threshold of the "
      "dashboard's heat-map query (`res_role_city_salary`). The biggest:\n")
    a("| Rank | Role | City | Postings |")
    a("|---|---|---|---|")
    for i, (k, v) in enumerate(by(pairs)[:15], 1):
        r, _, c = k.partition("\t")
        a(f"| {i} | {r} | {c} | {v:,} |")
    a("")

    if raw:
        a("## What duplicates do to roles and cities\n")
        a(f"Jobs 4 and 5 count all {n_raw:,} raw rows. Re-posts are not spread evenly: a few employers "
          "re-post the same vacancy many times, so counting raw rows does not just inflate the numbers, "
          "it changes **which roles look most in demand**.\n")
        rank = {k: i for i, (k, _) in enumerate(by(roles), 1)}
        a("| Raw rank | Role | Raw rows | Clean postings | Clean rank | Raw rows per posting |")
        a("|---|---|---|---|---|---|")
        for i, (k, v) in enumerate(by(raw["role"])[:10], 1):
            c = roles.get(k, 0)
            a(f"| {i} | {k} | {v:,} | {c:,} | {rank.get(k, '—'):,} | {v / max(c, 1):.1f} |")
        a("")
        crank = {k: i for i, (k, _) in enumerate(by(cities), 1)}
        a("| Raw rank | City | Raw rows | Clean postings | Clean rank | Inflation |")
        a("|---|---|---|---|---|---|")
        for i, (k, v) in enumerate(by(raw["city"])[:8], 1):
            c = cities.get(k, 0)
            a(f"| {i} | {k} | {v:,} | {c:,} | {crank.get(k, '—'):,} | +{pct(v - c, c)} |")
        a("")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a('spark-submit --master "local[*]" src/mr_skill_counts.py      # D6, writes the cleaned postings')
    a('spark-submit --master "local[*]" src/mr_role_city_counts.py  # D7')
    a(f"hdfs dfs -cat {OUTPUTS['city'][0]}/part-* | sort -t$'\\t' -k2,2nr | head")
    a("```\n")
    a("Test the mapper without Hadoop, wired the way Streaming wires it:\n")
    a("```bash")
    a("cd src && COUNT_BY=city LOCATION_COL=8 python3 mapreduce/role_city_mapper.py < ../data/raw/jobs_hive.csv \\")
    a("    | LC_ALL=C sort | python3 mapreduce/sum_reducer.py | sort -t$'\\t' -k2,2nr | head")
    a("```\n")

    a("## Hand-off\n")
    a("- **Preethi (Hive):** the three outputs sit in the warehouse, ready for external tables:")
    a("")
    a("```sql")
    for key in OUTPUTS:
        d, table, _ = OUTPUTS[key]
        cols = "role STRING, city STRING" if key == "role_city" else f"{'role' if key == 'role' else 'city'} STRING"
        a(f"CREATE EXTERNAL TABLE IF NOT EXISTS {table} ({cols}, posting_count INT)")
        a(f"ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE LOCATION '{d}';")
    a("```")
    a("")
    a("  Re-run on the current D5 Parquet, her `res_city_demand.posting_count` should equal `mr_city_counts` "
      "and `res_salary_by_role.posting_count` should equal `mr_role_counts` for every role she keeps.")
    a("- **D8:** salary mean and median by location in Spark, grouped on the same `city` column.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
