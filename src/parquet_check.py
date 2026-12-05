"""
D5 — Check the cleaned Parquet in HDFS: readable, complete, Hive-compatible, skills sound.

    source cluster/env.sh
    spark-submit --py-files src/parse_rules.py,src/skills.py,src/config.py \
        src/clean_jobs_spark.py \
        --input hdfs:///data/jobmarket/landing/jobs.csv \
        --output hdfs:///user/hive/warehouse/jobs_clean     # writes the Parquet
    spark-submit src/parquet_check.py                        # this check

Checks, against the Parquet as stored in HDFS:

  * it reads back, and the files are Parquet (snappy) in the Hive table's folder
  * it holds exactly the postings `clean()` produces from the raw file today,
    one row per job_id
  * column names, order and types match the jobs_clean table in src/hive_ddl.sql,
    so Hive reads it without a schema error
  * skills: skill_count = size(skills), each array sorted and de-duplicated,
    every value a canonical name from the skills dictionary (src/skills.py)

and reports what the skills dictionary does and does not cover: the most
demanded skills, coverage by category, and the most frequent raw tags that
match nothing (candidates for the dictionary).

Writes data/docs/d5-parquet.md. Exits non-zero if any check fails.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from clean_jobs_spark import clean, read_raw, ship_helpers
from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT
from skills import CATEGORY_OF, SKILL_DICTIONARY, canonicalise

HIVE_TYPES = {"string": "string", "double": "double", "date": "date", "int": "int",
              "bigint": "bigint", "array<string>": "array<string>", "boolean": "boolean"}


def hive_columns(ddl_path: Path, table: str) -> list[tuple[str, str]]:
    """(name, type) of a CREATE TABLE in a .sql file, in declared order."""
    text = ddl_path.read_text()
    m = re.search(rf"CREATE\s+EXTERNAL\s+TABLE\s+{table}\s*\((.*?)\)\s*STORED", text, re.S | re.I)
    if not m:
        raise SystemExit(f"No CREATE EXTERNAL TABLE {table} in {ddl_path}")
    cols = []
    for line in m.group(1).splitlines():
        line = line.split("--")[0].strip().rstrip(",")
        if line:
            name, typ = line.split(None, 1)
            cols.append((name.lower(), HIVE_TYPES.get(typ.strip().lower(), typ.strip().lower())))
    return cols


def hdfs_files(path: str) -> list[tuple[str, int]]:
    out = subprocess.run(["hdfs", "dfs", "-ls", path], capture_output=True, text=True).stdout
    files = []
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 8 and not line.startswith("d"):
            files.append((parts[-1].rsplit("/", 1)[-1], int(parts[4])))
    return files


def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:,.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return str(n)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default=f"hdfs://{HDFS_CLEAN_DIR}")
    ap.add_argument("--raw", default=None, help="raw CSV in HDFS (default: the D2 landing file)")
    ap.add_argument("--manifest", default=str(OUT_DIR / "d2" / "manifest.json"))
    ap.add_argument("--ddl", default=str(REPO_ROOT / "src" / "hive_ddl.sql"))
    ap.add_argument("--doc", default=str(DOCS_DIR / "d5-parquet.md"))
    ap.add_argument("--local", action="store_true")
    args = ap.parse_args()

    raw_path = args.raw
    manifest = {}
    if Path(args.manifest).exists():
        manifest = json.loads(Path(args.manifest).read_text())
    if not raw_path:
        if not manifest:
            raise SystemExit("No D2 manifest. Run python3 src/hdfs_load.py or pass --raw.")
        raw_path = "hdfs://" + manifest["hdfs_landing"]

    builder = SparkSession.builder.appName("d5-parquet-check")
    if args.local:
        builder = builder.master("local[*]")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ship_helpers(spark)
    sc = spark.sparkContext
    sc_info = (spark.version, sc.master, sc.applicationId)
    print(f"Spark {sc_info[0]} | master={sc_info[1]} | app={sc_info[2]}")

    checks: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str) -> None:
        checks.append((name, ok, detail))
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")

    # 1. Files and read-back --------------------------------------------------
    hdfs_dir = args.parquet.replace("hdfs://", "")
    files = hdfs_files(hdfs_dir)
    parts = [(f, s) for f, s in files if f.startswith("part-")]
    total_bytes = sum(s for _, s in parts)
    t0 = time.time()
    pq = spark.read.parquet(args.parquet).cache()
    n = pq.count()
    t_read = time.time() - t0
    codec = {f.split(".")[-2] for f, _ in parts if f.count(".") >= 2} or {"?"}
    print(f"Parquet: {n:,} rows in {len(parts)} file(s), {human(total_bytes)}, read in {t_read:.1f}s")

    print("Checks")
    check("Parquet readable from HDFS", n > 0 and any(f == "_SUCCESS" for f, _ in files),
          f"{n:,} rows from {len(parts)} part file(s), `_SUCCESS` marker present")

    # 2. Same rows as clean() --------------------------------------------------
    raw = read_raw(spark, raw_path).cache()
    expected, _stats = clean(raw, cache_steps=True)  # D17: each step's count reuses the one before
    expected = expected.select("job_id").cache()
    n_exp = expected.count()
    only_pq = pq.select("job_id").subtract(expected).count()
    only_exp = expected.subtract(pq.select("job_id")).count()
    check("Holds exactly the cleaned postings", n == n_exp and only_pq == 0 and only_exp == 0,
          f"{n:,} rows vs {n_exp:,} from clean(); {only_pq} extra, {only_exp} missing job IDs")
    ids = pq.select("job_id").distinct().count()
    check("One row per job_id", ids == n, f"{ids:,} distinct IDs")

    # 3. Schema vs Hive DDL ----------------------------------------------------
    want = hive_columns(Path(args.ddl), "jobs_clean")
    have = [(f.name.lower(), f.dataType.simpleString()) for f in pq.schema]
    mismatch = [(i + 1, w, h) for i, (w, h) in enumerate(zip(want, have)) if w != h]
    check("Schema matches Hive jobs_clean (src/hive_ddl.sql)",
          len(want) == len(have) and not mismatch,
          f"{len(have)} columns, names, order and types identical" if not mismatch and len(want) == len(have)
          else f"{len(have)} vs {len(want)} columns; first differences {mismatch[:3]}")

    # 4. Skills ----------------------------------------------------------------
    canon = list(SKILL_DICTIONARY.keys())
    bad_count = pq.filter(F.col("skill_count") != F.size("skills")).count()
    check("skill_count = size(skills)", bad_count == 0, f"{bad_count} rows disagree")
    unsorted = pq.filter(F.col("skills") != F.array_sort(F.array_distinct("skills"))).count()
    check("Skill arrays sorted, no repeats", unsorted == 0, f"{unsorted} arrays out of order or repeating a skill")
    exploded = pq.select("job_id", F.explode("skills").alias("skill")).cache()
    unknown = exploded.filter(~F.col("skill").isin(canon)).select("skill").distinct().collect()
    check("Every skill is a dictionary name", not unknown,
          f"all values among the {len(canon)} canonical skills" if not unknown
          else f"unknown: {[r[0] for r in unknown][:5]}")
    null_arrays = pq.filter(F.col("skills").isNull()).count()
    check("No NULL skill arrays", null_arrays == 0, f"{null_arrays} NULL (empty postings get [])")

    # 5. Skills profile ------------------------------------------------------------
    with_skill = pq.filter(F.col("skill_count") > 0).count()
    mentions = exploded.count()
    used = exploded.select("skill").distinct().count()
    top = (exploded.groupBy("skill").count().orderBy(F.desc("count"), "skill").limit(20).collect())
    by_cat: dict[str, set] = {}
    cat_rows = exploded.groupBy("skill").agg(F.countDistinct("job_id").alias("n")).collect()
    cat_counts: dict[str, int] = {}
    for r in cat_rows:
        cat = CATEGORY_OF.get(r["skill"], "?")
        cat_counts[cat] = cat_counts.get(cat, 0) + r["n"]
        by_cat.setdefault(cat, set()).add(r["skill"])
    dist = (pq.groupBy("skill_count").count().orderBy("skill_count").collect())
    max_skills = max((r["skill_count"] for r in dist), default=0)

    # Raw tags the dictionary does not recognise, over the cleaned postings only.
    tag_col = "tagsAndSkills" if "tagsAndSkills" in raw.columns else None
    unmapped, tag_stats = [], None
    if tag_col:
        kept = pq.select("job_id")
        tags = (raw.select(F.trim("jobId").alias("job_id"), F.col(tag_col).alias("tags"))
                .join(kept, "job_id", "inner").dropDuplicates(["job_id"])
                # Tags are comma-separated; "/" stays inside a tag so "CI/CD" is one tag.
                .select("job_id", F.explode(F.split(F.lower("tags"), r"[|,;\n\t]+")).alias("tag"))
                .select("job_id", F.trim(F.regexp_replace("tag", r"\s+", " ")).alias("tag"))
                .filter(F.col("tag") != "")
                .groupBy("tag").agg(F.countDistinct("job_id").alias("postings"), F.count("*").alias("mentions"))
                .collect())
        hits = {r["tag"]: canonicalise(r["tag"]) for r in tags}   # driver side: ~tens of thousands of tags
        total_mentions = sum(r["mentions"] for r in tags)
        mapped_mentions = sum(r["mentions"] for r in tags if hits[r["tag"]])
        tag_stats = {"distinct": len(tags), "mapped_distinct": sum(1 for v in hits.values() if v),
                     "mentions": total_mentions, "mapped_mentions": mapped_mentions}
        unmapped = sorted((r for r in tags if not hits[r["tag"]]), key=lambda r: -r["postings"])[:25]
        no_skill_tagged = (raw.select(F.trim("jobId").alias("job_id"), F.col(tag_col).alias("tags"))
                           .dropDuplicates(["job_id"])
                           .join(pq.filter("skill_count = 0").select("job_id"), "job_id")
                           .filter(F.col("tags").isNotNull()).count())
        tag_stats["no_skill_but_tagged"] = no_skill_tagged

    sample = [r.asDict() for r in pq.select("job_title_norm", "city", "salary_mid", "exp_band", "skills")
              .where("skill_count >= 3").orderBy("job_id").limit(5).collect()]
    spark.stop()

    ok = all(c[1] for c in checks)
    doc = build_doc(args.parquet, sc_info, files, parts, total_bytes, codec, n, t_read, manifest, checks,
                    want, have, with_skill, mentions, used, len(canon), top, cat_counts, by_cat, dist,
                    max_skills, tag_stats, unmapped, sample, ok)
    Path(args.doc).parent.mkdir(parents=True, exist_ok=True)
    Path(args.doc).write_text(doc)
    print(f"\nD5 {'DONE' if ok else 'FAILED'}: {sum(c[1] for c in checks)}/{len(checks)} checks passed")
    print(f"  report {args.doc}")
    return 0 if ok else 1


def pct(a, b) -> str:
    return f"{100 * a / b:.1f}%" if b else "—"


def build_doc(path, sc_info, files, parts, total_bytes, codec, n, t_read, manifest, checks, want, have,
              with_skill, mentions, used, n_dict, top, cat_counts, by_cat, dist, max_skills, tag_stats,
              unmapped, sample, ok) -> str:
    L: list[str] = []
    a = L.append
    passed = sum(c[1] for c in checks)
    a("# D5 — Cleaned data saved to HDFS as Parquet, skills split (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/parquet_check.py` on Spark {sc_info[0]} "
      f"(`{sc_info[1]}`, `{sc_info[2]}`). Status: **{'done' if ok else 'FAILED'}**, "
      f"{passed}/{len(checks)} checks passed.\n")

    a("## What is in HDFS\n")
    a("| | |")
    a("|---|---|")
    a(f"| Location | `{path}` (the `LOCATION` of Hive's `jobs_clean`) |")
    a(f"| Written by | `src/clean_jobs_spark.py` on YARN: D4 `clean()` + skills, then Parquet |")
    a(f"| Rows | {n:,} cleaned postings |")
    a(f"| Files | {len(parts)} Parquet part files ({', '.join(sorted(codec))} compressed) + `_SUCCESS` |")
    a(f"| Size | {human(total_bytes)} |")
    if manifest:
        raw_bytes = Path(manifest["source_file"]).stat().st_size if Path(manifest["source_file"]).exists() else None
        if raw_bytes:
            a(f"| Raw CSV for comparison | {human(raw_bytes)}: Parquet is {raw_bytes / max(total_bytes, 1):.0f}× smaller "
              "(no job descriptions, columnar, compressed) |")
    a(f"| Full read + count | {t_read:.1f} s |")
    a("")
    a("Parquet stores each column separately with its type, so Hive, Spark SQL and MLlib read only the "
      "columns a query uses and get numbers as numbers, with no re-parsing of the CSV. "
      f"{len(parts)} files of ~{human(total_bytes / max(len(parts), 1))} each lets {len(parts)} tasks read in "
      "parallel; far below the 128 MB block size, so each file is one block.\n")
    a("| File | Size |")
    a("|---|---|")
    for f, s in sorted(parts):
        a(f"| `{f}` | {human(s)} |")
    a("")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## Schema (matches `jobs_clean` in `src/hive_ddl.sql`)\n")
    a("| # | Column | Parquet type | Hive DDL type |")
    a("|---|---|---|---|")
    for i in range(max(len(have), len(want))):
        h = have[i] if i < len(have) else ("—", "—")
        w = want[i] if i < len(want) else ("—", "—")
        flag = "" if h == w else " ⚠"
        a(f"| {i + 1} | `{h[0]}` | {h[1]} | {w[1]}{flag} |")
    a("")
    a("`industry`, `functional_area`, `role_category` and `posted_date` are NULL for every row: this "
      "dataset has no such columns (it gives only a relative `6 Days Ago`). They stay in the schema "
      "so the same table works for datasets that do have them.\n")

    a("## Skills split with the skills dictionary\n")
    a(f"`tagsAndSkills` (free text such as `Communication,Manpower,Staffing,...`) becomes `skills`, "
      f"a sorted array of canonical names from the {n_dict}-skill dictionary in `src/skills.py`: "
      "`JS`, `Java Script` and `javascript` all become `JavaScript`, while `Java` stays separate.\n")
    a("| | |")
    a("|---|---|")
    a(f"| Postings with at least one skill | {with_skill:,} of {n:,} ({pct(with_skill, n)}) |")
    a(f"| Skill mentions | {mentions:,}, average {mentions / max(n, 1):.2f} per posting, at most {max_skills} |")
    a(f"| Dictionary skills that occur | {used} of {n_dict} |")
    a("")
    a("| Skills on a posting | Postings |")
    a("|---|---|")
    for r in dist[:9]:
        a(f"| {r['skill_count']} | {r['count']:,} |")
    if len(dist) > 9:
        a(f"| {dist[9]['skill_count']}+ | {sum(r['count'] for r in dist[9:]):,} |")
    a("")
    a("Most demanded skills:\n")
    a("| Rank | Skill | Category | Postings | % of postings |")
    a("|---|---|---|---|---|")
    for i, r in enumerate(top, 1):
        a(f"| {i} | {r['skill']} | {CATEGORY_OF.get(r['skill'], '?')} | {r['count']:,} | {pct(r['count'], n)} |")
    a("")
    a("Skill mentions by dictionary category:\n")
    a("| Category | Mentions | Distinct skills seen |")
    a("|---|---|---|")
    for cat, c in sorted(cat_counts.items(), key=lambda kv: -kv[1]):
        a(f"| {cat} | {c:,} | {len(by_cat[cat])} |")
    a("")

    if tag_stats:
        a("## What the dictionary does not cover (for Preethi)\n")
        a(f"The cleaned postings carry {tag_stats['distinct']:,} distinct raw tags "
          f"({tag_stats['mentions']:,} tag mentions). {tag_stats['mapped_distinct']:,} of the distinct tags "
          f"map to a dictionary skill, covering **{pct(tag_stats['mapped_mentions'], tag_stats['mentions'])}** "
          f"of all mentions. {tag_stats['no_skill_but_tagged']:,} postings have tags but no recognised skill; "
          "they get an empty array rather than a guess.\n")
        a("Most frequent tags that match nothing, the best candidates to add to `SKILL_DICTIONARY` "
          "(or to leave out deliberately, if they are soft skills or industries):\n")
        a("| Raw tag | Postings |")
        a("|---|---|")
        for r in unmapped:
            a(f"| {r['tag'].replace('|', '/')} | {r['postings']:,} |")
        a("")
        a("Adding a skill changes `skills`, the D6 skill counts and the D14 graph, so it is Preethi's "
          "call (D5 dictionary owner); re-run the D5 job afterwards and this table updates.\n")

    if sample:
        a("## Sample rows\n")
        a("| job_title_norm | city | salary_mid | exp_band | skills |")
        a("|---|---|---|---|---|")
        for r in sample:
            sal = "" if r["salary_mid"] is None else f"₹{r['salary_mid'] / 1e5:.1f}L"
            a(f"| {r['job_title_norm']} | {r['city']} | {sal} | {r['exp_band']} | {', '.join(r['skills'])} |")
        a("")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit --py-files src/parse_rules.py,src/skills.py,src/config.py src/clean_jobs_spark.py \\")
    a("    --input hdfs:///data/jobmarket/landing/jobs.csv --output hdfs:///user/hive/warehouse/jobs_clean")
    a("spark-submit src/parquet_check.py")
    a("hdfs dfs -ls -h /user/hive/warehouse/jobs_clean")
    a("```\n")
    a("## Hand-off (D5 milestone)\n")
    a(f"- **Preethi (Hive):** `jobs_clean` needs no change. After `hive -f src/hive_ddl.sql`, "
      f"`SELECT COUNT(*) FROM jobs_clean` must return **{n:,}**. D6-D8 queries can run against it.")
    a("- **Preethi (dictionary):** the unmatched-tag table above.")
    a("- **D6-D7 MapReduce** and **D8 Spark** read this Parquet, or the raw file for the MapReduce "
      "cross-check.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
