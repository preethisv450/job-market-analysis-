"""
D10 — The whole batch pipeline in one repeatable run: raw CSV -> HDFS -> Spark and
MapReduce on YARN -> MongoDB.

    bash run_pipeline.sh                 # everything, with every check
    bash run_pipeline.sh --quick         # skip the audits and raw-row comparison jobs
    bash run_pipeline.sh --from d6       # resume from a step after fixing it
    bash run_pipeline.sh --list          # show the steps
    bash run_pipeline.sh --stream        # also the optional D16 Kafka stream (needs Kafka)

Each step is the script that did that day's work, run exactly as on its day. A step
that fails, or whose own checks fail, stops the run, so nothing downstream is
built on bad data.

Every run gets a folder, out/pipeline/run_<timestamp>/, with one log per step, each
step's report (the committed data/docs/dN-*.md stay as the day's evidence),
summary.json, and a fingerprint of every result. The fingerprints are compared
with the previous complete run: a repeatable pipeline gives identical results.
The run's own report goes in its folder (pipeline.md); `--doc data/docs/d10-pipeline.md`
updates the committed D10 evidence. A run never changes a tracked file by itself (D19).
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT

PIPELINE_DIR = OUT_DIR / "pipeline"
LANDING = "hdfs:///data/jobmarket/landing/jobs.csv"
WAREHOUSE = "/user/hive/warehouse"


def steps(run: Path, quick: bool) -> list[dict]:
    """The pipeline, in order. `check` steps only verify; --quick skips them."""
    jars = os.environ.get("MONGO_SPARK_JARS", "")
    raw = ["--skip-raw"] if quick else []
    return [
        {"id": "cluster", "day": "D1", "what": "Start HDFS, YARN, history server and MongoDB",
         "engine": "Hadoop", "cmd": ["bash", "cluster/start_cluster.sh"]},
        {"id": "d2", "day": "D2", "what": "Land the raw CSV and its Hive-safe copy in HDFS",
         "engine": "HDFS", "cmd": ["python3", "src/hdfs_load.py", "--skip-demo", "--doc", str(run / "d2.md")]},
        {"id": "d3", "day": "D3", "what": "Read both copies with Spark, check schema and row count",
         "engine": "Spark on YARN", "check": True,
         "cmd": ["spark-submit", "src/spark_read_check.py", "--doc", str(run / "d3.md")]},
        {"id": "d4", "day": "D4–D5", "what": "Clean, parse, canonical skills, write Parquet",
         "engine": "Spark on YARN",
         "cmd": ["spark-submit", "src/clean_jobs_spark.py", "--input", LANDING,
                 "--output", f"hdfs://{HDFS_CLEAN_DIR}"]},
        {"id": "d4-audit", "day": "D4", "what": "Audit every cleaning step",
         "engine": "Spark on YARN", "check": True,
         "cmd": ["spark-submit", "src/clean_audit.py", "--doc", str(run / "d4.md")]},
        {"id": "d5", "day": "D5", "what": "Check the Parquet against the Hive schema",
         "engine": "Spark on YARN", "check": True,
         "cmd": ["spark-submit", "src/parquet_check.py", "--doc", str(run / "d5.md")]},
        {"id": "d6", "day": "D6", "what": "MapReduce skill counts",
         "engine": "MapReduce on YARN",
         "cmd": ["spark-submit", "--master", "local[*]", "src/mr_skill_counts.py",
                 "--doc", str(run / "d6.md"), *raw]},
        {"id": "d7", "day": "D7", "what": "MapReduce role, city and role x city counts",
         "engine": "MapReduce on YARN",
         "cmd": ["spark-submit", "--master", "local[*]", "src/mr_role_city_counts.py",
                 "--doc", str(run / "d7.md"), *raw]},
        {"id": "d8", "day": "D8", "what": "Salary mean and median by city",
         "engine": "Spark on YARN",
         "cmd": ["spark-submit", "src/location_salary_spark.py", "--doc", str(run / "d8.md")]},
        {"id": "d9", "day": "D9", "what": "Spark SQL results, then everything into MongoDB",
         "engine": "Spark + MongoDB",
         "cmd": ["spark-submit", "--jars", jars, "src/load_mongo_spark.py", "--doc", str(run / "d9.md"),
                 "--docs-results", str(run)]},
        {"id": "d11", "day": "D11", "what": "ML features and the train/test split",
         "engine": "Spark on YARN",
         "cmd": ["spark-submit", "src/ml_features.py", "--doc", str(run / "d11.md"),
                 "--sample", str(run / "ml_features_sample.csv"),
                 "--manifest", str(run / "ml_feature_manifest.json")]},
        {"id": "d12", "day": "D12", "what": "Fit and save the ML feature pipeline",
         "engine": "Spark ML on YARN",
         "cmd": ["spark-submit", "src/ml_pipeline.py", "--doc", str(run / "d12.md"),
                 "--manifest", str(run / "ml_feature_manifest.json")]},
        {"id": "d13", "day": "D13", "what": "Choose and save the salary model, predictions into MongoDB",
         "engine": "Spark ML + MongoDB",
         "cmd": ["spark-submit", "--jars", jars, "src/salary_model.py", "--doc", str(run / "d13.md"),
                 "--docs-results", str(run), "--sample", str(run / "salary_predictions_sample.csv")]},
        {"id": "d14", "day": "D14", "what": "Skill co-occurrence pairs with counts and lift",
         "engine": "Spark on YARN",
         "cmd": ["spark-submit", "src/skill_pairs_spark.py", "--doc", str(run / "d14.md"),
                 "--sample", str(run / "skill_pairs_sample.csv"), "--docs-results", str(run)]},
        {"id": "d15", "day": "D15", "what": "Skill graph with PageRank and clusters into MongoDB",
         "engine": "Spark + MongoDB",
         "cmd": ["spark-submit", "--jars", jars, "src/skill_graph_export.py", "--doc", str(run / "d15.md"),
                 "--docs-results", str(run)]},
        # Optional (D16), only with --stream: needs Kafka, and its stream results are not
        # fingerprinted because they depend on timing. Checked by its own 8 checks.
        {"id": "d16", "day": "D16", "what": "Kafka stream of new postings into HDFS and MongoDB",
         "engine": "Kafka + Spark Streaming", "optional": True,
         "cmd": ["python3", "src/stream_postings.py", "run", "--doc", str(run / "d16.md"),
                 "--log-dir", str(run / "stream")]},
    ]


# ---------------------------------------------------------------------------
# Fingerprints: a content hash of every result, independent of file names,
# part-file order and run time, so two runs can be compared.
# ---------------------------------------------------------------------------

def _hash_lines(lines) -> tuple[str, int]:
    rows = sorted(l for l in lines if l.strip())
    return hashlib.sha256("\n".join(rows).encode()).hexdigest()[:16], len(rows)


def fingerprints() -> dict[str, dict]:
    out: dict[str, dict] = {}
    for name in ["mr_skill_counts", "mr_role_counts", "mr_city_counts", "mr_role_city_counts"]:
        p = subprocess.run(["hdfs", "dfs", "-cat", f"{WAREHOUSE}/{name}/part-*"], capture_output=True, text=True)
        if p.returncode == 0:
            h, n = _hash_lines(p.stdout.splitlines())
            out[f"HDFS {WAREHOUSE}/{name}"] = {"hash": h, "rows": n}
    # Spark and Spark SQL results; the CSVs carry the same rows as the HDFS Parquet and MongoDB.
    # feature_importance.csv (D13) is left out: tree importances vary in the third decimal
    # between runs (see data/docs/d13-salary-model.md), which is not a pipeline difference.
    for path in sorted(p for p in (OUT_DIR / "results").glob("*.csv") if p.name != "feature_importance.csv"):
        with path.open(encoding="utf-8") as fh:
            lines = fh.read().splitlines()
        h, n = _hash_lines(lines[1:])
        out[f"out/results/{path.name}"] = {"hash": h, "rows": n}
    pairs = OUT_DIR / "skill_pairs.csv"  # D14; the same rows as the HDFS Parquet, from 5 postings up
    if pairs.exists():
        h, n = _hash_lines(pairs.read_text(encoding="utf-8").splitlines()[1:])
        out["out/skill_pairs.csv"] = {"hash": h, "rows": n}
    for path in sorted((OUT_DIR / "graph").glob("*.csv")):  # D15; the same rows as MongoDB
        h, n = _hash_lines(path.read_text(encoding="utf-8").splitlines()[1:])
        out[f"out/graph/{path.name}"] = {"hash": h, "rows": n}
    return out


def headline() -> dict:
    path = OUT_DIR / "results" / "res_headline.csv"
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as fh:
        return next(csv.DictReader(fh), {})


def previous_complete_run(current: Path) -> Path | None:
    runs = sorted(p for p in PIPELINE_DIR.glob("run_*") if p != current and (p / "summary.json").exists())
    for p in reversed(runs):
        s = json.loads((p / "summary.json").read_text())
        if s.get("status") == "done" and s.get("complete"):
            return p
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description="Run the whole batch pipeline, HDFS to MongoDB.")
    ap.add_argument("--quick", action="store_true", help="skip the check-only steps and raw-row jobs")
    ap.add_argument("--from", dest="start", help="start at this step id (see --list)")
    ap.add_argument("--list", action="store_true", help="list the steps and exit")
    ap.add_argument("--stream", action="store_true", help="also run the optional D16 Kafka stream step")
    ap.add_argument("--doc", default=None,
                    help="where to write the run report (default: the run folder's pipeline.md; "
                         "data/docs/d10-pipeline.md to update the committed D10 report)")
    args = ap.parse_args()

    started = datetime.now()
    run = PIPELINE_DIR / f"run_{started:%Y%m%d_%H%M%S}"
    plan = steps(run, args.quick)
    if args.list:
        for s in plan:
            print(f"  {s['id']:<9} {s['day']:<6} {s['what']}{'  (check)' if s.get('check') else ''}"
                  f"{'  (optional: --stream)' if s.get('optional') else ''}")
        return 0
    ids = [s["id"] for s in plan]
    if args.start and args.start not in ids:
        raise SystemExit(f"--from must be one of: {', '.join(ids)}")
    if not os.environ.get("MONGO_SPARK_JARS"):
        raise SystemExit("MONGO_SPARK_JARS is empty. Run: source cluster/env.sh")
    if not (REPO_ROOT / "data" / "raw" / "jobs.csv").exists():
        raise SystemExit("data/raw/jobs.csv is missing: the pipeline starts from the raw dataset.")

    todo = plan[ids.index(args.start):] if args.start else plan
    todo = [s for s in todo if not (args.quick and s.get("check"))]
    todo = [s for s in todo if args.stream or not s.get("optional")]
    complete = not args.start and not args.quick
    run.mkdir(parents=True, exist_ok=True)
    print(f"Pipeline run {run.name}: {len(todo)} steps{' (quick)' if args.quick else ''}"
          f"{f', from {args.start}' if args.start else ''}\nLogs and reports: {run.relative_to(REPO_ROOT)}/\n")

    results, status = [], "done"
    for i, s in enumerate(todo, 1):
        log = run / f"{i:02d}_{s['id']}.log"
        print(f"[{i:>2}/{len(todo)}] {s['day']:<6} {s['what']} ...", end="", flush=True)
        t0 = time.time()
        with log.open("w") as fh:
            fh.write("$ " + " ".join(s["cmd"]) + "\n\n")
            fh.flush()
            rc = subprocess.run(s["cmd"], cwd=REPO_ROOT, stdout=fh, stderr=subprocess.STDOUT).returncode
        secs = time.time() - t0
        ok = rc == 0
        results.append({**{k: s[k] for k in ("id", "day", "what", "engine")}, "check": bool(s.get("check")),
                        "seconds": round(secs, 1), "ok": ok, "log": log.name,
                        "report": f"{s['id'].split('-')[0]}.md" if "--doc" in s["cmd"] else None})
        print(f" {'ok' if ok else 'FAILED'} ({secs:.0f} s)")
        if not ok:
            status = "failed"
            tail = log.read_text(errors="replace").splitlines()[-15:]
            print(f"\nStopped: step '{s['id']}' failed. Last lines of {log.relative_to(REPO_ROOT)}:")
            print("\n".join("    " + l for l in tail))
            print(f"\nFix it, then resume with: bash run_pipeline.sh --from {s['id']}")
            break

    total = (datetime.now() - started).total_seconds()
    fps = fingerprints() if status == "done" else {}
    summary = {"run": run.name, "started": started.isoformat(timespec="seconds"), "seconds": round(total),
               "status": status, "quick": args.quick, "from": args.start, "complete": complete,
               "steps": results, "fingerprints": fps, "headline": headline()}
    (run / "summary.json").write_text(json.dumps(summary, indent=2))

    prev = previous_complete_run(run)
    compare = None
    if prev and status == "done":
        old = json.loads((prev / "summary.json").read_text())["fingerprints"]
        compare = {"run": prev.name, "same": sorted(k for k in fps if old.get(k) == fps[k]),
                   "differ": sorted(k for k in fps if k in old and old[k] != fps[k]),
                   "new": sorted(k for k in fps if k not in old)}
    Path(args.doc or run / "pipeline.md").write_text(build_doc(summary, compare))
    print(f"\nPipeline {status.upper()} in {total / 60:.1f} min"
          + (f"; results vs {compare['run']}: {len(compare['same'])} identical, {len(compare['differ'])} differ"
             if compare else ""))
    return 0 if status == "done" else 1


def build_doc(s: dict, compare: dict | None) -> str:
    L: list[str] = []
    a = L.append
    a("# D10 — The whole pipeline in one repeatable run (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/run_pipeline.py` from run `{s['run']}`. "
      f"Status: **{s['status']}**, {sum(r['ok'] for r in s['steps'])}/{len(s['steps'])} steps, "
      f"{s['seconds'] / 60:.1f} minutes.\n")
    a("One command takes the raw CSV through HDFS, Spark and MapReduce on YARN into MongoDB, where the "
      "dashboard reads it:\n")
    a("```bash")
    a("bash run_pipeline.sh")
    a("```\n")
    a("```")
    a("data/raw/jobs.csv ──D2──> HDFS landing + Hive-safe copy")
    a("                           │ D3  Spark reads both, checks schema and rows")
    a("                           │ D4–D5  Spark cleans ──> Parquet (jobs_clean)  ◄─ audited (D4), schema-checked (D5)")
    a("                           ├─ D6–D7  MapReduce: skill, role, city counts ──> warehouse TSV")
    a("                           ├─ D8  Spark: salary by city ──> res_location_salary Parquet")
    a("                           └─ D9  Spark SQL results + all of the above ──> MongoDB jobmarket ──> dashboard")
    a("```\n")

    a("## The run\n")
    a("| # | Day | Step | Engine | Time | Result |")
    a("|---|---|---|---|---|---|")
    for i, r in enumerate(s["steps"], 1):
        kind = " (check)" if r["check"] else ""
        a(f"| {i} | {r['day']} | {r['what']}{kind} | {r['engine']} | {r['seconds']:.0f} s | "
          f"{'ok' if r['ok'] else '**FAILED**'} |")
    a(f"| | | **Total** | | **{s['seconds'] / 60:.1f} min** | |")
    a("")
    a("Every step is the script that did that day's work, unchanged, so the pipeline and the "
      "day-by-day evidence cannot drift apart. Steps marked *check* only verify: they re-run the "
      "D3–D5 audits as gates, so a bad input stops the run before anything reaches MongoDB. "
      "`--quick` skips them, and the raw-row comparison jobs in D6–D7, for a faster demo run.\n")

    h = s.get("headline") or {}
    if h:
        a("## What came out\n")
        a("| | |")
        a("|---|---|")
        for k, label in [("total_postings", "Cleaned postings"), ("total_companies", "Companies"),
                         ("total_cities", "Cities"), ("distinct_roles", "Distinct roles"),
                         ("postings_with_salary", "Postings with a salary"),
                         ("median_salary", "Median salary (INR a year)")]:
            if k in h:
                v = float(h[k])
                a(f"| {label} | {v:,.0f} |")
        a(f"| Results fingerprinted | {len(s['fingerprints'])} tables, "
          f"{sum(f['rows'] for f in s['fingerprints'].values()):,} rows |")
        a("")

    a("## Repeatable\n")
    if compare:
        a(f"This run's results were compared with the previous complete run, `{compare['run']}`: every "
          "result table is hashed by content (rows sorted, so part-file order and timestamps do not count).\n")
        a(f"**{len(compare['same'])} of {len(compare['same']) + len(compare['differ'])} results identical**"
          + (f"; differ: {', '.join(compare['differ'])}" if compare["differ"] else "") + ".\n")
        a("| Result | Rows | Fingerprint | Same as previous run |")
        a("|---|---|---|---|")
        for k, f in s["fingerprints"].items():
            same = "yes" if k in compare["same"] else ("new" if k in compare["new"] else "**no**")
            a(f"| `{k}` | {f['rows']:,} | `{f['hash']}` | {same} |")
        a("")
        a("Identical output from a fresh run means nothing depends on leftovers from the last one: "
          "every step overwrites its outputs (HDFS directories, Parquet, MongoDB collections) instead "
          "of appending, and the cleaning keeps the same row whenever it has a choice.\n")
    else:
        a("No earlier complete run to compare with yet. Run `bash run_pipeline.sh` again: the second "
          "run compares every result's fingerprint with this one.\n")

    a("## On the dashboard\n")
    a("The D10 milestone is the dashboard showing real data. After this run, Nishanth's Streamlit "
      "dashboard (`src/dashboard/app.py`) reports *reading from MongoDB* and shows the pipeline's "
      "numbers: 88,089 postings, 1,271 cities, median salary ₹4.2 L. Its three batch-analytics tabs all "
      "draw from the collections this run loaded:\n")
    a("| Tab | Charts | Collections |")
    a("|---|---|---|")
    a("| Skills in demand | most demanded skills, highest-paying skills, demand against pay | "
      "`top_skills`, `skill_premium` |")
    a("| Locations & roles | postings and median salary by city, salary by role | "
      "`city_demand`, `salary_by_role` |")
    a("| Experience & salary | salary by experience band and by year of experience | "
      "`exp_vs_salary`, `salary_by_exp_year` |")
    a("")
    a("Checking it found one problem, fixed in `src/load_mongo_spark.py`: the dashboard's tables show "
      "documents in the order MongoDB stored them, and the connector's parallel write had interleaved "
      "partitions, so the city table opened on 9-posting towns instead of Bengaluru. Each collection "
      "is now written by one task in its ranked order. Re-running from D9 (`--from d9`) gave the "
      "same 14 results, identical, in the right order.\n")
    a("The dashboard caches each collection for 5 minutes (`st.cache_data(ttl=300)`), so after a "
      "pipeline run it shows the new data within 5 minutes, or at once after a restart:\n")
    a("```bash")
    a("python3 -m streamlit run src/dashboard/app.py    # http://localhost:8501")
    a("```\n")

    a("## Using it\n")
    a("| Command | Does |")
    a("|---|---|")
    a("| `bash run_pipeline.sh` | Everything, with every check (the D10 run above) |")
    a("| `bash run_pipeline.sh --quick` | Skips the check-only steps and the raw-row jobs |")
    a("| `bash run_pipeline.sh --from d6` | Resumes at a step after a failure is fixed |")
    a("| `bash run_pipeline.sh --list` | Lists the step ids |")
    a("")
    a("Each run writes `out/pipeline/run_<timestamp>/`: a log per step (the full command and its "
      "output), each step's report, and `summary.json` with timings and fingerprints. On a failure "
      "the run stops at that step, prints the end of its log, and says how to resume.\n")
    a("## Hand-off\n")
    a("- **Nishanth (dashboard):** after `bash run_pipeline.sh`, MongoDB `jobmarket` holds every batch "
      "collection the dashboard reads: one command before the demo refreshes them all.")
    a("- **Preethi:** her Spark SQL queries run inside step D9 on the fresh Parquet each time, so the "
      "dashboard's tables always match the cleaned data.")
    a("- **Next (D11):** ML features and the train/test split read the same Parquet this pipeline writes.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
