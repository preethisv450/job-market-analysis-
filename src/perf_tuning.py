"""
D17 — Performance tuning: partitioning and caching, with before and after timings.

    source cluster/env.sh
    python3 src/perf_tuning.py bench                      # the cleaning job, one change at a time
    python3 src/perf_tuning.py doc --before run_A --after run_B [--after run_C]

`bench` runs the D4–D5 cleaning job (clean_jobs_spark.py) several times in each of
four set-ups, adding one change at a time, writes each output to a scratch HDFS
folder and checks that every set-up writes exactly the rows of the production
Parquet. `doc` compares two full pipeline runs (src/run_pipeline.py) step by step,
reads each step's Spark applications from their event logs (src/spark_profile.py:
the numbers the Spark UI shows), checks that the results' fingerprints are
identical, and writes data/docs/d17-performance.md.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT
from spark_profile import event_logs, profile

PERF_DIR = OUT_DIR / "perf"
PIPELINE_DIR = OUT_DIR / "pipeline"
LANDING = "hdfs:///data/jobmarket/landing/jobs.csv"
BENCH_HDFS = "/data/jobmarket/perf"

# The cleaning job, one change at a time. Each adds to the one before.
#   pyc:        executors' Python workers write no .pyc caches (spark-defaults, found in D16)
#   partitions: rows spread evenly over 8 partitions before the Python parsing UDFs,
#               instead of the 5 uneven ones adaptive execution picks; the write needs no
#               second shuffle
#   cache:      each cleaning step's result is cached as its count computes it, so the
#               next step and the write do not redo the earlier shuffles
VARIANTS = [
    ("before", "As at D16: no tuning", {"pyc": False, "spread": False, "cache": False}),
    ("pyc", "+ no .pyc writing on executors", {"pyc": True, "spread": False, "cache": False}),
    ("partitions", "+ 8 even partitions before parsing", {"pyc": True, "spread": True, "cache": False}),
    ("cache", "+ each cleaning step cached", {"pyc": True, "spread": True, "cache": True}),
]


# ---------------------------------------------------------------------------
# Pipeline runs: which Spark applications belong to which step.
# ---------------------------------------------------------------------------

def load_run(name: str) -> dict:
    path = PIPELINE_DIR / name / "summary.json"
    if not path.exists():
        raise SystemExit(f"No {path}")
    s = json.loads(path.read_text())
    t = datetime.fromisoformat(s["started"]).timestamp()
    logs = event_logs(since=t - 1, until=t + s["seconds"] + 5)
    apps = [profile(p) for p in logs]
    for st in s["steps"]:
        st["window"] = (t, t + st["seconds"])
        t += st["seconds"]
        st["apps"] = [a for a in apps if st["window"][0] - 1 <= a["start"] <= st["window"][1]]
    return s


def step_spark(st: dict) -> dict:
    """A step's Spark totals over its applications."""
    apps = st["apps"]
    keys = ("run_s", "cpu_s", "gc_s", "shuffle_write", "spill", "tasks", "stages")
    out = {k: sum(a["totals"][k] for a in apps) for k in keys}
    out["apps"] = len(apps)
    out["wall_s"] = sum(a["wall_s"] for a in apps)
    out["startup_s"] = sum(a.get("startup_s", 0) for a in apps)
    out["skipped"] = sum(a["skipped_stages"] for a in apps)
    out["jobs"] = sum(a["jobs"] for a in apps)
    firsts = [v for a in apps for v in a["first_task_s"].values()]
    out["first_task_max"] = max(firsts) if firsts else 0
    return out


# ---------------------------------------------------------------------------
# bench: the cleaning job, one change at a time.
# ---------------------------------------------------------------------------

def conf_without_pyc() -> Path:
    """A copy of the cluster's Spark conf without the D16 .pyc setting: the 'before' set-up."""
    src = Path(os.environ["SPARK_CONF_DIR"])
    # Under ~/bigdata, not the repo: Spark's launch scripts break on the spaces in the repo path.
    dst = Path(os.environ.get("BIGDATA_HOME", Path.home() / "bigdata")) / "tmp" / "conf-before-d17"
    dst.mkdir(parents=True, exist_ok=True)
    for f in src.iterdir():
        if f.is_file():
            text = f.read_text()
            if f.name == "spark-defaults.conf":
                text = "\n".join(l for l in text.splitlines() if "PYTHONDONTWRITEBYTECODE" not in l) + "\n"
            (dst / f.name).write_text(text)
    return dst


def bench_cmd(name: str, opts: dict) -> list[str]:
    cmd = ["spark-submit", "src/clean_jobs_spark.py", "--input", LANDING,
           "--output", f"hdfs://{BENCH_HDFS}/clean_{name}",
           "--repartition-at", "parse" if opts["spread"] else "write"]
    return cmd + ([] if opts["cache"] else ["--no-cache"])


def run_bench(repeats: int) -> dict:
    before_conf = conf_without_pyc()
    runs = []
    for r in range(1, repeats + 1):
        for name, label, opts in VARIANTS:  # interleaved, so drift over time hits every set-up alike
            env = dict(os.environ)
            if not opts["pyc"]:
                env["SPARK_CONF_DIR"] = str(before_conf)
            log = PERF_DIR / "bench" / f"{name}_{r}.log"
            log.parent.mkdir(parents=True, exist_ok=True)
            t0 = time.time()
            with log.open("w") as fh:
                rc = subprocess.run(bench_cmd(name, opts), cwd=REPO_ROOT, env=env,
                                    stdout=fh, stderr=subprocess.STDOUT).returncode
            secs = time.time() - t0
            if rc != 0:
                raise SystemExit(f"{name} run {r} failed; see {log}")
            apps = [profile(p) for p in event_logs(since=t0 - 1, until=t0 + secs)]
            app = apps[-1] if apps else None
            slow = max(app["stages"].values(), key=lambda s: s["seconds"]) if app else {}
            runs.append({"variant": name, "repeat": r, "seconds": round(secs, 1),
                         "app": app["id"] if app else None, "app_wall_s": round(app["wall_s"], 1) if app else None,
                         "startup_s": round(app.get("startup_s", 0), 1) if app else None,
                         "tasks": app["totals"]["tasks"] if app else None,
                         "stages": app["totals"]["stages"] if app else None,
                         "task_s": round(app["totals"]["run_s"], 1) if app else None,
                         "shuffle_mb": round(app["totals"]["shuffle_write"] / 1e6, 1) if app else None,
                         "slowest_stage_s": round(slow.get("seconds", 0), 1),
                         "slowest_stage_tasks": slow.get("tasks"),
                         "slowest_stage_longest_task_s": round(slow.get("max_task_s", 0), 1)})
            print(f"  run {r} {name:<11} {secs:6.1f} s   slowest stage {slow.get('seconds', 0):5.1f} s "
                  f"in {slow.get('tasks')} tasks (longest {slow.get('max_task_s', 0):.1f} s)", flush=True)
    out = {"repeats": repeats, "runs": runs,
           "variants": [{"name": n, "label": l, **o} for n, l, o in VARIANTS]}
    (PERF_DIR / "bench.json").write_text(json.dumps(out, indent=2))
    return out


def verify_bench() -> None:
    """spark-submit only: every set-up's output holds exactly the production Parquet's rows."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("d17-bench-verify").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ref = spark.read.parquet(f"hdfs://{HDFS_CLEAN_DIR}").cache()
    n_ref = ref.count()
    result = {"reference": HDFS_CLEAN_DIR, "reference_rows": n_ref, "variants": {}}
    for name, _label, _opts in VARIANTS:
        df = spark.read.parquet(f"hdfs://{BENCH_HDFS}/clean_{name}").select(*ref.columns).cache()
        n = df.count()
        extra, missing = df.exceptAll(ref).count(), ref.exceptAll(df).count()
        ls = subprocess.run(["hdfs", "dfs", "-ls", f"{BENCH_HDFS}/clean_{name}"], capture_output=True, text=True)
        files = sum(1 for l in ls.stdout.splitlines() if "/part-" in l)
        result["variants"][name] = {"rows": n, "extra": extra, "missing": missing, "files": files,
                                    "identical": n == n_ref and extra == 0 and missing == 0}
        print(f"  {name:<11} {n:,} rows, {files} files, {extra} extra, {missing} missing "
              f"-> {'identical' if result['variants'][name]['identical'] else 'DIFFERENT'}", flush=True)
        df.unpersist()
    spark.stop()
    (PERF_DIR / "bench_verify.json").write_text(json.dumps(result, indent=2))


def bench_trees(repeats: int) -> None:
    """spark-submit only: D13's two slowest fits, with and without cacheNodeIds.

    Fits the forest D13 chose (120 trees, 12 deep) and the largest boosted-trees setting
    (100 rounds, 6 deep) on one cross-validation fold's training rows, as D13 does, and
    checks both set-ups predict the same salaries for the test set."""
    from pyspark.ml import PipelineModel
    from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
    from pyspark.sql import SparkSession, functions as F
    from ml_features import ML_DIR, PIPELINE_INPUTS
    from ml_pipeline import MODEL_DIR as FEATURE_MODEL
    from salary_model import FOLDS, FOLD_SEED, SEED

    spark = SparkSession.builder.appName("d17-bench-trees").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    fp = PipelineModel.load(f"hdfs://{FEATURE_MODEL}")
    sets = {n: fp.transform(spark.read.parquet(f"hdfs://{ML_DIR}/{n}").select(*PIPELINE_INPUTS, "label"))
            .select("job_id", "label", "features") for n in ("train", "test")}
    fold = F.pmod(F.xxhash64("job_id", F.lit(FOLD_SEED)), F.lit(FOLDS))
    train = sets["train"].filter(fold != 0).cache()   # fold 0 held out, as in D13's cross-validation
    test = sets["test"].cache()
    n_train, n_test = train.count(), test.count()
    models = {
        "rf": lambda c: RandomForestRegressor(featuresCol="features", labelCol="label", maxBins=64, seed=SEED,
                                              numTrees=120, maxDepth=12, cacheNodeIds=c),
        "gbt": lambda c: GBTRegressor(featuresCol="features", labelCol="label", maxBins=64, stepSize=0.1,
                                      seed=SEED, maxDepth=6, maxIter=100, cacheNodeIds=c),
    }
    out = {"train_rows": n_train, "test_rows": n_test, "runs": [], "agreement": {}}
    for name, make in models.items():
        preds = {}
        for r in range(1, repeats + 1):
            for cache in (False, True):
                t0 = time.time()
                m = make(cache).fit(train)
                secs = time.time() - t0
                p = {row["job_id"]: row["prediction"] for row in
                     m.transform(test).select("job_id", "prediction").collect()}
                preds.setdefault(cache, p)
                out["runs"].append({"model": name, "cacheNodeIds": cache, "repeat": r, "seconds": round(secs, 1)})
                print(f"  {name:<4} cacheNodeIds={str(cache):<5} run {r}: {secs:6.1f} s", flush=True)
        diff = max(abs(preds[False][k] - preds[True][k]) for k in preds[False])
        same_rupees = sum(round(math.exp(preds[False][k]), -3) == round(math.exp(preds[True][k]), -3)
                          for k in preds[False])
        out["agreement"][name] = {"max_abs_diff_log": diff, "same_to_1000_rupees": same_rupees,
                                  "test_rows": len(preds[False])}
        print(f"  {name}: largest difference {diff:.2e} in log salary; {same_rupees:,} of {len(preds[False]):,} "
              f"predictions identical to the nearest ₹1,000", flush=True)
    spark.stop()
    (PERF_DIR / "bench_trees.json").write_text(json.dumps(out, indent=2))


# ---------------------------------------------------------------------------
# doc: before and after, step by step.
# ---------------------------------------------------------------------------

def _mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def _span(xs) -> str:
    xs = [x for x in xs if x is not None]
    if len(xs) < 2:
        return ""
    return f" ({min(xs):.0f}–{max(xs):.0f})"


def _pct(a, b) -> str:
    if not a or b is None:
        return ""
    d = (b - a) / a * 100
    return f"{d:+.0f}%"


def compare_runs(befores: list[dict], afters: list[dict]) -> list[dict]:
    rows = []
    for st in befores[0]["steps"]:
        sid = st["id"]
        b = [next(x for x in r["steps"] if x["id"] == sid) for r in befores]
        a = [next((x for x in r["steps"] if x["id"] == sid), None) for r in afters]
        a = [x for x in a if x]
        sb, sa = [step_spark(x) for x in b], [step_spark(x) for x in a]
        rows.append({"id": sid, "day": st["day"], "what": st["what"], "engine": st["engine"],
                     "check": st.get("check", False),
                     "before": [x["seconds"] for x in b], "after": [x["seconds"] for x in a],
                     "spark_before": sb, "spark_after": sa,
                     "slow_before": slowest_stage(b[0]), "slow_after": slowest_stage(a[0]) if a else None})
    return rows


def write_doc(args) -> int:
    befores = [load_run(n) for n in args.before]
    afters = [load_run(n) for n in args.after]
    rows = compare_runs(befores, afters)
    bench = json.loads((PERF_DIR / "bench.json").read_text()) if (PERF_DIR / "bench.json").exists() else None
    verify = (json.loads((PERF_DIR / "bench_verify.json").read_text())
              if (PERF_DIR / "bench_verify.json").exists() else None)
    fp_b = befores[-1]["fingerprints"]
    fp_a = [r["fingerprints"] for r in afters]
    same = sorted(k for k in fp_b if all(f.get(k) == fp_b[k] for f in fp_a))
    differ = sorted(k for k in fp_b if any(k in f and f[k] != fp_b[k] for f in fp_a))
    data = {"rows": rows, "bench": bench, "verify": verify, "same": same, "differ": differ,
            "before_runs": [r["run"] for r in befores], "after_runs": [r["run"] for r in afters],
            "before_total": [r["seconds"] for r in befores], "after_total": [r["seconds"] for r in afters],
            "fingerprints": fp_b}
    (PERF_DIR / "compare.json").write_text(json.dumps(
        {k: v for k, v in data.items() if k != "rows"} | {"steps": [
            {k: r[k] for k in ("id", "day", "what", "before", "after")} for r in rows]}, indent=2, default=str))
    csv_path = DOCS_DIR / "results" / "d17_timings.csv"
    with csv_path.open("w", encoding="utf-8") as fh:
        fh.write("step,day,what,engine,before_s,after_s,change_pct\n")
        for r in rows:
            b, a = _mean(r["before"]), _mean(r["after"])
            fh.write(f"{r['id']},{r['day']},\"{r['what']}\",{r['engine']},{b:.1f},{a:.1f},"
                     f"{(a - b) / b * 100:.1f}\n")
        b, a = _mean(data["before_total"]), _mean(data["after_total"])
        fh.write(f"total,,Whole pipeline,,{b:.1f},{a:.1f},{(a - b) / b * 100:.1f}\n")
    Path(args.doc).write_text(build_doc(data))
    print(f"Wrote {args.doc} and {csv_path.relative_to(REPO_ROOT)}")
    return 0 if not differ and (not verify or all(v["identical"] for v in verify["variants"].values())) else 1


def bench_table(bench: dict) -> list[dict]:
    out = []
    for v in bench["variants"]:
        rs = [r for r in bench["runs"] if r["variant"] == v["name"]]
        out.append({"name": v["name"], "label": v["label"],
                    "median": statistics.median(r["seconds"] for r in rs),
                    "all": [r["seconds"] for r in rs],
                    "slow": statistics.median(r["slowest_stage_s"] for r in rs),
                    "slow_tasks": rs[0]["slowest_stage_tasks"],
                    "longest": statistics.median(r["slowest_stage_longest_task_s"] for r in rs),
                    "stages": statistics.median(r["stages"] for r in rs),
                    "task_s": statistics.median(r["task_s"] for r in rs),
                    "shuffle": statistics.median(r["shuffle_mb"] for r in rs),
                    "startup": statistics.median(r["startup_s"] for r in rs)})
    return out


def build_doc(d: dict) -> str:
    L: list[str] = []
    a = L.append
    rows = d["rows"]
    tb, ta = _mean(d["before_total"]), _mean(d["after_total"])
    spark_rows = [r for r in rows if r["spark_before"] and r["spark_before"][0]["apps"]]
    a("# D17 — Performance tuning: partitioning and caching (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/perf_tuning.py`. Before: pipeline run"
      f"{'s' if len(d['before_runs']) > 1 else ''} {', '.join(f'`{r}`' for r in d['before_runs'])}; after: "
      f"{', '.join(f'`{r}`' for r in d['after_runs'])}.\n")
    sp = [r for r in rows if r["engine"].startswith("Spark")]
    sb_, sa_ = sum(_mean(r["before"]) for r in sp), sum(_mean(r["after"]) for r in sp)
    mr = [r for r in rows if r["engine"].startswith("MapReduce")]
    mb_, ma_ = sum(_mean(r["before"]) for r in mr), sum(_mean(r["after"]) for r in mr)
    bt0 = bench_table(d["bench"]) if d["bench"] else None
    a("**Results**\n")
    if bt0:
        a(f"- **Controlled measurement, the cleaning job (D4–D5): {bt0[0]['median']:.0f} s → "
          f"{bt0[-1]['median']:.0f} s ({_pct(bt0[0]['median'], bt0[-1]['median'])}),** median of "
          f"{d['bench']['repeats']} runs per set-up, set-ups interleaved, the same rows written in every set-up.")
    a(f"- **Whole pipeline, one run each: {tb / 60:.1f} → {ta / 60:.1f} minutes ({_pct(tb, ta)}); the Spark "
      f"steps {sb_ / 60:.1f} → {sa_ / 60:.1f} minutes ({_pct(sb_, sa_)}).** This overstates the gain: the "
      f"MapReduce steps, which D17 did not change, also ran {_pct(mb_, ma_).lstrip('-')} faster in the after run "
      f"({mb_:.0f} → {ma_:.0f} s), so the laptop itself was faster then. The stage-level numbers below show "
      "which part is the tuning.")
    a(f"- **Every result is identical:** {len(d['same'])} of {len(d['same']) + len(d['differ'])} result tables "
      f"have the same content fingerprint before and after"
      + (f"; differ: {', '.join(d['differ'])}" if d["differ"] else "") + ". The salary model chosen and "
      "its settings are the same.\n")
    a(INTRO)

    # ---- before and after
    a("## Before and after, step by step\n")
    nb, na = len(d["before_runs"]), len(d["after_runs"])
    a(f"Seconds per step, the mean of {nb} run{'s' if nb > 1 else ''} before and {na} after "
      f"(range in brackets).\n")
    a("| Step | Day | Engine | Before | After | Change |")
    a("|---|---|---|---:|---:|---:|")
    for r in rows:
        b, af = _mean(r["before"]), _mean(r["after"])
        a(f"| {r['what']}{' (check)' if r['check'] else ''} | {r['day']} | {r['engine']} | "
          f"{b:.0f}{_span(r['before'])} | {af:.0f}{_span(r['after'])} | {_pct(b, af)} |")
    a(f"| **Whole pipeline** | | | **{tb:.0f}**{_span(d['before_total'])} | **{ta:.0f}**{_span(d['after_total'])} "
      f"| **{_pct(tb, ta)}** |")
    a("")
    a(f"The Spark steps together went from {sb_:.0f} s to {sa_:.0f} s ({_pct(sb_, sa_)}). "
      "The MapReduce steps (D6–D7) and the HDFS load (D2) were not changed: all 8 MapReduce jobs took "
      "35–40% less time in the after run, which is the laptop running faster at that time, "
      "not the tuning. For the steps the D10 runs also timed, before any tuning, those runs took D4–D5 "
      "117 and 144 s, the audit 133 and 144 s, D9 136 and 114 s: the after times (59, 74 and 81 s) are "
      "well below all of them. D1 takes a few seconds longer because it now also starts the Spark History "
      "Server. "
      "One caveat on the before run: a short Python timing test ran on the same laptop during its D4 audit "
      "step, so that one step's before time may be a few seconds high (it took 133 and 144 s in the two D10 "
      "runs, 143 s here).\n")

    # ---- Spark UI view
    a("## What the Spark UI showed\n")
    a("Every Spark application writes an event log (`spark.eventLog.enabled`), which is what the Spark UI "
      "and the History Server display. `src/spark_profile.py` reads the same logs, so the numbers below "
      "can be compared run against run. Per pipeline step, summed over its Spark applications:\n")
    a("| Step | Apps | Executors up after | Stages | Tasks | Task time | Shuffle written | Slowest stage, before → after |")
    a("|---|---:|---:|---:|---:|---:|---:|---|")
    for r in spark_rows:
        sb, sa = r["spark_before"][0], (r["spark_after"][0] if r["spark_after"] else None)
        if sa is None:
            continue
        slow_b = _slowest(r, "before")
        slow_a = _slowest(r, "after")
        a(f"| {r['what']} | {sb['apps']} | {sb['startup_s']:.0f} → {sa['startup_s']:.0f} s | "
          f"{sb['stages']} → {sa['stages']} | {sb['tasks']} → {sa['tasks']} | "
          f"{sb['run_s']:.0f} → {sa['run_s']:.0f} s | {sb['shuffle_write'] / 1e6:.0f} → {sa['shuffle_write'] / 1e6:.0f} MB | "
          f"{slow_b} → {slow_a} |")
    a("")
    a(FINDINGS)

    # ---- bench
    if d["bench"]:
        bt = bench_table(d["bench"])
        a("## The cleaning job, one change at a time\n")
        a(f"`python3 src/perf_tuning.py bench` ran `src/clean_jobs_spark.py` on the full raw file "
          f"{d['bench']['repeats']} times in each set-up, the set-ups interleaved so any drift in the "
          "laptop's speed hits all of them alike. Each set-up adds one change to the one above it. "
          "Times are medians; all runs in brackets.\n")
        a("| Set-up | Job time | Slowest stage (the UDF stage) | Its longest task | Stages | Task time | Shuffle written |")
        a("|---|---:|---:|---:|---:|---:|---:|")
        base = bt[0]["median"]
        for v in bt:
            a(f"| {v['label']} | **{v['median']:.0f} s** ({', '.join(f'{x:.0f}' for x in v['all'])}) "
              f"{_pct(base, v['median']) if v is not bt[0] else ''} | {v['slow']:.0f} s in {v['slow_tasks']} tasks | "
              f"{v['longest']:.0f} s | {v['stages']:.0f} | {v['task_s']:.0f} s | {v['shuffle']:.0f} MB |")
        a("")
        if d["verify"]:
            vv = d["verify"]
            ok = all(x["identical"] for x in vv["variants"].values())
            a(f"**Same output in every set-up:** {'yes' if ok else 'NO'}. Each set-up's Parquet was compared row "
              f"for row, all 23 columns, with the production table (`{vv['reference']}`, "
              f"{vv['reference_rows']:,} rows), both ways (`exceptAll`):\n")
            a("| Set-up | Rows | Files | Rows not in production | Production rows missing |")
            a("|---|---:|---:|---:|---:|")
            for v in bt:
                x = vv["variants"][v["name"]]
                a(f"| {v['label']} | {x['rows']:,} | {x['files']} | {x['extra']} | {x['missing']} |")
            a("")
        a(BENCH_NOTES)

    a(d13_section(d))
    a(CHANGES)

    # ---- results identical
    a("## Same results\n")
    a("The pipeline fingerprints every result it produces (`src/run_pipeline.py`: a hash of the rows, "
      "sorted, so file order and part-file names do not count). Before against after:\n")
    a("| Result | Rows | Before = after |")
    a("|---|---:|---|")
    for k, f in d["fingerprints"].items():
        a(f"| `{k}` | {f['rows']:,} | {'yes' if k in d['same'] else '**no**'} |")
    a("")
    a(LEFT_ALONE)
    a(REPRODUCE)
    return "\n".join(L) + "\n"


def d13_section(d: dict) -> str:
    L: list[str] = []
    a = L.append
    a("## D13, the salary model\n")
    trees = PERF_DIR / "bench_trees.json"
    if trees.exists():
        t = json.loads(trees.read_text())
        a("**Tried and not kept: `cacheNodeIds`.** Spark's tree models can cache each training row's "
          "current tree node instead of sending the trees to the executors at every level, which "
          "Spark's documentation suggests for deep trees (the forest goes 12 deep). "
          f"`spark-submit src/perf_tuning.py bench-trees` fitted D13's two slowest settings on one "
          f"cross-validation fold's training rows ({t['train_rows']:,}), as D13 does, with and without "
          "it, alternating, and compared the test predictions of the two:\n")
        a("| Model | Without cacheNodeIds | With | Change | Test predictions |")
        a("|---|---:|---:|---:|---|")
        names = {"rf": "Random forest, 120 trees, 12 deep (D13's choice)",
                 "gbt": "Boosted trees, 100 rounds, 6 deep"}
        for m, label in names.items():
            off = [r["seconds"] for r in t["runs"] if r["model"] == m and not r["cacheNodeIds"]]
            on = [r["seconds"] for r in t["runs"] if r["model"] == m and r["cacheNodeIds"]]
            g = t["agreement"][m]
            a(f"| {label} | {statistics.median(off):.0f} s ({', '.join(f'{x:.0f}' for x in off)}) | "
              f"{statistics.median(on):.0f} s ({', '.join(f'{x:.0f}' for x in on)}) | "
              f"{_pct(statistics.median(off), statistics.median(on))} | "
              f"{g['same_to_1000_rupees']:,} of {g['test_rows']:,} identical to the nearest ₹1,000; "
              f"largest difference {g['max_abs_diff_log']:.1e} (log salary) |")
        a("")
        a("It made the forest faster but not the same forest: most of its test predictions moved, by up to "
          "a quarter in log salary. It made the boosted trees slower. A speed-up that changes the chosen "
          "model's salaries is not a tuning, so D13 keeps the default (off). What D13 does use is "
          "running more grid settings at once, which changes when each model is fitted, not what is fitted.\n")
    mb = [PIPELINE_DIR / r / "model_metrics.json" for r in d["before_runs"]]
    ma = [PIPELINE_DIR / r / "model_metrics.json" for r in d["after_runs"]]
    if all(p.exists() for p in mb + ma):
        runs = [("before", r, json.loads(p.read_text())) for r, p in zip(d["before_runs"], mb)] + \
               [("after", r, json.loads(p.read_text())) for r, p in zip(d["after_runs"], ma)]
        a("The whole D13 step, before and after (its own report's numbers):\n")
        a("| Run | Chosen | Forest: CV error, test R² (log), fit time | Boosted trees: same | Linear: same |")
        a("|---|---|---|---|---|")
        for side, r, m in runs:
            cells = []
            for k in ("rf", "gbt", "lr"):
                x = m["models"][k]
                cells.append(f"{x['cv_rmse_model_scale']:.4f}, {x['r2_model_scale']:.3f}, {x['fit_seconds']:.0f} s")
            a(f"| {side} `{r}` | {m['models'][m['chosen_model']]['model']} | " + " | ".join(cells) + " |")
        a("")
        ref = runs[0][2]
        same_choice = all(m["chosen_model"] == ref["chosen_model"] for _, _, m in runs)
        same_params = all(m["models"][k]["best_params"] == ref["models"][k]["best_params"]
                          for _, _, m in runs for k in ("rf", "gbt", "lr"))
        r2_gap = max(abs(m["models"][k]["r2_model_scale"] - ref["models"][k]["r2_model_scale"])
                     for _, _, m in runs for k in ("rf", "gbt", "lr"))
        a(f"Chosen model the same in every run: **{'yes' if same_choice else 'NO'}**; best grid setting of "
          f"each model the same: **{'yes' if same_params else 'NO'}**; largest change in a test R² "
          f"{r2_gap:.4f}. The tree models' scores can move in the third or fourth decimal between any two "
          "runs, tuned or not (D13's report explains why: Spark sums split statistics in task-finishing "
          "order). The fit times are the cross-validation change: with 4 grid settings fitted at once, "
          "one fit's tasks use the cores while another waits on the driver to pick its next tree level.\n")
    return "\n".join(L) + "\n"


def _slowest(r: dict, side: str) -> str:
    s = r.get("slow_" + side)
    return f"{s['seconds']:.0f} s, {s['tasks']} task{'s' if s['tasks'] != 1 else ''}" if s else "–"


def slowest_stage(step: dict) -> dict | None:
    stages = [s for app in step["apps"] for s in app["stages"].values()]
    return max(stages, key=lambda s: s["seconds"]) if stages else None


INTRO = """\
The D17 task: tune performance with partitioning and caching, and compare run times. The method:

1. **Measure first.** A full pipeline run as it stood after D16, with the cluster settings it had then,
   and every Spark application's event log read back (the Spark UI's data) to see where the time goes.
2. **Change only what the measurements point at**, keeping the old behaviour behind a switch so
   each change can be timed on its own.
3. **Time each change alone** (the cleaning job and D13's tree models, several runs each), then the whole
   pipeline again, and **check that every result is identical**.
"""

FINDINGS = """\
What the event logs showed in the before run:

- **One stage per job holds most of the work, and it was badly split.** In the cleaning job (D4–D5) the
  stage that runs the Python parsing functions (salary, experience, skills) took 63 of the job's 108 s.
  Spark's adaptive execution had packed the 88,089 rows into **5 uneven partitions** (11,000 to 22,000
  rows) for the cluster's **4 cores**: four tasks ran 52–59 s side by side, then the fifth ran alone for
  another 12 s while three cores sat idle.
- **Every Spark job paid 20–40 s before its first Python task did any work.** The first Python task on
  each executor spent that time writing `.pyc` caches (the D16 finding). Visible in the before run as a
  42 s stage in D9 that turns a small Python list into a table, two 30 s single-task stages in D12, a
  30 s first task in D13 and two 26–28 s single-task stages in D15.
- **The cleaning steps redid each other's work.** `clean()` counts the rows after each step (untitled,
  identical, re-posted, repeated ID) for the D4 report. Each count, and then the write, re-ran every
  earlier de-duplication shuffle from the raw rows, and three pipeline steps run `clean()` (the job,
  its audit, the Parquet check).
- **D13 is the largest step, at 16 of the 41 minutes.** Cross-validating Preethi's grids
  means 11,482 small stages; the executors' cores were busy about 60% of that time, waiting on the
  driver between tree levels.
- **Things that looked like candidates but were not the problem:** reading the raw CSV runs as one
  task (multi-line CSV cannot be split), but takes only 1–3 s; every Spark job waits 14–18 s for YARN
  to start its executors, which no setting inside the job changes; and the MapReduce steps (D6–D7)
  spend their time in the Python mappers themselves (16 s per map task in D6's first job).
"""

BENCH_NOTES = """\
How to read it:

- **`.pyc`** (`spark.executorEnv.PYTHONDONTWRITEBYTECODE 1` in `spark-defaults.conf`): the executors'
  Python workers no longer write bytecode caches, so each one starts in about 1 s instead of ~20 s.
  The parsing stage's four first tasks lose that wait.
- **Partitioning** (`clean(parse_partitions=8)`): the de-duplicated rows are spread evenly over 8
  partitions just before the parsing UDFs, so the tasks get equal shares (11,009 to 11,014 rows each)
  and run in two even waves on the 4 cores. Each of those 8 tasks also writes its own Parquet file, so the job's final shuffle
  (`repartition(8)` before the write, as D5 had it) is no longer needed.
- **Caching** (`clean(cache_steps=True)`): each cleaning step's result is cached while its count is
  taken; the next step starts from it and the previous one is released. The job then runs each
  de-duplication shuffle once instead of up to four times (each count, then the write, used to start
  again from the raw rows), which more than halves the data shuffled. The saving in time is small
  here, because those shuffles move only about 40 MB each; most of the gain is the two changes above.
"""

CHANGES = """\
## What changed

| File | Change |
|---|---|
| `cluster/conf/spark/spark-defaults.conf` | `spark.executorEnv.PYTHONDONTWRITEBYTECODE 1` (added in D16, measured here) |
| `src/clean_jobs_spark.py` | `clean()` takes `cache_steps` and `parse_partitions`; the job uses both (8 partitions). `--repartition-at write` and `--no-cache` give back the D5 behaviour |
| `src/clean_audit.py` | runs `clean()` with the same two settings |
| `src/parquet_check.py` | runs `clean()` with `cache_steps` (it only needs `job_id`, so Spark skips the parsing UDFs there anyway) |
| `src/salary_model.py` | cross-validation fits 4 grid settings at once instead of 2 (`--cv-parallelism`, default 4; `2` gives back D13). `cacheNodeIds` was tried and not kept (see D13 above) |
| `cluster/start_cluster.sh`, `stop_cluster.sh` | start and stop the Spark History Server, the Spark UI of finished jobs, at http://localhost:18080 |
| `src/spark_profile.py` (new) | reads the event logs: per application and per stage, times, tasks, shuffle, the first task on each executor |
| `src/perf_tuning.py` (new) | the benchmarks and this report |

The D16 stream (`src/stream_postings.py`) also calls `clean()`, on micro-batches of a few hundred rows; it
keeps the defaults (no caching, no repartition), which suit small batches.

**Partitioning in D13 was left alone on purpose.** A random forest draws each tree's sample per
partition, so re-partitioning the training set would change the model, not just its speed. The D11
training set stays in 4 partitions, one per core.
"""

LEFT_ALONE = """\
## What was left alone, and why

- **YARN start-up, 14–18 s per Spark job.** Starting the application master and two executor containers
  is a fixed cost of each `spark-submit`. Running the steps in one long-lived Spark session would remove
  it, but each day's script is meant to stay runnable on its own (D10's design), so it stays.
- **MapReduce (D6–D7), about 9 minutes.** Their time is the Python streaming mappers' own work and
  container start-up per job; D17's partitioning and caching are Spark settings. The two steps
  include the raw-row comparison jobs; `bash run_pipeline.sh --quick` skips those for a demo run.
- **The skills matcher.** After the fixes, the parsing stage is mostly `extract_skills()` trying each
  of the dictionary's aliases as a regular expression on every posting, about 1 ms a row. Making it
  faster means changing the matching code that D5's results depend on, so it is noted, not changed.
- **Preethi's `run_queries_local.py`** (inside D9) reads the Parquet once per query; it takes about
  30 s in local mode, so caching it would save a few seconds. Her file, her call.
"""

REPRODUCE = """\
## Reproduce

```bash
source cluster/env.sh
python3 src/perf_tuning.py bench                    # the cleaning job, 4 set-ups x 3 runs, then the row check
spark-submit src/perf_tuning.py bench-trees         # D13's slowest fits, with and without cacheNodeIds (rejected)
bash run_pipeline.sh                                # the tuned pipeline; timings in out/pipeline/run_*/summary.json
python3 src/perf_tuning.py doc --before <run> --after <run>
python3 src/spark_profile.py --since <unix time>    # any run's Spark applications, stage by stage
```

The before pipeline run used a copy of `spark-defaults.conf` without the `.pyc` line
(`SPARK_CONF_DIR` pointed at it) and the code as it was after D16, which is the same as running the
tuned scripts with `--repartition-at write --no-cache` (cleaning) and
`--cv-parallelism 2` (D13). The Spark UI of every run is in the History Server
(`bash cluster/start_cluster.sh` starts it): http://localhost:18080.

Timings come from one laptop (Apple Silicon, 10 cores; YARN given 6 GB and 4 executor cores) and vary
a few seconds run to run; the benchmarks interleave their set-ups and report medians for that reason.

## Hand-off

- **Preethi:** the report can quote the table above for the performance section. D13 now runs its
  grid searches 4 at a time; the chosen model and its scores are compared above. `cacheNodeIds` looks
  like a free speed-up for her `src/train_salary.py` too, but it changed the forest's predictions here,
  so it is best left off there as well.
- **Nishanth:** nothing changes for the dashboard: every collection it reads is identical.
- **D18:** the architecture document can link here for the tuning, and the History Server for the
  Spark UI.
"""


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    b = sub.add_parser("bench", help="the cleaning job in each set-up, several times")
    b.add_argument("--repeats", type=int, default=3)
    sub.add_parser("verify-bench", help="(spark-submit) check every set-up wrote the same rows")
    bt = sub.add_parser("bench-trees", help="(spark-submit) D13's slowest fits with and without cacheNodeIds")
    bt.add_argument("--repeats", type=int, default=2)
    d = sub.add_parser("doc", help="compare pipeline runs and write the D17 report")
    d.add_argument("--before", action="append", required=True, help="pipeline run name, e.g. run_20261205_203353")
    d.add_argument("--after", action="append", required=True)
    d.add_argument("--doc", default=str(DOCS_DIR / "d17-performance.md"))
    args = ap.parse_args()

    PERF_DIR.mkdir(parents=True, exist_ok=True)
    if args.mode == "bench":
        if not os.environ.get("SPARK_CONF_DIR"):
            raise SystemExit("SPARK_CONF_DIR is empty. Run: source cluster/env.sh")
        print(f"Cleaning job: {len(VARIANTS)} set-ups x {args.repeats} runs")
        run_bench(args.repeats)
        print("\nChecking every set-up wrote the same rows")
        rc = subprocess.run(["spark-submit", "src/perf_tuning.py", "verify-bench"], cwd=REPO_ROOT).returncode
        return rc
    if args.mode == "bench-trees":
        bench_trees(args.repeats)
        return 0
    if args.mode == "verify-bench":
        verify_bench()
        return 0
    if args.mode == "doc":
        return write_doc(args)
    return 1


if __name__ == "__main__":
    sys.exit(main())
