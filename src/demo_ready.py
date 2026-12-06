"""
D20 — Is the demo machine ready? Start every service, check each one answers, then run
Nishanth's GO/NO-GO check.

    source cluster/env.sh
    python3 src/demo_ready.py          # start whatever is not running, then check everything
    python3 src/demo_ready.py --cold   # stop everything first: the rehearsal of a cold start

Checks, each with how long it took:
  * cluster/start_cluster.sh: HDFS, YARN, both history servers, MongoDB, Kafka
  * every web UI answers: HDFS :9870, YARN :8088, MapReduce history :19888, Spark history :18080
  * MongoDB answers and holds the pipeline's data: 88,089 postings in `headline`
  * Kafka answers on 127.0.0.1:9092
  * HDFS holds the cleaned Parquet the pipeline wrote
  * the dashboard answers on :8501 (started here in the background if it is not running)
  * src/dashboard/demo_check.py (Nishanth): MongoDB collections, audit, views, demo tasks
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from config import HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT

UIS = [("HDFS NameNode", "http://127.0.0.1:9870/"), ("YARN ResourceManager", "http://127.0.0.1:8088/cluster"),
       ("MapReduce history", "http://127.0.0.1:19888/jobhistory"), ("Spark history", "http://127.0.0.1:18080/"),
       ("Dashboard", "http://127.0.0.1:8501/healthz")]
POSTINGS = 88_089


def timed(fn):
    t = time.time()
    try:
        ok, detail = fn()
    except Exception as e:  # a check that crashes is a failed check, with the reason
        ok, detail = False, f"{type(e).__name__}: {e}"
    return ok, detail, time.time() - t


def http_ok(url: str, wait: float = 0) -> tuple[bool, str]:
    end = time.time() + wait
    while True:
        try:
            with urllib.request.urlopen(url, timeout=5) as r:
                return r.status == 200, f"HTTP {r.status}"
        except Exception as e:
            if time.time() >= end:
                return False, str(e)[:80]
            time.sleep(1)


def dashboard_up(log: Path) -> tuple[bool, str]:
    if http_ok(UIS[-1][1])[0]:
        return True, "already running"
    subprocess.Popen([sys.executable, "-m", "streamlit", "run", "src/dashboard/app.py", "--server.port", "8501",
                      "--server.address", "127.0.0.1", "--server.headless", "true",
                      "--browser.gatherUsageStats", "false"],
                     cwd=REPO_ROOT, stdout=log.open("a"), stderr=subprocess.STDOUT, start_new_session=True)
    ok, detail = http_ok(UIS[-1][1], wait=60)
    return ok, "started in the background (log: out/d20/dashboard.log)" if ok else detail


def mongo_ok() -> tuple[bool, str]:
    from pymongo import MongoClient
    db = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=5000)["jobmarket"]
    n = db["headline"].find_one({}, {"_id": 0, "total_postings": 1}) or {}
    colls = len(db.list_collection_names())
    total = int(float(n.get("total_postings", 0)))
    return total == POSTINGS, f"{colls} collections; headline.total_postings = {total:,}"


def kafka_ok() -> tuple[bool, str]:
    with socket.create_connection(("127.0.0.1", 9092), timeout=5):
        pass
    p = subprocess.run([f"{os.environ['KAFKA_HOME']}/bin/kafka-topics.sh", "--bootstrap-server",
                        "127.0.0.1:9092", "--list"], capture_output=True, text=True, timeout=60)
    topics = [t for t in p.stdout.split() if not t.startswith("__")]
    return p.returncode == 0, f"broker answers; topics: {', '.join(topics) or 'none'}"


def hdfs_ok() -> tuple[bool, str]:
    p = subprocess.run(["hdfs", "dfs", "-count", HDFS_CLEAN_DIR], capture_output=True, text=True)
    if p.returncode != 0:
        return False, "jobs_clean missing: run bash run_pipeline.sh"
    _dirs, files, size = p.stdout.split()[:3]
    return int(files) >= 8, f"{HDFS_CLEAN_DIR}: {files} files, {int(size) / 1e6:.1f} MB"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cold", action="store_true", help="stop every service first, then start from cold")
    args = ap.parse_args()
    work = OUT_DIR / "d20"
    work.mkdir(parents=True, exist_ok=True)
    rows = []

    def step(name, fn):
        ok, detail, secs = timed(fn)
        rows.append({"check": name, "ok": ok, "detail": detail, "seconds": round(secs, 1)})
        print(f"  {'PASS' if ok else 'FAIL'}  {name:<26} {secs:6.1f} s  {detail}", flush=True)
        return ok

    def script(path):
        def run():
            p = subprocess.run(["bash", path], cwd=REPO_ROOT, capture_output=True, text=True)
            (work / f"{Path(path).stem}.log").write_text(p.stdout + p.stderr)
            return p.returncode == 0, "ok" if p.returncode == 0 else (p.stdout + p.stderr).strip()[-160:]
        return run

    print("Demo machine check\n")
    if args.cold:
        step("Stop everything", script("cluster/stop_cluster.sh"))
    step("Start the cluster", script("cluster/start_cluster.sh"))
    for name, url in UIS[:-1]:
        step(name, lambda url=url: http_ok(url, wait=30))
    step("MongoDB", mongo_ok)
    step("Kafka", kafka_ok)
    step("HDFS data", hdfs_ok)
    step("Dashboard", lambda: dashboard_up(work / "dashboard.log"))

    def nishanth():
        p = subprocess.run([sys.executable, "src/dashboard/demo_check.py"], cwd=REPO_ROOT,
                           capture_output=True, text=True)
        (work / "demo_check.log").write_text(p.stdout + p.stderr)
        verdict = next((l for l in p.stdout.splitlines() if l.startswith(("GO", "NO-GO"))), "no verdict")
        return p.returncode == 0, verdict[:120]
    step("demo_check.py (Nishanth)", nishanth)

    ok = all(r["ok"] for r in rows)
    (work / "demo_ready.json").write_text(json.dumps({"cold": args.cold, "rows": rows, "ok": ok}, indent=2))
    total = sum(r["seconds"] for r in rows)
    print(f"\n{'READY' if ok else 'NOT READY'} in {total:.0f} s. Open http://localhost:8501")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
