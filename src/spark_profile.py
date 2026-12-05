"""
D17 — Read Spark's event logs: the same numbers the Spark UI shows, as data.

Every Spark application on the cluster writes an event log to
~/bigdata/logs/spark-events (spark.eventLog.enabled in cluster/conf/spark/spark-defaults.conf).
The Spark UI and the History Server are built from these files; reading them directly
lets a script compare two runs stage by stage.

    python3 src/spark_profile.py                       # the last 5 applications
    python3 src/spark_profile.py application_..._0042  # one application, its slowest stages
    python3 src/spark_profile.py --since 1796455000    # every application started after a Unix time
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

EVENT_DIR = Path(os.environ.get("BIGDATA_HOME", Path.home() / "bigdata")) / "logs" / "spark-events"


def _start_time(path: Path) -> float | None:
    """The application's start time in seconds, from the first lines of its log."""
    with path.open(encoding="utf-8", errors="replace") as fh:
        for i, line in enumerate(fh):
            if '"SparkListenerApplicationStart"' in line:
                return json.loads(line)["Timestamp"] / 1000
            if i > 200:
                return None
    return None


def event_logs(since: float | None = None, until: float | None = None) -> list[Path]:
    """Finished applications' event logs, oldest first, optionally by start time (Unix seconds)."""
    out = []
    for p in EVENT_DIR.glob("*"):
        if p.name.endswith(".inprogress") or not p.is_file():
            continue
        t = _start_time(p)
        if t is None or (since and t < since) or (until and t > until):
            continue
        out.append((t, p))
    return [p for _, p in sorted(out)]


def profile(path: Path) -> dict:
    """One application: wall time, start-up, and per-stage totals from its tasks."""
    app: dict = {"id": path.name, "executors": {}, "stages": {}, "jobs": 0, "skipped_stages": 0}
    submitted: set[int] = set()
    planned: set[int] = set()
    first_task: dict[str, dict] = {}
    with path.open(encoding="utf-8", errors="replace") as fh:
        for line in fh:
            e = json.loads(line)
            kind = e["Event"]
            if kind == "SparkListenerApplicationStart":
                app["name"], app["start"] = e["App Name"], e["Timestamp"] / 1000
            elif kind == "SparkListenerApplicationEnd":
                app["end"] = e["Timestamp"] / 1000
            elif kind == "SparkListenerEnvironmentUpdate":
                props = dict(e.get("Spark Properties", {}).items())
                app["master"] = props.get("spark.master")
                app["conf"] = {k: props[k] for k in (
                    "spark.executor.instances", "spark.executor.cores", "spark.sql.shuffle.partitions",
                    "spark.executorEnv.PYTHONDONTWRITEBYTECODE", "spark.default.parallelism") if k in props}
            elif kind == "SparkListenerExecutorAdded":
                app["executors"][e["Executor ID"]] = e["Timestamp"] / 1000
            elif kind == "SparkListenerJobStart":
                app["jobs"] += 1
                planned.update(s["Stage ID"] for s in e.get("Stage Infos", []))
            elif kind == "SparkListenerStageSubmitted":
                submitted.add(e["Stage Info"]["Stage ID"])
            elif kind == "SparkListenerStageCompleted":
                si = e["Stage Info"]
                st = app["stages"].setdefault(si["Stage ID"], _new_stage())
                st.update(name=si["Stage Name"], tasks=si["Number of Tasks"],
                          seconds=((si.get("Completion Time") or 0) - (si.get("Submission Time") or 0)) / 1000,
                          cached_rdd_partitions=sum(r.get("Number of Cached Partitions", 0)
                                                    for r in si.get("RDD Info", [])))
            elif kind == "SparkListenerTaskEnd":
                m, info = e.get("Task Metrics") or {}, e["Task Info"]
                st = app["stages"].setdefault(e["Stage ID"], _new_stage())
                st["run_s"] += m.get("Executor Run Time", 0) / 1000
                st["cpu_s"] += m.get("Executor CPU Time", 0) / 1e9
                st["gc_s"] += m.get("JVM GC Time", 0) / 1000
                st["shuffle_write"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                sr = m.get("Shuffle Read Metrics", {})
                st["shuffle_read"] += sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0)
                st["input"] += m.get("Input Metrics", {}).get("Bytes Read", 0)
                st["spill"] += m.get("Memory Bytes Spilled", 0) + m.get("Disk Bytes Spilled", 0)
                st["max_task_s"] = max(st["max_task_s"], (info["Finish Time"] - info["Launch Time"]) / 1000)
                ex = info["Executor ID"]
                if ex not in first_task or info["Launch Time"] < first_task[ex]["launch"]:
                    first_task[ex] = {"launch": info["Launch Time"],
                                      "seconds": (info["Finish Time"] - info["Launch Time"]) / 1000}
    app["skipped_stages"] = len(planned - submitted)
    app["wall_s"] = (app.get("end", app.get("start", 0)) - app.get("start", 0))
    if app["executors"]:
        app["startup_s"] = min(app["executors"].values()) - app["start"]
    app["first_task_s"] = {k: v["seconds"] for k, v in sorted(first_task.items())}
    stages = list(app["stages"].values())
    app["totals"] = {k: sum(s[k] for s in stages) for k in
                     ("run_s", "cpu_s", "gc_s", "shuffle_write", "shuffle_read", "input", "spill", "tasks")}
    app["totals"]["stages"] = len(stages)
    return app


def _new_stage() -> dict:
    return {"name": "", "tasks": 0, "seconds": 0.0, "run_s": 0.0, "cpu_s": 0.0, "gc_s": 0.0,
            "shuffle_write": 0, "shuffle_read": 0, "input": 0, "spill": 0, "max_task_s": 0.0,
            "cached_rdd_partitions": 0}


def mb(n: float) -> str:
    return f"{n / 1e6:,.1f} MB"


def describe(app: dict, top: int = 8) -> str:
    t = app["totals"]
    lines = [f"{app['id']}  {app.get('name', '?')}  ({app.get('master', '?')})",
             f"  wall {app['wall_s']:.1f} s, executors up after {app.get('startup_s', 0):.1f} s; "
             f"{app['jobs']} jobs, {t['stages']} stages run, {app['skipped_stages']} skipped, {t['tasks']} tasks",
             f"  task time {t['run_s']:.1f} s (CPU {t['cpu_s']:.1f} s, GC {t['gc_s']:.1f} s); "
             f"shuffle write {mb(t['shuffle_write'])}, spill {mb(t['spill'])}",
             f"  first task per executor: " + ", ".join(f"{k}: {v:.1f} s" for k, v in app["first_task_s"].items())]
    lines.append(f"  slowest stages:")
    for sid, s in sorted(app["stages"].items(), key=lambda kv: -kv[1]["seconds"])[:top]:
        lines.append(f"    {sid:>4} {s['seconds']:6.1f} s  {s['tasks']:>4} tasks  longest task {s['max_task_s']:5.1f} s  "
                     f"{s['name'][:60]}")
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("apps", nargs="*", help="application ids; default: the last 5")
    ap.add_argument("--since", type=float, help="every application started after this Unix time")
    ap.add_argument("--until", type=float)
    ap.add_argument("--top", type=int, default=8, help="slowest stages to list per application")
    args = ap.parse_args()
    if args.apps:
        paths = [EVENT_DIR / a for a in args.apps]
    else:
        paths = event_logs(args.since, args.until)
        paths = paths if args.since else paths[-5:]
    for p in paths:
        print(describe(profile(p), args.top), "\n")


if __name__ == "__main__":
    main()
