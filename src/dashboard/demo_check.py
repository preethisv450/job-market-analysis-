"""
Pre-demo check (D20): one command, then GO or NO-GO.

    python src/dashboard/demo_check.py

Runs the four dashboard checks in order and prints one line each:

    1. check_mongo.py     the collections the dashboard reads are in MongoDB
    2. audit.py           the collections agree, and every number on screen matches
    3. test_dashboard.py  every view, chart, filter and the Predict form
    4. walkthrough.py     the six demo / user-test tasks answer correctly

GO when all four pass. If MongoDB is down, step 1 fails but the dashboard
still works from the committed files, so the verdict is "GO on files" and
steps 2-4 run with --no-mongo. Takes about a minute.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def run(script: str, *args: str) -> tuple[bool, str, float]:
    start = time.time()
    # The checks print ₹ and →. On Windows, a child whose output goes to a pipe
    # (not the console) encodes it as cp1252, which has no ₹, and the check
    # crashes halfway through printing. UTF-8 on both sides avoids that.
    env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUTF8="1")
    proc = subprocess.run([sys.executable, str(HERE / script), *args],
                          capture_output=True, text=True, encoding="utf-8",
                          errors="replace", cwd=HERE.parents[1], env=env)
    lines = [l for l in proc.stdout.strip().splitlines() if l.strip()]
    errors = [l for l in proc.stderr.strip().splitlines() if l.strip()]
    if proc.returncode != 0 and errors and "Error" in errors[-1]:
        return False, "crashed: " + errors[-1][-160:], time.time() - start
    summary = [l for l in lines if " of " in l and "pass" in l] or lines
    return proc.returncode == 0, (summary[-1].strip() if summary
                                  else (errors or [""])[-1][-200:]), time.time() - start


def main() -> int:
    print("Pre-demo check\n")
    mongo_ok, last, secs = run("check_mongo.py")
    print(f"  {'PASS' if mongo_ok else 'FAIL':<5} {'MongoDB collections':<28} {secs:5.1f}s  {last}")
    extra = () if mongo_ok else ("--no-mongo",)
    results = [mongo_ok]
    for script, name in (("audit.py", "Audit (collections + screen)"),
                         ("test_dashboard.py", "Views, charts, filters, form"),
                         ("walkthrough.py", "Demo tasks")):
        ok, last, secs = run(script, *extra)
        results.append(ok)
        print(f"  {'PASS' if ok else 'FAIL':<5} {name:<28} {secs:5.1f}s  {last}")

    print()
    if all(results):
        print("GO: the dashboard shows the pipeline's numbers from MongoDB.")
        return 0
    if not mongo_ok and all(results[1:]):
        print("GO on files: MongoDB is not ready, but the dashboard works from "
              "data/docs/results/. Start MongoDB and load the results for the live "
              "version (Windows: Get-Service MongoDB; then "
              "python src/load_results.py --results data/docs/results).")
        return 0
    print("NO-GO: fix the failing step above. Run it alone to see every line.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
