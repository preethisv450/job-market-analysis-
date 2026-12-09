"""
D17 user-test tasks, run by script before real people try them.

    python src/dashboard/walkthrough.py              # MongoDB if loaded, else files
    python src/dashboard/walkthrough.py --no-mongo

The same six tasks are handed to testers (data/docs/dashboard/d17-user-testing.md).
Here each one is done the way a tester would: pick the view, set the controls,
then read the answer off the screen. That answer is compared with the one
recomputed from the collections. A task the script cannot answer from what is
on screen is a task a person will struggle with too.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
APP = HERE / "app.py"


def _quiet_streamlit() -> None:
    import logging
    noise = ("missing ScriptRunContext", "No runtime found")
    handle = logging.Logger.handle

    def quiet(self, record):
        if not any(n in record.getMessage() for n in noise):
            handle(self, record)
    logging.Logger.handle = quiet


def _open(view: str, **picks):
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(str(APP), default_timeout=60)
    at.run()
    at.sidebar.radio(key="view").set_value(view)
    if picks:
        at.run()        # the filters are only drawn on the market-insight views
    for key, value in picks.items():
        at.sidebar.selectbox(key=f"filter_{key}").set_value(value)
    return at.run()


def _chart(at, key: str) -> dict:
    for e in at.get("plotly_chart"):
        if e.proto.id.endswith("-" + key):
            return json.loads(e.proto.spec)
    raise KeyError(key)


def tasks(load, lakhs):
    """(task, where to look, answer read on screen, answer from the data)."""
    out = []

    at = _open("Skills")
    bar = _chart(at, "skills_bar")["data"][0]
    out.append(("1. Which skill do employers ask for most?", "Skills → top bar",
                bar["y"][-1], load("top_skills").nlargest(1, "posting_count")["skill"].iloc[0]))

    at = _open("Locations")
    dots = _chart(at, "city_pay")["data"][-1]
    pay = load("location_salary")
    pay = pay[pay["reliable"].astype(bool)]
    out.append(("2. Among cities with enough data, which pays best (median)?",
                "Locations → top of 'What each city pays'",
                dots["y"][-1], pay.nlargest(1, "median_salary")["city"].iloc[0]))

    band = "6-10 (Senior)"
    at = _open("Salary", exp=band)
    shown = {m.label: m.value for m in at.metric}.get(f"Median pay, {band}")
    want = load("exp_vs_salary").set_index("exp_band").loc[band, "median_salary"]
    out.append(("3. What is the median pay at 6-10 years of experience?",
                "Sidebar Experience = 6-10 → card", shown, lakhs(want)))

    role = "Data Engineer"
    at = _open("Salary", role=role)
    shown = {m.label: m.value for m in at.metric}.get(f"Median pay, {role}")
    want = load("salary_by_role").set_index("role").loc[role, "median_salary"]
    out.append(("4. What does a Data Engineer earn (median)?",
                "Sidebar Role = Data Engineer → card", shown, lakhs(want)))

    at = _open("Skill graph")
    bar = _chart(at, "graph_pagerank")["data"][0]
    out.append(("5. Which skill is the most central in the network?",
                "Skill graph → top PageRank bar",
                bar["y"][-1], load("skill_nodes").nlargest(1, "pagerank")["skill"].iloc[0]))

    at = _open("Skill graph")
    table = next(d.value for d in at.dataframe if "pair" in d.value.columns)
    edges = load("skill_edges")
    top = edges[edges["cooccurrence"] >= 10].nlargest(1, "lift").iloc[0]
    out.append(("6. Which two skills go together most strongly (10+ postings)?",
                "Skill graph → first row of 'Strongest skill pairings'",
                table.iloc[0]["pair"], f"{top['skill_a']} + {top['skill_b']}"))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-mongo", action="store_true")
    args = ap.parse_args()
    if args.no_mongo:
        os.environ["JOBS_NO_MONGO"] = "1"
    _quiet_streamlit()
    sys.path.insert(0, str(HERE))
    import store

    print(f"D17 walkthrough · data: {store.source_label()}\n")
    rows = tasks(store.load, store.lakhs)
    ok = 0
    for task, where, shown, want in rows:
        good = str(shown) == str(want)
        ok += good
        print(f"{'PASS' if good else 'FAIL':<5} {task}\n      {where}: {shown}"
              + ("" if good else f"   (data says {want})"))
    print(f"\n{ok} of {len(rows)} tasks answered correctly from the screen.")
    return 0 if ok == len(rows) else 1


if __name__ == "__main__":
    sys.exit(main())
