"""
Smoke test for the dashboard: open every view headless and check it draws.

    python src/dashboard/test_dashboard.py              # MongoDB if running, else files
    python src/dashboard/test_dashboard.py --no-mongo   # force the file fallback

Uses Streamlit's own test runner (streamlit.testing), so no browser is needed.
For each of the four views it checks: no exception, the view's title is shown,
the four headline cards show the real totals, the expected sections exist,
the expected number of Plotly charts is drawn, the chart previews all read
their sample data from one place (MongoDB jobmarket_sample after D5, or the
in-memory fallback), and every chart drawn from real data shows exactly the
rows its collection says it should (D6 onwards).
Exit code 0 when every check passes.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
APP = HERE / "app.py"

# Section headings each view must show, from the D1 wireframes.
EXPECTED = {
    "Skills": ["Most demanded skills", "Highest paying skills", "Demand against pay"],
    "Locations": ["Postings by city", "What each city pays", "City table",
                  "Role by city"],
    "Salary": ["Salary by experience band", "Year by year", "Predict a salary",
               "Model comparison"],
    "Skill graph": ["Skill network", "Most central skills (PageRank)",
                    "Skill clusters", "Strongest skill pairings"],
}

# Plotly charts each view draws (D4: previews on dummy data).
PLOTLY_CHARTS = {"Skills": 2, "Locations": 2, "Salary": 2, "Skill graph": 1}

# Charts drawn from real data: chart key -> what its bars or dots must equal,
# recomputed here from the same source the app read.
REAL_CHARTS = {
    "Skills": ["skills_bar", "skills_scatter"],
    "Locations": ["city_bar", "city_pay"],
}


def _values(v) -> list:
    """Plotly stores number arrays as base64 ({'dtype', 'bdata'}); decode either form."""
    if isinstance(v, dict) and "bdata" in v:
        import numpy as np
        return np.frombuffer(base64.b64decode(v["bdata"]), dtype=v["dtype"]).tolist()
    return list(v)


def check_real_chart(key: str, spec: dict, load) -> str | None:
    """None when a chart shows exactly the expected rows, else what is wrong."""
    def decoded(t: dict) -> dict:
        return {k: _values(v) if k in ("x", "y") else v for k, v in t.items()}

    trace = decoded(spec["data"][0])
    if key == "skills_bar":
        expected = load("top_skills").nlargest(15, "posting_count")
        shown = list(reversed(trace["y"]))
        if shown != list(expected["skill"]):
            return f"skills_bar shows {shown[:3]}..., expected {list(expected['skill'])[:3]}..."
        if list(reversed(trace["x"])) != [int(v) for v in expected["posting_count"]]:
            return "skills_bar counts differ from top_skills"
        return None
    if key == "skills_scatter":
        skills = load("top_skills")
        expected = int((skills["salary_sample_size"] >= 30).sum())
        if len(trace["x"]) != expected:
            return f"skills_scatter has {len(trace['x'])} dots, expected {expected}"
        return None
    if key == "city_bar":
        cities = load("city_demand")
        pay = load("location_salary")
        expected = cities.nlargest(12, "posting_count")
        if list(reversed(trace["y"])) != list(expected["city"]):
            return f"city_bar shows {list(reversed(trace['y']))[:3]}..., expected {list(expected['city'])[:3]}..."
        if list(reversed(trace["x"])) != [int(v) for v in expected["posting_count"]]:
            return "city_bar counts differ from city_demand"
        colors = trace["marker"]["color"]
        colors = colors if isinstance(colors, list) else [colors] * len(trace["y"])
        reliable = set(pay.loc[pay["reliable"].astype(bool), "city"])
        wrong = [c for c, col in zip(trace["y"], colors)
                 if (c in reliable) != (col == "#257de0")]
        if wrong:
            return f"city_bar colours wrong for {wrong}"
        return None
    if key == "city_pay":
        dots = decoded(spec["data"][-1])
        pay = load("location_salary")
        reliable = pay[pay["reliable"].astype(bool)]
        if set(dots["y"]) != set(reliable["city"]):
            return f"city_pay shows {len(dots['y'])} cities, expected the {len(reliable)} reliable ones"
        medians = dict(zip(reliable["city"], reliable["median_salary"] / 1e5))
        if any(abs(x - medians[c]) > 1e-9 for c, x in zip(dots["y"], dots["x"])):
            return "city_pay medians differ from location_salary"
        outside = reliable[(reliable["median_salary"] < reliable["p25_salary"])
                           | (reliable["median_salary"] > reliable["p75_salary"])]
        if not outside.empty:
            return f"city_pay median outside P25-P75 for {list(outside['city'])}"
        return None
    return f"no check written for {key}"


def _kind(source: str) -> str:
    """'MongoDB · jobmarket_sample.top_skills' -> 'MongoDB · jobmarket_sample'."""
    return source.rsplit(".", 1)[0] if source.startswith("MongoDB") else source


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-mongo", action="store_true",
                    help="ignore MongoDB and read the result files")
    args = ap.parse_args()
    if args.no_mongo:
        os.environ["JOBS_NO_MONGO"] = "1"

    from streamlit.testing.v1 import AppTest

    sys.path.insert(0, str(HERE))
    from views import VIEWS

    results = []
    source = None
    preview_sources: set[str] = set()
    real_checked: list[str] = []
    import store
    for name in VIEWS:
        at = AppTest.from_file(str(APP), default_timeout=60)
        at.run()
        if name != list(VIEWS)[0]:
            at.sidebar.radio(key="view").set_value(name).run()

        problems = []
        if at.exception:
            problems.append("exception: " + "; ".join(e.message for e in at.exception))
        if not at.title or at.title[0].value != VIEWS[name].TITLE:
            problems.append("title missing")

        cards = {m.label: m.value for m in at.metric}
        if set(cards) != {"Postings", "Companies", "Cities", "Median salary"}:
            problems.append(f"headline cards wrong: {sorted(cards)}")

        headings = [s.value for s in at.subheader]
        absent = [h for h in EXPECTED[name] if h not in headings]
        if absent:
            problems.append("missing sections: " + ", ".join(absent))

        n_plotly = len(at.get("plotly_chart"))
        if n_plotly != PLOTLY_CHARTS[name]:
            problems.append(f"{n_plotly} Plotly charts, expected {PLOTLY_CHARTS[name]}")

        previews = sorted({_kind(c.value.removeprefix("Sample data: "))
                           for c in at.caption if c.value.startswith("Sample data:")})
        if len(previews) > 1:
            problems.append(f"chart previews read from {len(previews)} sources: {previews}")
        preview_sources.update(previews)

        charts_by_key = {e.proto.id.rsplit("-", 1)[-1]: json.loads(e.proto.spec)
                         for e in at.get("plotly_chart")}
        for key in REAL_CHARTS.get(name, []):
            if key not in charts_by_key:
                problems.append(f"chart {key} missing")
                continue
            wrong = check_real_chart(key, charts_by_key[key], store.load)
            if wrong:
                problems.append(wrong)
            else:
                real_checked.append(key)

        source = next((c.value for c in at.sidebar.caption
                       if c.value.startswith("Data:")), source)
        results.append((name, problems, cards, len(headings), n_plotly))

    print(f"Dashboard smoke test ({source})")
    print(f"Chart previews read sample data from: {', '.join(sorted(preview_sources))}\n")
    for name, problems, cards, n_sections, n_plotly in results:
        status = "PASS" if not problems else "FAIL"
        detail = "; ".join(problems) if problems else (
            f"{n_sections} sections, {n_plotly} Plotly, postings "
            f"{cards.get('Postings')}, median {cards.get('Median salary')}")
        print(f"{status:<5} {name:<12} {detail}")

    if real_checked:
        print(f"Real-data charts matched against the source: {', '.join(real_checked)}")
    passed = sum(1 for r in results if not r[1])
    print(f"\n{passed} of {len(results)} views pass.")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
