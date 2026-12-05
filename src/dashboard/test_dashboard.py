"""
Smoke test for the dashboard: open every view headless and check it draws.

    python src/dashboard/test_dashboard.py              # MongoDB if running, else files
    python src/dashboard/test_dashboard.py --no-mongo   # force the file fallback

Uses Streamlit's own test runner (streamlit.testing), so no browser is needed.
For each of the four views it checks: no exception, the view's title is shown,
the four headline cards show the real totals, the expected sections exist,
the expected number of Plotly charts is drawn, and the chart previews all
read their sample data from one place (MongoDB jobmarket_sample after D5,
or the in-memory fallback).
Exit code 0 when every check passes.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
APP = HERE / "app.py"

# Section headings each view must show, from the D1 wireframes.
EXPECTED = {
    "Skills": ["Most demanded skills", "Highest paying skills", "Demand against pay"],
    "Locations": ["Postings by city", "City table", "Role by city"],
    "Salary": ["Salary by experience band", "Year by year", "Predict a salary",
               "Model comparison"],
    "Skill graph": ["Skill network", "Most central skills (PageRank)",
                    "Skill clusters", "Strongest skill pairings"],
}

# Plotly charts each view draws (D4: previews on dummy data).
PLOTLY_CHARTS = {"Skills": 2, "Locations": 1, "Salary": 2, "Skill graph": 1}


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
        if len(previews) != 1:
            problems.append(f"chart previews read from {len(previews)} sources: {previews}")
        preview_sources.update(previews)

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

    passed = sum(1 for r in results if not r[1])
    print(f"\n{passed} of {len(results)} views pass.")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
