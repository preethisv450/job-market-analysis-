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
from contextlib import contextmanager
import base64
import json
import os
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
APP = HERE / "app.py"

# Section headings each view must show, from the D1 wireframes.
EXPECTED = {
    "Skills": ["Most demanded skills", "Highest paying skills", "Demand against pay"],
    "Locations": ["Postings by city", "What each city pays", "City table",
                  "Role by city"],
    "Salary": ["Salary by experience band", "Year by year", "By role",
               "Predict a salary", "Model comparison"],
    "Skill graph": ["Skill network", "Most central skills (PageRank)",
                    "Skill clusters", "Strongest skill pairings"],
    # Career fit opens empty: the match, roadmap and resume parts appear once a
    # resume and a target are given, and career_checks() covers those.
    "Career fit": ["Your resume", "Target job"],
}

# Plotly charts each view draws (D4: previews on dummy data).
PLOTLY_CHARTS = {"Skills": 2, "Locations": 2, "Salary": 4, "Skill graph": 1,
                 "Career fit": 0}

# Charts drawn from real data: chart key -> what its bars or dots must equal,
# recomputed here from the same source the app read.
REAL_CHARTS = {
    "Skills": ["skills_bar", "skills_scatter"],
    "Locations": ["city_bar", "city_pay"],
    "Salary": ["salary_bands", "salary_years", "model_importance"],
    "Skill graph": ["graph_pagerank"],
}


def check_network(html: str, load) -> str | None:
    """The PyVis page shows exactly the default selection (charts.NETWORK_SKILLS/PAIRS)."""
    import re
    import charts
    nodes, edges = load("skill_nodes"), load("skill_edges")
    want_nodes, want_edges = charts.network_selection(nodes, edges)
    found = re.search(r"nodes = new vis\.DataSet\((\[.*?\])\);", html, re.S)
    found_e = re.search(r"edges = new vis\.DataSet\((\[.*?\])\);", html, re.S)
    if not found or not found_e:
        return "network page has no node or edge data"
    shown = {n["id"] for n in json.loads(found.group(1))}
    pairs = {frozenset((e["from"], e["to"])) for e in json.loads(found_e.group(1))}
    if shown != set(want_nodes["skill"]):
        return f"network shows {len(shown)} skills, expected {len(want_nodes)}"
    if pairs != {frozenset(p) for p in zip(want_edges["skill_a"], want_edges["skill_b"])}:
        return f"network shows {len(pairs)} pairs, expected {len(want_edges)}"
    if re.search(r'(?:src|href)="https?://', html):
        return "network page loads something from the internet"
    return None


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
    if key == "salary_bands":
        order = ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)", "6-10 (Senior)",
                 "10+ (Lead/Principal)"]
        exp = load("exp_vs_salary").set_index("exp_band").loc[order]
        if list(trace["x"]) != order:
            return f"salary_bands bands {trace['x']}"
        if any(abs(a - b) > 1e-9 for a, b in zip(trace["y"], exp["median_salary"] / 1e5)):
            return "salary_bands medians differ from exp_vs_salary"
        err = trace["error_y"]
        up, down = _values(err["array"]), _values(err["arrayminus"])
        if any(abs(m + u - h) > 1e-9 or abs(m - d - l) > 1e-9 for m, u, d, h, l in zip(
                trace["y"], up, down, exp["p75_salary"] / 1e5, exp["p25_salary"] / 1e5)):
            return "salary_bands whiskers differ from P25/P75"
        return None
    if key == "salary_years":
        years = load("salary_by_exp_year").sort_values("years_experience")
        if list(trace["x"]) != list(years["years_experience"]):
            return "salary_years years differ"
        if any(abs(a - b) > 1e-9 for a, b in zip(trace["y"], years["median_salary"] / 1e5)):
            return "salary_years medians differ from salary_by_exp_year"
        mean = decoded(spec["data"][1])
        if any(abs(a - b) > 1e-9 for a, b in zip(mean["y"], years["avg_salary"] / 1e5)):
            return "salary_years means differ"
        return None
    if key in ("graph_pagerank", "model_importance"):
        coll, label, value = (("skill_nodes", "skill", "pagerank") if key == "graph_pagerank"
                              else ("feature_importance", "feature", "importance"))
        expected = load(coll).nlargest(15, value)
        if list(reversed(trace["x"])) != [float(v) for v in expected[value]]:
            return f"{key} values differ from {coll}"
        if key == "graph_pagerank" and list(reversed(trace["y"])) != list(expected[label]):
            return f"{key} names differ from {coll}"
        return None
    return f"no check written for {key}"


def _open(view: str, **picks):
    """Open the app on one view with sidebar filters set, e.g. city="Pune"."""
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(str(APP), default_timeout=60)
    at.run()
    at.sidebar.radio(key="view").set_value(view)
    if picks:
        at.run()        # the filters are only drawn on the market-insight views
    for key, value in picks.items():
        at.sidebar.selectbox(key=f"filter_{key}").set_value(value)
    return at.run()


def _spec(at, key: str) -> dict:
    for e in at.get("plotly_chart"):
        if e.proto.id.endswith("-" + key):
            return json.loads(e.proto.spec)
    raise KeyError(key)


@contextmanager
def _data(store, hide: tuple[str, ...] = ()):
    """
    Run one check on chosen data only (added in D20). The "not loaded yet" checks and the
    stand-in checks were written before skill_city_exp_counts and the predictions sample
    were delivered (Pragna, D18) and while MongoDB had no predictions; with both now real,
    those checks read the real data instead. This turns MongoDB off for the one check and
    serves the result files minus `hide` (and, for salary_predictions, minus the sample).
    """
    import shutil
    import tempfile
    import predict
    import streamlit as st
    saved = (list(store.RESULT_DIRS), predict.SAMPLE_CSV, os.environ.get("JOBS_NO_MONGO"))
    with tempfile.TemporaryDirectory() as tmp:
        files = Path(tmp)
        for folder in reversed(saved[0]):      # earlier folders win, as in store._from_files
            if folder.exists():
                for f in folder.iterdir():
                    if f.is_file() and f.name not in {n for h in hide for n in (f"{h}.csv", f"res_{h}.csv")}:
                        shutil.copy2(f, files / f.name)
        store.RESULT_DIRS[:] = [files]
        if "salary_predictions" in hide:
            predict.SAMPLE_CSV = files / "no_sample.csv"
        os.environ["JOBS_NO_MONGO"] = "1"
        st.cache_data.clear()
        st.cache_resource.clear()
        try:
            yield
        finally:
            store.RESULT_DIRS[:] = saved[0]
            predict.SAMPLE_CSV = saved[1]
            if saved[2] is None:
                os.environ.pop("JOBS_NO_MONGO", None)
            else:
                os.environ["JOBS_NO_MONGO"] = saved[2]
            st.cache_data.clear()
            st.cache_resource.clear()


def _fixture_scec(top_skills, folder: Path) -> Path:
    """
    A stand-in skill_city_exp_counts whose totals equal top_skills exactly:
    each skill's postings split over three cities and two bands. Only used to
    prove the Skills filter path works before Pragna's real collection exists.
    """
    import pandas as pd
    rows = []
    split = [("Bengaluru", "3-6 (Mid)", 0.4), ("Bengaluru", "6-10 (Senior)", 0.2),
             ("Pune", "3-6 (Mid)", 0.15), ("Pune", "6-10 (Senior)", 0.1),
             ("Mumbai", "3-6 (Mid)", 0.15)]
    for row in top_skills.itertuples():
        left, left_n = int(row.posting_count), int(row.salary_sample_size)
        for i, (city, band, share) in enumerate(split):
            last = i == len(split) - 1
            n = left if last else int(row.posting_count * share)
            k = left_n if last else int(row.salary_sample_size * share)
            left, left_n = left - n, left_n - k
            rows.append({"skill": row.skill, "city": city, "exp_band": band,
                         "posting_count": n, "salary_sample_size": k,
                         "avg_salary": row.avg_salary})
    path = folder / "skill_city_exp_counts.csv"
    pd.DataFrame(rows).to_csv(path, index=False)
    return path


def filter_checks(store) -> list[tuple[str, list[str]]]:
    """Set filters in the sidebar and check that the charts and tables follow."""
    import tempfile
    import pandas as pd
    out = []

    # 1. City picked: that city's bar and dot turn orange, the city table shows it alone.
    at = _open("Locations", city="Pune")
    problems = [e.message for e in at.exception]
    bar = _spec(at, "city_bar")["data"][0]
    colors = dict(zip(bar["y"], bar["marker"]["color"]))
    if colors.get("Pune") != "#f47230" or any(
            c != "#257de0" for name, c in colors.items() if name != "Pune"):
        problems.append(f"city_bar colours with Pune picked: {colors}")
    dots = _spec(at, "city_pay")["data"][-1]
    picked = [c for c, col in zip(dots["y"], dots["marker"]["color"]) if col == "#f47230"]
    if picked != ["Pune"]:
        problems.append(f"city_pay highlights {picked}")
    if len(at.dataframe[0].value) != 1:
        problems.append(f"city table has {len(at.dataframe[0].value)} rows, expected 1")
    out.append(("Locations, city=Pune", problems))

    # 2. Experience band picked: the Salary view shows that band's numbers.
    band = "3-6 (Mid)"
    at = _open("Salary", exp=band)
    problems = [e.message for e in at.exception]
    exp = store.load("exp_vs_salary").set_index("exp_band").loc[band]
    metrics = {m.label: m.value for m in at.metric}
    if metrics.get(f"Median pay, {band}") != store.lakhs(exp["median_salary"]):
        problems.append(f"band metric {metrics.get(f'Median pay, {band}')}")
    bars = _spec(at, "salary_bands")["data"][0]
    picked = [b for b, c in zip(bars["x"], bars["marker"]["color"]) if c == "#f47230"]
    if picked != [band]:
        problems.append(f"salary_bands highlights {picked}")
    shapes = _spec(at, "salary_years")["layout"].get("shapes", [])
    if not any(s.get("x0") == 3 and s.get("x1") == 6 for s in shapes):
        problems.append("year chart does not shade 3-6 years")
    out.append((f"Salary, experience={band}", problems))

    # 3. Role picked: the Salary view shows that role only.
    role = "Data Engineer"
    at = _open("Salary", role=role)
    problems = [e.message for e in at.exception]
    want = store.load("salary_by_role").set_index("role").loc[role]
    metrics = {m.label: m.value for m in at.metric}
    if metrics.get(f"Median pay, {role}") != store.lakhs(want["median_salary"]):
        problems.append(f"role metric {metrics.get(f'Median pay, {role}')}")
    out.append((f"Salary, role={role}", problems))

    # 4. Skills with a city, before skill_city_exp_counts exists: says so, shows all.
    with _data(store, hide=("skill_city_exp_counts",)):
        at = _open("Skills", city="Pune")
        problems = [e.message for e in at.exception]
        if not any("skill_city_exp_counts" in i.value for i in at.info):
            problems.append("no note that the Skills filter needs skill_city_exp_counts")
        shown = list(reversed(_spec(at, "skills_bar")["data"][0]["y"]))
        if shown != list(store.load("top_skills").nlargest(15, "posting_count")["skill"]):
            problems.append("Skills bar changed without the data to filter it")
    out.append(("Skills, city=Pune (collection not loaded)", problems))

    # 5. Same, with a stand-in skill_city_exp_counts: the bar follows the filter.
    with _data(store):
        with tempfile.TemporaryDirectory() as tmp:
            path = _fixture_scec(store.load("top_skills"), Path(tmp))
            store.RESULT_DIRS.insert(0, Path(tmp))
            store.load.clear()
            try:
                at = _open("Skills", city="Pune", exp="3-6 (Mid)")
                problems = [e.message for e in at.exception]
                rows = pd.read_csv(path)
                want = (rows[(rows["city"] == "Pune") & (rows["exp_band"] == "3-6 (Mid)")]
                        .groupby("skill")["posting_count"].sum().nlargest(15))
                bar = _spec(at, "skills_bar")["data"][0]
                if list(reversed(bar["y"])) != list(want.index) or \
                        list(reversed(_values(bar["x"]))) != [int(v) for v in want]:
                    problems.append("Skills bar does not match the filtered counts")
            finally:
                store.RESULT_DIRS.pop(0)
                store.load.clear()
    out.append(("Skills, city=Pune + 3-6 (with skill_city_exp_counts)", problems))
    return out


def _fixture_predictions(folder: Path) -> Path:
    """
    A stand-in salary_predictions built from the 300 real postings in
    data/samples/ml_features_sample.csv: advertised pay is the real salary, the
    "prediction" is that salary times a fixed factor between 0.6 and 1.5, and
    the 80% range is the prediction × 0.58 to × 1.83 (Pragna's D13 factors).
    Test-only: it lives in a temporary folder for the length of a check.
    """
    import pandas as pd
    src = pd.read_csv(HERE.parents[1] / "data" / "samples" / "ml_features_sample.csv",
                      dtype={"job_id": str})
    factor = 0.6 + (src.index % 10) * 0.1
    pred = (src["salary_mid"] * factor).round(-3)
    out = pd.DataFrame({
        "job_id": src["job_id"], "job_title": src["title_cat"], "city": src["city_cat"],
        "exp_band": src["exp_band"], "exp_years": src["exp_mid"], "skills": src["skills"],
        "advertised_salary": src["salary_mid"], "predicted_salary": pred,
        "predicted_low": (pred * 0.58).round(-3), "predicted_high": (pred * 1.83).round(-3),
        "used_in": src["split"], "model": "stand-in"})
    path = folder / "salary_predictions.csv"
    out.to_csv(path, index=False)
    return path


def predict_checks(store) -> list[tuple[str, list[str]]]:
    """The Predict Salary form (D11): what it accepts, refuses and passes on."""
    import predict
    out = []

    problems = []
    opts = predict.options()
    m = predict.manifest()
    if len(opts["skills"]) != len(m["skills_vocab"]):
        problems.append("form offers a different skill list from the model's")
    if set(opts["cities"]) != set(m["categorical"]["city_cat"]):
        problems.append("form offers different cities from the model's")
    out.append((f"Options are the model's: {len(opts['roles'])} roles, "
                f"{len(opts['cities'])} cities, {len(opts['skills'])} skills", problems))

    cases = [
        (("Data Engineer", ["Python"], 3, "Pune"), []),
        ((None, [], 3, None), ["Pick a role.", "Pick a city.", "Pick at least one skill."]),
        (("Data Engineer", ["Python"], -1, "Pune"), ["Experience must be between 0 and 40 years."]),
        (("Data Engineer", ["Python"], 41, "Pune"), ["Experience must be between 0 and 40 years."]),
        (("Data Engineer", ["Cobol 2099"], 3, "Pune"), ["Not in the model's skill list: Cobol 2099."]),
        (("Data Engineer", opts["skills"][:11], 3, "Pune"),
         ["Pick at most 10 skills; postings list 2 on average."]),
        (("Astronaut", ["Python"], 3, "Pune"), ["'Astronaut' is not a role the model knows."]),
    ]
    problems = [f"{args}: got {predict.validate(*args).errors}"
                for args, want in cases if predict.validate(*args).errors != want]
    out.append((f"Input checks: {len(cases)} cases accepted or refused correctly", problems))

    problems = []
    for years, band in [(0, "0-1 (Fresher)"), (0.5, "0-1 (Fresher)"), (1, "1-3 (Junior)"),
                        (3, "3-6 (Mid)"), (5.5, "3-6 (Mid)"), (6, "6-10 (Senior)"),
                        (10, "10+ (Lead/Principal)")]:
        got = predict.features(predict.Inputs("Data Engineer", ("Python",), years, "Pune"))
        if got["exp_band"] != band:
            problems.append(f"{years} years -> {got['exp_band']}, expected {band}")
    for title, level in [("Senior Software Engineer", "senior"), ("Sales Manager", "manager"),
                         ("Team Lead", "lead"), ("Branch Manager", "manager"),
                         ("Data Engineer", "other"), ("Management Trainee", "entry")]:
        if predict.title_level(title) != level:
            problems.append(f"{title} -> {predict.title_level(title)}, expected {level}")
    out.append(("Features: experience bands and title levels as the model builds them", problems))

    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(str(APP), default_timeout=60)
    at.run()
    at.sidebar.radio(key="view").set_value("Salary").run()
    submit = next(b for b in at.button if b.label == "Estimate salary")
    submit.click().run()
    errors = [e.value for e in at.error]
    problems = [] if errors == ["Pick a role.", "Pick a city.", "Pick at least one skill."] \
        else [f"empty form showed {errors}"]
    at.selectbox(key="pf_role").set_value("Data Engineer")
    at.selectbox(key="pf_city").set_value("Pune")
    at.multiselect(key="pf_skills").set_value(["Python", "SQL"])
    at.number_input(key="pf_years").set_value(4.0)
    next(b for b in at.button if b.label == "Estimate salary").click().run()
    problems += [e.message for e in at.exception] + [f"error shown: {e.value}" for e in at.error]
    if not any("3-6 (Mid)" in m.value and "Pune" in m.value for m in at.success):
        problems.append("valid input not confirmed with its band")
    out.append(("Form in the app: empty refused, valid accepted", problems))

    # D12: actual against predicted. Without predictions: the sample, said plainly.
    with _data(store, hide=("salary_predictions",)):
        at = _open("Salary")
        problems = [e.message for e in at.exception]
        if not any("Waiting for the model's predictions" in c.value for c in at.caption):
            problems.append("no note that the predictions are not loaded")
    out.append(("Accuracy chart without predictions: shows the sample and says so", problems))

    # With a stand-in salary_predictions: the chart and numbers follow it.
    import tempfile
    import pandas as pd
    with _data(store):
        with tempfile.TemporaryDirectory() as tmp:
            path = _fixture_predictions(Path(tmp))
            store.RESULT_DIRS.insert(0, Path(tmp))
            store.load.clear()
            try:
                at = _open("Salary")
                problems = [e.message for e in at.exception]
                data = pd.read_csv(path)
                test = data[data["used_in"] == "test"]
                dots = _spec(at, "salary_avp")["data"][1]
                if len(_values(dots["x"])) != len(test):
                    problems.append(f"{len(_values(dots['x']))} dots, expected {len(test)} held-out postings")
                inside = ((test["advertised_salary"] >= test["predicted_low"])
                          & (test["advertised_salary"] <= test["predicted_high"])).mean()
                metrics = {m.label: m.value for m in at.metric}
                if metrics.get("Inside the 80% range") != f"{inside:.0%}":
                    problems.append(f"range metric {metrics.get('Inside the 80% range')}, expected {inside:.0%}")
                miss = store.lakhs((test["predicted_salary"] - test["advertised_salary"]).abs().median())
                if metrics.get("Typical miss (median)") != miss:
                    problems.append(f"miss metric {metrics.get('Typical miss (median)')}, expected {miss}")
            finally:
                store.RESULT_DIRS.pop(0)
                store.load.clear()
    out.append(("Accuracy chart with predictions: held-out dots and metrics match", problems))

    # D13: the estimate. Without predictions: no number, and a note why.
    def submit(at, role, city, skills, years):
        at.selectbox(key="pf_role").set_value(role)
        at.selectbox(key="pf_city").set_value(city)
        at.multiselect(key="pf_skills").set_value(skills)
        at.number_input(key="pf_years").set_value(years)
        next(b for b in at.button if b.label == "Estimate salary").click().run()
        return at

    with _data(store, hide=("salary_predictions",)):
        at = submit(_open("Salary"), "Other", "Mumbai", ["Customer Service", "Sales"], 2.5)
        problems = [e.message for e in at.exception]
        if any(m.label == "Estimated advertised salary" for m in at.metric):
            problems.append("an estimate was shown with no predictions loaded")
        if not any("stored predictions" in i.value for i in at.info):
            problems.append("no note that the estimate needs the stored predictions")
    out.append(("Estimate without predictions: no number, says why", problems))

    # With the stand-in: the estimate is the median of the listed postings'
    # predictions, all from the input's experience band.
    with _data(store):
        with tempfile.TemporaryDirectory() as tmp:
            path = _fixture_predictions(Path(tmp))
            store.RESULT_DIRS.insert(0, Path(tmp))
            store.load.clear()
            try:
                at = submit(_open("Salary"), "Other", "Mumbai",
                            ["Customer Service", "Sales"], 2.5)
                problems = [e.message for e in at.exception]
                metrics = {m.label: m.value for m in at.metric}
                listed = next(d.value for d in at.dataframe if "job_id" in d.value.columns)
                data = pd.read_csv(path).set_index("job_id")
                rows = data.loc[listed["job_id"]]
                want = store.lakhs(rows["predicted_salary"].median())
                if metrics.get("Estimated advertised salary") != want:
                    problems.append(f"estimate {metrics.get('Estimated advertised salary')}, "
                                    f"expected {want}")
                want = (f"{store.lakhs(rows['predicted_low'].median())} – "
                        f"{store.lakhs(rows['predicted_high'].median())}")
                if metrics.get("80% range") != want:
                    problems.append(f"range {metrics.get('80% range')}, expected {want}")
                if set(rows["exp_band"]) != {"1-3 (Junior)"} or len(rows) != 30:
                    problems.append(f"{len(rows)} postings from bands {set(rows['exp_band'])}")
                if (rows["city"] == "Mumbai").sum() == 0:
                    problems.append("no posting from the chosen city ranked in")
            finally:
                store.RESULT_DIRS.pop(0)
                store.load.clear()
    out.append(("Estimate with predictions: median of 30 listed postings, same band", problems))
    return out


CAREER_RESUME = """Asha Rao
asha.rao@example.com  +91 98765 43210
Education
B.E. Computer Science
Skills
Python, SQL, Pandas, Excel
Projects
- Worked on a dashboard for sales data using python
- Responsible for cleaning data
- Built a Spark pipeline that cut load time by 40% for 2M rows
"""
CAREER_POSTING = "Data Analyst. Must know SQL, Python, Tableau, Statistics, AWS and Excel."


def career_checks(store) -> list[tuple[str, list[str]]]:
    """Career fit: match score, roadmap, resume improver, and the view itself."""
    import io
    import pandas as pd
    import career
    import resume
    from views import career as career_view
    out = []

    # 1. Scoring: 2 of 4 equally weighted skills is 50%, each gap is +25.
    problems = []
    p = career.posting_profile("Python, SQL, AWS and Spark")
    m = career.match(["Python", "SQL", "Git"], p)
    if round(m.score) != 50:
        problems.append(f"score {m.score}, expected 50")
    if sorted(m.missing["skill"]) != ["AWS", "Spark"] or \
            [round(g) for g in m.missing["gain"]] != [25, 25]:
        problems.append(f"missing {m.missing.to_dict('records')}")
    if m.extra != ["Git"]:
        problems.append(f"extra {m.extra}")
    if not m.reasons:
        problems.append("no reasons given")
    plan = career.roadmap(m, ["Python", "SQL", "Git"], store.load)
    if [round(x) for x in plan["score_after"]] != [75, 100]:
        problems.append(f"roadmap scores {list(plan['score_after'])}, expected 75, 100")
    if any(not c["url"].startswith("https://") for cs in plan["courses"] for c in cs):
        problems.append("a course link is not https")
    out.append(("Match: 2 of 4 skills = 50%, each gap +25, roadmap ends at 100%", problems))

    # 2. Role profiles weight skills by how often the role's postings ask.
    problems = []
    table = pd.DataFrame({"role": ["Data Analyst"] * 3 + ["Tiny role"],
                          "skill": ["SQL", "Python", "AWS", "SQL"],
                          "postings": [80, 40, 10, 5],
                          "role_postings": [100, 100, 100, 5]})
    fake = lambda name: table if name == "role_skill_counts" else pd.DataFrame()
    roles, src = career.role_options(fake)
    if roles != ["Data Analyst"] or src != "role_skill_counts":
        problems.append(f"roles {roles} from {src}: the 5-posting role should be left out")
    rp = career.role_profile("Data Analyst", fake)
    rm = career.match(["SQL"], rp)
    if round(rm.score) != round(100 * 80 / 130):
        problems.append(f"score {rm.score:.1f}, expected {100 * 80 / 130:.1f}")
    ranked = career.rank_roles(["SQL"], fake)
    if list(ranked["role"]) != ["Data Analyst"] or round(ranked.iloc[0]["score"]) != round(rm.score):
        problems.append(f"ranking {ranked.to_dict('records')}")
    out.append(("Role profile: skills weighted by share of postings, small roles left out",
                problems))

    # 2b. Jobs that fit you: roles ranked by your match, best first, in the view.
    problems = []
    import hashlib
    import tempfile
    roles = pd.DataFrame({
        "role": ["Data Analyst"] * 4 + ["Data Engineer"] * 4 + ["Sales Executive"] * 2,
        "skill": ["SQL", "Python", "Excel", "Tableau",
                  "Python", "Spark", "AWS", "SQL", "Negotiation", "CRM"],
        "postings": [90, 70, 60, 50, 90, 80, 70, 40, 95, 50],
        "role_postings": [100] * 4 + [120] * 4 + [300] * 2})
    mine = career.read_skills(CAREER_RESUME)
    want = career.rank_roles(mine, lambda n: roles if n == "role_skill_counts" else pd.DataFrame())
    if list(want["role"]) != ["Data Analyst", "Data Engineer"]:
        problems.append(f"ranking {list(want['role'])}: expected Data Analyst, Data "
                        "Engineer, and no Sales Executive (no skill in common)")
    with tempfile.TemporaryDirectory() as folder:
        roles.to_csv(Path(folder) / "role_skill_counts.csv", index=False)
        store.RESULT_DIRS.insert(0, Path(folder))
        store.load.clear()
        try:
            at = _open("Career fit")
            at.text_area(key="career_resume_text").input(CAREER_RESUME).run()
            if at.exception:
                problems.append("exception: " + "; ".join(e.message for e in at.exception))
            else:
                if "Jobs that fit you" not in [h.value for h in at.subheader]:
                    problems.append("no Jobs that fit you section")
                key = "career_role_" + hashlib.md5(",".join(mine).encode()).hexdigest()[:8]
                picked = at.selectbox(key=key).value
                if picked != "Data Analyst":
                    problems.append(f"preselected role {picked}, expected Data Analyst")
                cards = {x.label: x.value for x in at.metric}
                if cards.get("Match") != f"{want.iloc[0]['score']:.0f}%":
                    problems.append(f"Match card {cards.get('Match')}, expected "
                                    f"{want.iloc[0]['score']:.0f}%")
        finally:
            store.RESULT_DIRS.pop(0)
            store.load.clear()
    out.append(("Jobs that fit you: roles ranked by match, best one opened", problems))

    # 3. Curated free courses load, and every skill gets links.
    problems = []
    cur = career.courses()
    if not cur:
        problems.append("data/career/free_courses.csv missing or empty")
    for skill in ("Python", "Kubernetes"):
        if len(career.course_links(skill, cur)) < 2:
            problems.append(f"{skill}: fewer than 2 links")
    out.append((f"Courses: {sum(map(len, cur.values()))} curated, search links for the rest",
                problems))

    # 4. Resume rules: weak bullets caught, strong ones left alone.
    problems = []
    items = resume.bullets(CAREER_RESUME)
    reviews = [resume.review_bullet(b) for b in items]
    if len(items) != 3:
        problems.append(f"{len(items)} bullets found, expected 3")
    elif not (reviews[0].issues and reviews[1].issues) or reviews[2].issues:
        problems.append("weak/strong bullets misjudged")
    elif not reviews[0].suggestion.startswith("Built"):
        problems.append(f"rewrite {reviews[0].suggestion!r}")
    a = resume.ats_check(resume.ResumeText(CAREER_RESUME, "pasted"),
                         ["Python", "SQL", "AWS"], career.read_skills(CAREER_RESUME))
    checks = {n: ok for n, ok, _ in a.checks}
    if not checks["Contact details"] or not checks["Standard section headings"]:
        problems.append("contact details or sections not found")
    if checks["Length"]:
        problems.append("a 50-word resume passed the length check")
    if a.keywords_missing != ["AWS"]:
        problems.append(f"missing keywords {a.keywords_missing}")
    out.append(("Resume: weak bullets flagged and rewritten, ATS checks", problems))

    # 5. Uploads: DOCX tables are counted, PDF text is read.
    problems = []
    try:
        import docx
        d = docx.Document()
        d.add_paragraph("Skills: Python, SQL")
        d.add_table(rows=1, cols=2).rows[0].cells[0].text = "Tableau"
        buf = io.BytesIO()
        d.save(buf)
        r = resume.read_file("cv.docx", buf.getvalue())
        if r.tables != 1 or "Tableau" not in r.text:
            problems.append(f"docx: {r.tables} tables, text {r.text!r}")
    except ImportError:
        problems.append("python-docx not installed (pip install -r requirements.txt)")
    try:
        from reportlab.pdfgen import canvas
        buf = io.BytesIO()
        c = canvas.Canvas(buf)
        c.drawString(72, 720, "Skills: Python, SQL, Power BI")
        c.save()
        r = resume.read_file("cv.pdf", buf.getvalue())
        if "Power BI" not in career.read_skills(r.text):
            problems.append(f"pdf text not read: {r.text!r}")
    except ImportError:
        pass                         # reportlab only makes the test PDF; optional
    out.append(("Uploads: DOCX and PDF text read", problems))

    # 6. Nothing goes online without a key and a tick.
    problems = []
    saved = os.environ.pop("ANTHROPIC_API_KEY", None)
    try:
        if resume.llm_available():
            problems.append("Claude rewrite offered with no API key")
    finally:
        if saved is not None:
            os.environ["ANTHROPIC_API_KEY"] = saved
    out.append(("Offline by default: no API key, no rewrite button", problems))

    # 7. The view end to end: paste a resume and a posting.
    problems = []
    at = _open("Career fit")
    at.text_area(key="career_resume_text").input(CAREER_RESUME).run()
    at.text_area(key="career_posting").input(CAREER_POSTING).run()
    if at.exception:
        problems.append("exception: " + "; ".join(e.message for e in at.exception))
    else:
        want = career.match(career.read_skills(CAREER_RESUME),
                            career.posting_profile(CAREER_POSTING))
        cards = {x.label: x.value for x in at.metric}
        if cards.get("Match") != f"{want.score:.0f}%":
            problems.append(f"Match card {cards.get('Match')}, expected {want.score:.0f}%")
        heads = [h.value for h in at.subheader]
        for h in ("Match score", "Why", "Skill gap roadmap", "ATS check", "Bullet points"):
            if h not in heads:
                problems.append(f"no {h} section")
        try:
            steps = _values(_spec(at, "career_steps")["data"][0]["x"])
            if steps != ["Now"] + [f"+ {s}" for s in want.missing["skill"]]:
                problems.append(f"roadmap steps {steps}")
        except KeyError:
            problems.append("roadmap chart missing")
        if not at.get("download_button"):
            problems.append("no Download my report button")
    out.append(("View: resume + posting gives the same score, roadmap and checks", problems))

    # 8. The sample button fills both boxes; the report carries the same result.
    problems = []
    from views import career as career_view
    at = _open("Career fit")
    at.button(key="career_sample").click().run()
    if at.exception:
        problems.append("exception: " + "; ".join(e.message for e in at.exception))
    else:
        want = career.match(career.read_skills(career_view.SAMPLE_RESUME),
                            career.posting_profile(career_view.SAMPLE_POSTING))
        cards = {x.label: x.value for x in at.metric}
        if cards.get("Match") != f"{want.score:.0f}%":
            problems.append(f"Match card {cards.get('Match')} after the sample button, "
                            f"expected {want.score:.0f}%")
        plan = career.roadmap(want, career.read_skills(career_view.SAMPLE_RESUME), store.load)
        html = career_view.report_html(career.posting_profile(career_view.SAMPLE_POSTING),
                                       want, plan, None, [])
        if f"{want.score:.0f}% match" not in html or "<table>" not in html:
            problems.append("report is missing the score or the roadmap")
    out.append(("Sample resume button and downloadable report", problems))

    # 9. Skill map: your skills and the job's on one map; the Skill graph rings yours.
    problems = []
    import charts
    edges = store.load("skill_edges")
    if edges.empty:
        problems.append("no skill_edges to draw from")
    else:
        mine = ["Python", "SQL", "Pandas"]
        target = pd.DataFrame({"skill": ["Python", "SQL", "Spark", "Machine Learning"],
                               "points": [25.0, 25.0, 25.0, 25.0]})
        html, st_ = charts.career_network(mine, target, edges)
        if st_["have"] != ["Python", "SQL"] or st_["need"] != ["Machine Learning", "Spark"]:
            problems.append(f"have {st_['have']}, need {st_['need']}")
        if not st_["bridges"]:
            problems.append("no bridge found from Python/SQL/Pandas to Spark or ML")
        if "lightgray" in html or re.search(r'(?:src|href)="https?://', html):
            problems.append("skill map has a grey frame or loads from the internet")
        nodes = store.load("skill_nodes")
        top = nodes.nlargest(charts.NETWORK_SKILLS, "pagerank")["skill"].iloc[0]
        html2, st2 = charts.pyvis_network(nodes, edges, highlight={top, "Cobol 2099"})
        if st2["highlighted"] != [top] or '"borderWidth": 4' not in html2:
            problems.append(f"Skill graph highlight: {st2['highlighted']}")
    at = _open("Career fit")
    at.button(key="career_sample").click().run()
    if at.exception:
        problems.append("exception: " + "; ".join(e.message for e in at.exception))
    elif "How your skills connect to this job" not in [h.value for h in at.subheader]:
        problems.append("no Skill map tab")
    elif not at.session_state["career_mine"]:
        problems.append("resume skills not passed on to the Skill graph")
    out.append(("Skill map tab and resume highlight in the Skill graph", problems))

    # 10. Every resume gets an output: fresher or experienced, with or without a target.
    problems = []
    import datetime
    day = datetime.date(2026, 12, 9)
    cases = [
        (career_view.SAMPLE_RESUME, "0-1 (Fresher)"),         # internship only; B.E. ignored
        (career_view.EXPERIENCED_RESUME, "6-10 (Senior)"),     # Jun 2017 - Present
        ("Summary\n12+ years of software experience\nEducation\nB.E. 2008 - 2012",
         "10+ (Lead/Principal)"),
        ("Experience\nA 2019 to 2020\nB 01/2020 - 06/2022", "3-6 (Mid)"),  # overlap once
    ]
    for text, want_band in cases:
        years, _ = resume.experience_years(text, day)
        if resume.band_of(years) != want_band:
            problems.append(f"{text[:25]!r}: {years} years, expected {want_band}")
    three = resume.ResumeText(career_view.EXPERIENCED_RESUME, "pdf", pages=3)
    fresher = {n: ok for n, ok, _ in resume.ats_check(three, [], [], "0-1 (Fresher)").checks}
    lead = {n: ok for n, ok, _ in resume.ats_check(three, [], [], "10+ (Lead/Principal)").checks}
    if fresher.get("Pages") or not lead.get("Pages"):
        problems.append("3 pages should fail for a fresher and pass at lead level")
    if "Keywords from the target" in fresher:
        problems.append("keyword check shown with no target")
    at = _open("Career fit")
    at.text_area(key="career_resume_text").input(career_view.EXPERIENCED_RESUME).run()
    if at.exception:
        problems.append("exception: " + "; ".join(e.message for e in at.exception))
    else:
        heads = [h.value for h in at.subheader]
        if "ATS check" not in heads or "Bullet points" not in heads:
            problems.append("a resume with no target got no resume check")
        levels = [s.value for s in at.selectbox if s.label == "Your experience level"]
        if levels != ["6-10 (Senior)"]:
            problems.append(f"experience level {levels}, expected 6-10 (Senior)")
    at = _open("Career fit")
    at.button(key="career_sample_exp").click().run()
    if at.exception:
        problems.append("exception: " + "; ".join(e.message for e in at.exception))
    elif "Match" not in {x.label for x in at.metric}:
        problems.append("experienced sample gave no match")
    out.append(("Every resume gets an output: fresher or experienced, target or not",
                problems))

    # 11. Design-template PDFs: letters spaced apart are joined back, and flagged.
    problems = []
    raw = ("A S H A  R A O\nP r o f e s s i o n a l  E x p e r i e n c e\n"
           "B u i l t  d a s h b o a r d s  i n  P y t h o n  a n d  S Q L  f o r  "
           "t h e  f i n a n c e  t e a m\nPlain line stays")
    text, n = resume.despace(raw)
    if n != 3 or "Built dashboards in Python and SQL for the finance team" not in text \
            or "Plain line stays" not in text:
        problems.append(f"despace gave {n} lines: {text!r}")
    if career.read_skills(text) != ["Python", "SQL"]:
        problems.append(f"skills after joining: {career.read_skills(text)}")
    if resume.bullets(text) != ["Built dashboards in Python and SQL for the finance team"]:
        problems.append(f"bullets without symbols: {resume.bullets(text)}")
    checks = {c[0]: c[1] for c in resume.ats_check(
        resume.ResumeText(text, "pdf", spaced=n), [], []).checks}
    if checks["Text can be read"]:
        problems.append("spaced-out PDF text not flagged")
    out.append(("Design-template PDFs: spaced letters joined, bullets found, flagged",
                problems))
    return out


def _kind(source: str) -> str:
    """'MongoDB · jobmarket_sample.top_skills' -> 'MongoDB · jobmarket_sample'."""
    return source.rsplit(".", 1)[0] if source.startswith("MongoDB") else source


def _quiet_streamlit() -> None:
    """
    Outside `streamlit run`, Streamlit logs "missing ScriptRunContext" and "No
    runtime found" on every cached call. They are harmless and buried the
    results (D16), and its own log-level setting doesn't reach them because
    the test runner resets it, so these two messages are dropped here.
    """
    import logging
    noise = ("missing ScriptRunContext", "No runtime found")
    handle = logging.Logger.handle

    def quiet(self, record):
        if not any(n in record.getMessage() for n in noise):
            handle(self, record)
    logging.Logger.handle = quiet


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-mongo", action="store_true",
                    help="ignore MongoDB and read the result files")
    args = ap.parse_args()
    if args.no_mongo:
        os.environ["JOBS_NO_MONGO"] = "1"
    _quiet_streamlit()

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
        # The Salary view adds its three accuracy cards once the model's predictions are loaded.
        extra = set(cards) - {"Postings", "Companies", "Cities", "Median salary"}
        if not {"Postings", "Companies", "Cities", "Median salary"} <= set(cards) or \
                extra - ({"Held-out postings", "Inside the 80% range", "Typical miss (median)"}
                         if name == "Salary" else set()):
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

        if name == "Skill graph":
            frames = at.get("iframe")
            if len(frames) != 1:
                problems.append(f"{len(frames)} network frames, expected 1")
            else:
                wrong = check_network(frames[0].proto.srcdoc, store.load)
                problems += [wrong] if wrong else []
                if not wrong:
                    real_checked.append("skill_network")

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

    extra = [("Filters (D8)", filter_checks(store)),
             ("Predict Salary (D11-D13)", predict_checks(store)),
             ("Career fit", career_checks(store))]
    for title, rows in extra:
        print(f"\n{title}")
        for case, problems in rows:
            print(f"{'PASS' if not problems else 'FAIL':<5} {case}"
                  + ("" if not problems else "  " + "; ".join(problems)))

    passed = sum(1 for r in results if not r[1])
    checks = [p for _, rows in extra for _, p in rows]
    c_passed = sum(1 for p in checks if not p)
    print(f"\n{passed} of {len(results)} views pass, "
          f"{c_passed} of {len(checks)} feature checks pass.")
    return 0 if passed == len(results) and c_passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
