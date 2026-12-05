"""
D10 milestone audit: are the numbers on the dashboard right, and do the
collections behind them agree with each other?

    python src/dashboard/audit.py              # MongoDB if loaded, else the files
    python src/dashboard/audit.py --no-mongo   # the committed files only

Part 1, the collections agree. Different jobs computed these collections
(Hive/Spark SQL, Spark, MapReduce), so totals that must be equal are checked
against each other: every city's postings add up to the headline total, every
band's too, Hive's skill counts equal MapReduce's, and so on.

Part 2, the screen agrees. The app is opened headless on each live view and
every number printed on it (headline cards, sentences under charts) is
compared with a value recomputed here from the collections.

The chart contents themselves (bars, dots, whiskers) are checked one by one in
test_dashboard.py; this file covers what that does not.

Exit code 0 when every check passes.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
APP = HERE / "app.py"
BAND_ORDER = ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)",
              "6-10 (Senior)", "10+ (Lead/Principal)"]


def collection_checks(load) -> list[tuple[str, bool, str]]:
    h = load("headline").iloc[0]
    total, with_pay = int(h["total_postings"]), int(h["postings_with_salary"])
    cities, bands = load("city_demand"), load("exp_vs_salary")
    pay, skills = load("location_salary"), load("top_skills")
    years, mr = load("salary_by_exp_year"), load("mr_skill_counts")
    tsv = HERE.parents[1] / "data" / "docs" / "results" / "mr_skill_counts.tsv"
    if mr.empty and tsv.exists():
        import pandas as pd       # Pragna's MapReduce output (D9), tab-separated, no header
        mr = pd.read_csv(tsv, sep="\t", names=["skill", "posting_count"])
    out = []

    def check(name: str, ok: bool, detail: str) -> None:
        out.append((name, bool(ok), detail))

    s = int(cities["posting_count"].sum())
    check("City postings add up to the total", s == total,
          f"city_demand {s:,} = headline {total:,}")
    s = int(cities["salary_sample_size"].sum())
    check("City pay samples add up", s == with_pay,
          f"city_demand {s:,} = headline postings_with_salary {with_pay:,}")
    check("Number of cities", len(cities) == int(h["total_cities"]),
          f"{len(cities):,} rows in city_demand = headline {int(h['total_cities']):,}")
    s, n = int(pay["posting_count"].sum()), int(pay["salary_sample_size"].sum())
    check("Spark's city table agrees (D8)", s == total and n == with_pay,
          f"location_salary {s:,} postings, {n:,} stating pay")
    s, n = int(bands["posting_count"].sum()), int(bands["salary_sample_size"].sum())
    check("Experience bands add up", s == total and n == with_pay,
          f"exp_vs_salary {s:,} postings, {n:,} stating pay, incl. Unknown")
    pct = round(100 * with_pay / total, 1)
    check("Disclosure share", abs(pct - float(h["pct_salary_disclosed"])) < 0.05,
          f"{with_pay:,} / {total:,} = {pct}%, headline says {h['pct_salary_disclosed']}%")

    unknown = int(bands.set_index("exp_band").loc["Unknown", "salary_sample_size"])
    s = int(years["posting_count"].sum())
    gap = with_pay - unknown - s
    check("Year-by-year sample", 0 <= gap <= 100,
          f"{s:,} = {with_pay:,} stating pay − {unknown:,} with no experience − "
          f"{gap} in years under 10 postings (dropped by the query)")

    if not mr.empty:
        mr_counts = dict(zip(mr["skill"], mr["posting_count"]))
        same = sum(1 for k, v in zip(skills["skill"], skills["posting_count"])
                   if mr_counts.get(k) == v)
        check("Hive skill counts = MapReduce (D9)", same == len(skills) == len(mr_counts),
              f"{same} of {len(skills)} skills identical")
    # pct_of_postings is rounded to 2 decimals, so each skill only pins the
    # denominator to a range. If one number of "postings listing a skill" lies
    # inside every skill's range, all 138 shares were computed against it.
    pos = skills[skills["pct_of_postings"] > 0]
    low = (pos["posting_count"] * 100 / (pos["pct_of_postings"] + 0.005)).max()
    high = (pos["posting_count"] * 100 / (pos["pct_of_postings"] - 0.005)).min()
    check("One denominator for every skill share", low <= high,
          f"all {len(pos)} shares fit one count of postings listing a skill: "
          f"{low:,.0f} to {high:,.0f}")

    reliable = pay[pay["reliable"].astype(bool)]
    bad = reliable[(reliable["p25_salary"] > reliable["median_salary"])
                   | (reliable["median_salary"] > reliable["p75_salary"])]
    check("City medians inside their quartiles", bad.empty,
          f"{len(reliable)} ranked cities, P25 ≤ median ≤ P75 in all")
    floor = int(reliable["salary_sample_size"].min()) if not reliable.empty else 0
    unranked = int(pay.loc[~pay["reliable"].astype(bool), "salary_sample_size"].max())
    check("`reliable` means 200+ stating pay", floor >= 200 > unranked,
          f"smallest ranked city {floor}, largest unranked {unranked}")
    b = bands.set_index("exp_band").loc[BAND_ORDER]
    ordered = all(b["p25_salary"] <= b["median_salary"]) and all(
        b["median_salary"] <= b["p75_salary"])
    rising = list(b["median_salary"]) == sorted(b["median_salary"])
    check("Band medians inside quartiles, rising with experience", ordered and rising,
          " → ".join(f"₹{v / 1e5:.1f}L" for v in b["median_salary"]))
    return out


def screen_checks(load, lakhs) -> list[tuple[str, bool, str]]:
    from streamlit.testing.v1 import AppTest

    h = load("headline").iloc[0]
    skills, cities = load("top_skills"), load("city_demand")
    bands = load("exp_vs_salary").set_index("exp_band")
    out = []

    def page(view: str):
        at = AppTest.from_file(str(APP), default_timeout=60)
        at.run()
        at.sidebar.radio(key="view").set_value(view)
        return at.run()

    def text(at) -> str:
        return " ".join(c.value for c in at.caption)

    at = page("Skills")
    cards = {m.label: m.value for m in at.metric}
    want = {"Postings": f"{int(h['total_postings']):,}",
            "Companies": f"{int(h['total_companies']):,}",
            "Cities": f"{int(h['total_cities']):,}",
            "Median salary": lakhs(h["median_salary"])}
    out.append(("Headline cards", cards == want,
                ", ".join(f"{k} {v}" for k, v in cards.items())))
    banner = " ".join(i.value for i in at.info)
    phrase = (f"{float(h['pct_salary_disclosed']):.0f}% of postings that state pay "
              f"({int(h['postings_with_salary']):,} of {int(h['total_postings']):,})")
    out.append(("Disclosure banner", phrase in banner, phrase))

    top = skills.nlargest(1, "posting_count").iloc[0]
    phrase = f"**{top['skill']}** is asked for in {int(top['posting_count']):,} postings"
    words = text(at)
    out.append(("Skills sentence", phrase in words and f"{top['pct_of_postings']:.1f}%" in words,
                f"{top['skill']}, {int(top['posting_count']):,}, {top['pct_of_postings']:.1f}%"))
    n = int((skills["salary_sample_size"] >= 30).sum())
    phrase = f"({n} of {len(skills)})"
    out.append(("Scatter sentence", phrase in words, f"{n} of {len(skills)} skills drawn"))

    at = page("Locations")
    words = text(at)
    total = int(cities["posting_count"].sum())
    share = cities.nlargest(12, "posting_count")["posting_count"].sum() / total
    phrase = f"The top 12 cities hold {share:.0%} of all {total:,} postings, across {len(cities):,} places"
    out.append(("Locations sentence", phrase in words, phrase))

    at = page("Salary")
    words = text(at)
    first, last = bands.loc[BAND_ORDER[0]], bands.loc[BAND_ORDER[-1]]
    ratio = f"{last['median_salary'] / first['median_salary']:.1f}×"
    ok = (f"from {lakhs(first['median_salary'])} for freshers" in words
          and f"to {lakhs(last['median_salary'])} at 10+ years" in words and ratio in words)
    out.append(("Salary bands sentence", ok,
                f"{lakhs(first['median_salary'])} → {lakhs(last['median_salary'])}, {ratio}"))
    years = load("salary_by_exp_year")
    above = int((years["avg_salary"] > years["median_salary"]).sum())
    phrase = f"The mean is above the median in {above} of {len(years)} years"
    out.append(("Year-by-year sentence", phrase in words, phrase))
    unknown = f"{int(bands.loc['Unknown', 'posting_count']):,} postings with no experience"
    out.append(("Unknown band sentence", unknown in words, unknown))
    return out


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
    ap.add_argument("--no-mongo", action="store_true")
    args = ap.parse_args()
    if args.no_mongo:
        os.environ["JOBS_NO_MONGO"] = "1"
    _quiet_streamlit()
    sys.path.insert(0, str(HERE))
    import store

    print(f"D10 audit · data: {store.source_label()}\n")
    sections = [("The collections agree", collection_checks(store.load)),
                ("The screen agrees", screen_checks(store.load, store.lakhs))]
    passed = total = 0
    for title, rows in sections:
        print(title)
        for name, ok, detail in rows:
            print(f"  {'PASS' if ok else 'FAIL':<5} {name:<52} {detail}")
            passed += ok
            total += 1
        print()
    print(f"{passed} of {total} checks pass.")
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
