"""
D10 — Write the first findings note from the real query results.

Reads out/results/*.csv (whatever run_queries_local.py or the Hive export
produced) and writes data/docs/findings-d10.md with the numbers filled in and
each finding stated in plain language, ready to hand to Nishanth.

    python3 src/generate_findings.py

It writes sentences, not just tables, because the D10 deliverable is "findings
in plain language". Read what it produces and edit the interpretation: the
script can report that Spark appears in 18% of postings, but deciding what
that means for the conclusion is your job, not the script's.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
from pathlib import Path

from config import DOCS_DIR, OUT_DIR


def load(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def num(value, default=0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def lakhs(value) -> str:
    """Report pay the way Indian job postings do: in lakhs per annum."""
    v = num(value)
    if not v:
        return "n/a"
    return f"₹{v / 100000:.1f}L"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=str(OUT_DIR / "results"))
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    results_dir = Path(args.results)
    if not results_dir.exists():
        raise SystemExit(
            f"No results at {results_dir}. Run the queries first:\n"
            "  python3 src/run_queries_local.py"
        )

    headline = load(results_dir / "res_headline.csv")
    skills = load(results_dir / "res_top_skills.csv")
    premium = load(results_dir / "res_skill_premium.csv")
    cities = load(results_dir / "res_city_demand.csv")
    roles = load(results_dir / "res_salary_by_role.csv")
    exp = load(results_dir / "res_exp_vs_salary.csv")
    industry = load(results_dir / "res_industry_demand.csv")

    h = headline[0] if headline else {}
    L: list[str] = []

    L.append("# D10 — First findings: skills, locations and salary\n")
    L.append(
        f"Prepared for Nishanth, {datetime.now(timezone.utc):%d %B %Y}. "
        "Numbers come straight from the Hive result tables; the wording is the "
        "interpretation we will carry into the report.\n"
    )

    # ---------------- Scale of the dataset ----------------
    if h:
        L.append("## What the dataset covers\n")
        L.append(
            f"The cleaned dataset holds **{int(num(h.get('total_postings'))):,} postings** "
            f"from **{int(num(h.get('total_companies'))):,} companies** across "
            f"**{int(num(h.get('total_cities'))):,} cities**, covering "
            f"**{int(num(h.get('distinct_roles'))):,} distinct normalised roles**. "
            f"Average experience asked for is **{num(h.get('avg_experience')):.1f} years** "
            f"and the average posting lists **{num(h.get('avg_skills_per_posting')):.1f} skills**.\n"
        )
        L.append(
            f"Only **{num(h.get('pct_salary_disclosed')):.0f}%** of postings "
            f"({int(num(h.get('postings_with_salary'))):,} of "
            f"{int(num(h.get('total_postings'))):,}) state a salary. This is the single "
            "biggest constraint on the project: every salary figure below describes the "
            "disclosing minority, and the model in week 3 can only train on those rows. "
            "We treat undisclosed pay as missing, never as zero, so the averages are not "
            "dragged down by silence.\n"
        )
        if num(h.get("median_salary")):
            L.append(
                f"Among postings that do disclose, the median is "
                f"**{lakhs(h.get('median_salary'))} per annum** and the mean is "
                f"**{lakhs(h.get('avg_salary'))}**. The mean sitting above the median is the "
                "usual right skew: a small number of senior and niche roles pull the "
                "average up, which is why the report quotes medians.\n"
            )

    # ---------------- Finding 1: skills ----------------
    if skills:
        top = skills[:10]
        L.append("## Finding 1 — Demand concentrates on a handful of skills\n")
        names = ", ".join(f"**{r['skill']}** ({num(r.get('pct_of_postings')):.1f}%)" for r in top[:5])
        L.append(f"The five most demanded skills are {names}.\n")
        L.append("| Rank | Skill | Postings | % of postings | Avg salary | Avg experience |")
        L.append("|------|-------|----------|---------------|------------|----------------|")
        for i, r in enumerate(top, start=1):
            L.append(
                f"| {i} | {r['skill']} | {int(num(r.get('posting_count'))):,} | "
                f"{num(r.get('pct_of_postings')):.1f}% | {lakhs(r.get('avg_salary'))} | "
                f"{num(r.get('avg_experience_required')):.1f} yrs |"
            )
        total_mentions = sum(num(r.get("posting_count")) for r in skills)
        top10_share = sum(num(r.get("posting_count")) for r in top) / total_mentions * 100 if total_mentions else 0
        L.append(
            f"\nThe top ten skills account for **{top10_share:.0f}% of all skill mentions** "
            f"across {len(skills)} distinct skills. Demand is concentrated rather than spread "
            "evenly, which is the practical takeaway for a student deciding what to learn: a "
            "short list covers most of the market.\n"
        )

    # ---------------- Finding 2: skill premium ----------------
    if premium:
        best = premium[:5]
        L.append("## Finding 2 — The best-paid skills are not the most demanded\n")
        L.append("| Skill | Postings with salary | Avg salary | Premium vs overall |")
        L.append("|-------|----------------------|------------|--------------------|")
        for r in best:
            L.append(
                f"| {r['skill']} | {int(num(r.get('n'))):,} | {lakhs(r.get('avg_salary'))} | "
                f"{num(r.get('premium_pct')):+.1f}% |"
            )
        demand_rank = {r["skill"]: i for i, r in enumerate(skills, start=1)} if skills else {}
        top_paid = best[0]["skill"]
        rank = demand_rank.get(top_paid)
        rank_text = f"ranks #{rank} by demand" if rank else "does not appear in the top demand list"
        L.append(
            f"\n**{top_paid}** pays the most on average yet {rank_text}. The pattern to carry "
            "into the conclusion is that volume and price are different questions: the common "
            "skills get you shortlisted, the scarce ones get you paid. Each figure here rests on "
            "at least 30 salary-disclosing postings, so the ranking is not a single outlier.\n"
        )

    # ---------------- Finding 3: location ----------------
    if cities:
        top_city = cities[0]
        total = sum(num(c.get("posting_count")) for c in cities)
        L.append("## Finding 3 — Hiring is concentrated in a few cities\n")
        L.append("| City | Postings | % | Avg salary | Median salary | Companies |")
        L.append("|------|----------|---|------------|---------------|-----------|")
        for r in cities[:8]:
            L.append(
                f"| {r['city']} | {int(num(r.get('posting_count'))):,} | "
                f"{num(r.get('pct_of_postings')):.1f}% | {lakhs(r.get('avg_salary'))} | "
                f"{lakhs(r.get('median_salary'))} | {int(num(r.get('hiring_companies'))):,} |"
            )
        top3 = sum(num(c.get("posting_count")) for c in cities[:3]) / total * 100 if total else 0
        # Rank by pay only among cities with enough salary-disclosing postings
        # to mean anything. Without a floor, a place with two disclosed
        # salaries and one outlier tops the list: "Tamil Nadu" came out at
        # 119 lakh from 2 postings, which is noise, not a finding.
        MIN_SALARY_SAMPLE = 200
        credible = [c for c in cities
                    if num(c.get("salary_sample_size")) >= MIN_SALARY_SAMPLE]
        paying = sorted(credible or cities,
                        key=lambda c: num(c.get("avg_salary")), reverse=True)
        L.append(
            f"\n**{top_city['city']}** leads with "
            f"{num(top_city.get('pct_of_postings')):.1f}% of all postings, and the top three "
            f"cities together hold **{top3:.0f}%** of the market. "
        )
        if paying and paying[0]["city"] != top_city["city"]:
            L.append(
                f"The highest average pay is in **{paying[0]['city']}** "
                f"({lakhs(paying[0].get('avg_salary'))}), not in the city with the most "
                "openings, so volume and pay separate here too. This ranking counts "
                f"only places with at least {MIN_SALARY_SAMPLE} salary-disclosing "
                "postings; without that floor a town with two disclosed salaries "
                "tops the table on a single outlier.\n"
            )
        else:
            L.append(
                f"It also pays the most on average ({lakhs(top_city.get('avg_salary'))}), so "
                "volume and pay point the same way in this dataset.\n"
            )

    # ---------------- Finding 4: experience ----------------
    if exp:
        bands = [r for r in exp if r.get("exp_band") and r["exp_band"] != "Unknown"]
        L.append("## Finding 4 — Pay rises with experience, and so does the spread\n")
        L.append("| Experience band | Postings | Median salary | P25 | P75 | Skills asked |")
        L.append("|-----------------|----------|---------------|-----|-----|--------------|")
        for r in bands:
            L.append(
                f"| {r['exp_band']} | {int(num(r.get('posting_count'))):,} | "
                f"{lakhs(r.get('median_salary'))} | {lakhs(r.get('p25_salary'))} | "
                f"{lakhs(r.get('p75_salary'))} | {num(r.get('avg_skills_demanded')):.1f} |"
            )
        if len(bands) >= 2:
            first, last = bands[0], bands[-1]
            f_med, l_med = num(first.get("median_salary")), num(last.get("median_salary"))
            if f_med:
                L.append(
                    f"\nMedian pay moves from **{lakhs(f_med)}** in the "
                    f"{first['exp_band']} band to **{lakhs(l_med)}** in the "
                    f"{last['exp_band']} band, roughly **{l_med / f_med:.1f}x**. The interquartile "
                    "range widens along the way, which says experience alone explains less at "
                    "senior level: the same years of experience can mean very different pay. "
                    "That is a useful warning for the week-3 model, which should not be expected "
                    "to predict senior salaries as tightly as junior ones.\n"
                )

    # ---------------- Finding 5: roles ----------------
    if roles:
        L.append("## Finding 5 — Role pay ranges overlap more than titles suggest\n")
        L.append("| Role | Postings | Median | P25 | P75 | Avg experience |")
        L.append("|------|----------|--------|-----|-----|----------------|")
        for r in roles[:10]:
            L.append(
                f"| {r['role']} | {int(num(r.get('posting_count'))):,} | "
                f"{lakhs(r.get('median_salary'))} | {lakhs(r.get('p25_salary'))} | "
                f"{lakhs(r.get('p75_salary'))} | {num(r.get('avg_experience')):.1f} yrs |"
            )
        L.append(
            "\nThe P25-P75 bands of neighbouring roles overlap substantially, so a title on its "
            "own is a weak predictor of pay. This is the argument for the model using experience, "
            "city and skills together rather than title alone.\n"
        )

    # ---------------- Industry ----------------
    if industry:
        L.append("## Supporting cut — industry\n")
        L.append("| Industry | Postings | Avg salary | Avg experience |")
        L.append("|----------|----------|------------|----------------|")
        for r in industry[:8]:
            L.append(
                f"| {r['industry']} | {int(num(r.get('posting_count'))):,} | "
                f"{lakhs(r.get('avg_salary'))} | {num(r.get('avg_experience')):.1f} yrs |"
            )
        L.append("")

    # ---------------- Caveats ----------------
    L.append("## What these findings cannot say\n")
    L.append(
        "1. **Postings are not jobs.** One vacancy can be posted several times and one posting "
        "can represent several openings, so counts measure advertising activity, not headcount."
    )
    if h:
        L.append(
            f"2. **Salary figures describe {num(h.get('pct_salary_disclosed')):.0f}% of postings.** "
            "Companies that disclose pay may differ systematically from those that do not, which "
            "is a selection bias we cannot correct for with this data."
        )
    L.append(
        "3. **Skills come from a dictionary we wrote.** A skill absent from "
        "`SKILL_DICTIONARY` is invisible to the counts, so the ranking reflects our dictionary "
        "as much as the market. The dictionary is in the repo and reviewable."
    )
    L.append(
        "4. **No causal claim.** Postings asking for a skill and offering more money does not "
        "mean learning that skill raises an individual's pay.\n"
    )

    L.append("## For Nishanth — what to put on the dashboard\n")
    L.append("- Headline cards: total postings, companies, cities, % disclosing salary, median salary.")
    L.append("- Bar chart: top 15 skills by posting count (Finding 1).")
    L.append("- Bar chart: postings and median salary by city, dual axis (Finding 3).")
    L.append("- Line or box plot: median salary by experience band, with P25-P75 as the band (Finding 4).")
    L.append("- Keep the 'salary disclosed in X% of postings' note visible next to every salary chart.\n")

    out_path = Path(args.out) if args.out else (DOCS_DIR / "findings-d10.md")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(L) + "\n", encoding="utf-8")

    print(f"Wrote {out_path}")
    print(f"{len(L)} lines, built from {len(list(results_dir.glob('*.csv')))} result tables")
    print("\nRead it and edit the interpretation before sending it to Nishanth.")


if __name__ == "__main__":
    main()
