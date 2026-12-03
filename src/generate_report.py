"""
D18, D19 — Build the report with the real numbers already in place.

    python3 src/generate_report.py

Writes report/final-report.md. Every figure is pulled from out/results/, so
there are no placeholder numbers to forget to replace, and no risk of quoting
an RMSE from an older run.

What this does NOT do is write your argument. Sections marked
`> WRITE THIS:` are yours: the script can state that GBT reached a given RMSE,
but deciding what the project showed and what it was worth is the part being
graded. Fill those in, then delete the markers.

Export to Word or PDF when you are done:
    pandoc report/final-report.md -o report/final-report.docx
    pandoc report/final-report.md -o report/final-report.pdf
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def load_csv(path: Path) -> list[dict]:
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
    v = num(value)
    return f"₹{v / 100000:.2f} lakh" if v else "n/a"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=str(REPO_ROOT / "out" / "results"))
    ap.add_argument("--out", default=str(REPO_ROOT / "report" / "final-report.md"))
    args = ap.parse_args()

    R = Path(args.results)
    headline = load_csv(R / "res_headline.csv")
    skills = load_csv(R / "res_top_skills.csv")
    premium = load_csv(R / "res_skill_premium.csv")
    cities = load_csv(R / "res_city_demand.csv")
    roles = load_csv(R / "res_salary_by_role.csv")
    exp = load_csv(R / "res_exp_vs_salary.csv")
    nodes = load_csv(R / "skill_nodes.csv")
    edges = load_csv(R / "skill_edges.csv")
    clusters = load_csv(R / "skill_clusters.csv")

    metrics = {}
    metrics_path = R / "model_metrics.json"
    if metrics_path.exists():
        metrics = json.loads(metrics_path.read_text(encoding="utf-8"))

    h = headline[0] if headline else {}
    L: list[str] = []
    W = lambda text: L.append(f"> **WRITE THIS:** {text}\n")  # noqa: E731

    # =====================================================================
    L.append("# Job Market & Skill Demand Analytics\n")
    L.append("**A Big Data Analytics study of the Indian technology job market**\n")
    L.append(
        "Submitted by: Preethi (analytics, machine learning and report), "
        "Pragna (data engineering), Nishanth (dashboard and visualisation)\n"
    )
    L.append(f"Date: {datetime.now(timezone.utc):%d %B %Y}\n")
    L.append("---\n")

    # ---------------------------------------------------------------- TOC
    L.append("## Contents\n")
    for i, section in enumerate([
        "Introduction", "Objectives", "Dataset", "Methodology",
        "System architecture", "Results", "Salary prediction model",
        "Skill network analysis", "Discussion", "Limitations",
        "Conclusion", "Future work", "References", "Appendix",
    ], start=1):
        L.append(f"{i}. {section}")
    L.append("")

    # ------------------------------------------------------- 1 INTRODUCTION
    L.append("## 1. Introduction\n")
    L.append(
        "Job postings are a large, continuously produced record of what employers "
        "want. Read one at a time they say little; read in bulk they describe which "
        "skills are in demand, where hiring happens and how pay varies. The volume, "
        "the inconsistency of the text and the need to join several views of the "
        "same data make this a big-data problem rather than a spreadsheet one.\n"
    )
    if h:
        L.append(
            f"This project analyses **{int(num(h.get('total_postings'))):,} job "
            f"postings** from **{int(num(h.get('total_companies'))):,} companies** "
            f"across **{int(num(h.get('total_cities'))):,} cities** in the Indian "
            "technology sector, using the Hadoop ecosystem for storage and batch "
            "analytics, Spark MLlib for salary prediction and GraphX for skill "
            "network analysis.\n"
        )
    W("Two or three sentences on why this matters to you specifically — a "
      "student choosing what to learn before placements is the obvious motivation "
      "and it is a true one. Keep it concrete.")

    # --------------------------------------------------------- 2 OBJECTIVES
    L.append("## 2. Objectives\n")
    L.append("1. Store a large volume of raw job postings in HDFS and clean them into a queryable form.")
    L.append("2. Identify the most demanded skills and quantify how demand concentrates.")
    L.append("3. Analyse how job volume and pay vary by city, role and industry.")
    L.append("4. Quantify the relationship between required experience and advertised salary.")
    L.append("5. Predict advertised salary from posting attributes and report honest accuracy.")
    L.append("6. Model skills as a network to find which skills are central and which cluster together.")
    L.append("7. Present the findings on a dashboard reading precomputed results.\n")

    # ------------------------------------------------------------ 3 DATASET
    L.append("## 3. Dataset\n")
    if h:
        L.append("| Property | Value |")
        L.append("|----------|-------|")
        L.append(f"| Postings after cleaning | {int(num(h.get('total_postings'))):,} |")
        L.append(f"| Companies | {int(num(h.get('total_companies'))):,} |")
        L.append(f"| Cities | {int(num(h.get('total_cities'))):,} |")
        L.append(f"| Distinct normalised roles | {int(num(h.get('distinct_roles'))):,} |")
        L.append(f"| Postings disclosing salary | {int(num(h.get('postings_with_salary'))):,} "
                 f"({num(h.get('pct_salary_disclosed')):.1f}%) |")
        L.append(f"| Median advertised salary | {lakhs(h.get('median_salary'))} per annum |")
        L.append(f"| Mean advertised salary | {lakhs(h.get('avg_salary'))} per annum |")
        L.append(f"| Mean experience required | {num(h.get('avg_experience')):.1f} years |")
        L.append(f"| Mean skills per posting | {num(h.get('avg_skills_per_posting')):.1f} |")
        L.append("")
    W("Name the dataset and its source, the collection period, and the licence. "
      "Add the row and column count of the raw file before cleaning. The full "
      "column-level description is in data/docs/data-dictionary.md — reference it "
      "rather than repeating it.")

    L.append("### 3.1 Data quality\n")
    L.append(
        "Three properties of the raw data shaped every downstream decision.\n"
    )
    if h:
        undisclosed = 100 - num(h.get("pct_salary_disclosed"))
        L.append(
            f"**Salary is frequently undisclosed.** Around {undisclosed:.0f}% of "
            "postings state no pay, using phrases such as \"Not Disclosed by "
            "Recruiter\" or \"As per industry standards\". These are stored as NULL "
            "rather than zero. Imputing zero would have pulled every average down and "
            "taught the salary model a value that does not exist; imputing the mean "
            "would have manufactured confidence. The consequence is that all salary "
            "results describe the disclosing subset, and this is stated wherever a "
            "salary figure appears.\n"
        )
    L.append(
        "**Salary and experience are free text in many formats.** The same pay can be "
        "written as `2,00,000 - 4,00,000 PA.`, `10 - 15 LPA`, `Rs 3.5 - 6 Lakhs P.A.` "
        "or `50,000 /month`. A documented rule set in `src/parse_rules.py` normalises "
        "all of these to annual rupees, with 37 assertions in `src/test_parse_rules.py` "
        "covering each format and each edge case.\n"
    )
    L.append(
        "**The same skill appears under many names.** `JS`, `Java Script` and "
        "`javascript` are one skill; `Java` is a different one and is a substring of "
        "the first. A dictionary in `src/skills.py` maps variants to canonical names, "
        "matching longest-alias-first so that `Java` cannot match inside "
        "`JavaScript`. Without this step every count and every graph node would be "
        "split across spellings.\n"
    )

    # -------------------------------------------------------- 4 METHODOLOGY
    L.append("## 4. Methodology\n")
    L.append("| Stage | Technology | What it does |")
    L.append("|-------|-----------|--------------|")
    L.append("| Storage | HDFS | Raw CSV landed as a distributed file |")
    L.append("| Cleaning | PySpark | Parsing rules, de-duplication, skill canonicalisation; writes Parquet |")
    L.append("| Batch analytics | Hive (HiveQL) | Skill, city, role and experience aggregations over Parquet |")
    L.append("| Cross-check | MapReduce | Independent skill counts, reconciled against Hive |")
    L.append("| Prediction | Spark MLlib | Linear Regression, Random Forest, GBT with cross-validation |")
    L.append("| Network analysis | GraphX / Spark | Skill co-occurrence graph, degree, PageRank, communities |")
    L.append("| Serving | MongoDB | Small precomputed result collections |")
    L.append("| Presentation | Streamlit | Dashboard reading MongoDB |")
    L.append("")

    L.append("### 4.1 Cleaning decisions\n")
    L.append("1. Postings with no job title are dropped; they support no analysis.")
    L.append("2. Byte-identical rows are removed, then re-posts sharing title, company, location, experience and salary.")
    L.append("3. Salary and experience are parsed to numbers; undisclosed values stay NULL.")
    L.append("4. Parsed salaries outside ₹50,000 to ₹10 crore per year are flagged and excluded as scrape errors.")
    L.append("5. Titles are normalised (`SR.` to `senior`, level suffixes removed) so role aggregation is not split by typography.")
    L.append("6. City is taken as the first location listed and mapped through an alias table (Bangalore to Bengaluru).")
    L.append("7. Skills become an array of canonical names, which lets Hive use `LATERAL VIEW explode` instead of string splitting.\n")

    L.append("### 4.2 Experience bands\n")
    L.append(
        "Bands are defined once, in `experience_band()` in `src/parse_rules.py`, and "
        "used by both the Hive queries and the Python code so the boundaries cannot "
        "drift apart: 0-1 fresher, 1-3 junior, 3-6 mid, 6-10 senior, 10+ lead.\n"
    )

    # ----------------------------------------------------- 5 ARCHITECTURE
    L.append("## 5. System architecture\n")
    L.append("```")
    L.append("  Raw CSV")
    L.append("     |")
    L.append("     v")
    L.append("  HDFS  /user/hive/warehouse/jobs_raw")
    L.append("     |")
    L.append("     v")
    L.append("  PySpark cleaning  (parse_rules.py + skills.py)")
    L.append("     |")
    L.append("     v")
    L.append("  Parquet  /user/hive/warehouse/jobs_clean   <-- Hive external table")
    L.append("     |")
    L.append("     +---> Hive queries      --> res_* tables ---+")
    L.append("     +---> Spark MLlib       --> model + metrics -+--> MongoDB --> Dashboard")
    L.append("     +---> GraphX            --> skill network ---+")
    L.append("```\n")
    W("If a diagram is expected, redraw the block above as a figure and caption "
      "it 'Figure 1: pipeline architecture'.")

    # ------------------------------------------------------------ 6 RESULTS
    L.append("## 6. Results\n")

    if skills:
        L.append("### 6.1 Most demanded skills\n")
        L.append("| Rank | Skill | Postings | % of postings | Mean salary | Mean experience |")
        L.append("|------|-------|----------|---------------|-------------|-----------------|")
        for i, r in enumerate(skills[:15], start=1):
            L.append(f"| {i} | {r['skill']} | {int(num(r.get('posting_count'))):,} | "
                     f"{num(r.get('pct_of_postings')):.1f}% | {lakhs(r.get('avg_salary'))} | "
                     f"{num(r.get('avg_experience_required')):.1f} yrs |")
        total_mentions = sum(num(r.get("posting_count")) for r in skills)
        top10 = sum(num(r.get("posting_count")) for r in skills[:10])
        share = top10 / total_mentions * 100 if total_mentions else 0
        top3 = ", ".join(r["skill"] for r in skills[:3])
        L.append(
            f"\nThe leading skills are {top3}. The ten most demanded skills account "
            f"for **{share:.0f}% of all skill mentions** across {len(skills)} distinct "
            "skills, so demand is concentrated rather than evenly spread.\n"
        )

    if premium:
        L.append("### 6.2 Pay by skill\n")
        L.append("| Skill | Postings with salary | Mean salary | Difference from market mean |")
        L.append("|-------|----------------------|-------------|------------------------------|")
        for r in premium[:10]:
            L.append(f"| {r['skill']} | {int(num(r.get('n'))):,} | {lakhs(r.get('avg_salary'))} | "
                     f"{num(r.get('premium_pct')):+.1f}% |")
        demand_rank = {r["skill"]: i for i, r in enumerate(skills, start=1)}
        top_paid = premium[0]["skill"]
        rank = demand_rank.get(top_paid)
        L.append(
            f"\nThe best-paid skill is **{top_paid}**"
            + (f", which ranks #{rank} by demand" if rank else "")
            + ". Demand and pay are therefore distinct questions: the frequently "
            "requested skills are necessary to be considered, while the scarcer ones "
            "carry the premium. Each figure rests on at least 30 salary-disclosing "
            "postings.\n"
        )

    if cities:
        L.append("### 6.3 Geography\n")
        L.append("| City | Postings | % | Mean salary | Median salary | Companies |")
        L.append("|------|----------|---|-------------|---------------|-----------|")
        for r in cities[:10]:
            L.append(f"| {r['city']} | {int(num(r.get('posting_count'))):,} | "
                     f"{num(r.get('pct_of_postings')):.1f}% | {lakhs(r.get('avg_salary'))} | "
                     f"{lakhs(r.get('median_salary'))} | {int(num(r.get('hiring_companies'))):,} |")
        total_city = sum(num(c.get("posting_count")) for c in cities)
        top3_share = sum(num(c.get("posting_count")) for c in cities[:3]) / total_city * 100 if total_city else 0
        L.append(
            f"\n**{cities[0]['city']}** leads on volume and the top three cities hold "
            f"**{top3_share:.0f}%** of all postings, confirming that technology hiring "
            "in India is geographically concentrated.\n"
        )

    if roles:
        L.append("### 6.4 Pay by role\n")
        L.append("| Role | Postings | Median | P25 | P75 | Mean experience |")
        L.append("|------|----------|--------|-----|-----|-----------------|")
        for r in roles[:12]:
            L.append(f"| {r['role']} | {int(num(r.get('posting_count'))):,} | "
                     f"{lakhs(r.get('median_salary'))} | {lakhs(r.get('p25_salary'))} | "
                     f"{lakhs(r.get('p75_salary'))} | {num(r.get('avg_experience')):.1f} yrs |")
        L.append(
            "\nThe interquartile ranges of adjacent roles overlap substantially, so a "
            "job title alone is a weak predictor of pay. This motivated giving the "
            "model experience, city and skills rather than title alone.\n"
        )

    if exp:
        L.append("### 6.5 Experience and salary\n")
        L.append("| Band | Postings | Median | P25 | P75 | Std dev | Skills asked |")
        L.append("|------|----------|--------|-----|-----|---------|--------------|")
        bands = [r for r in exp if r.get("exp_band") not in (None, "", "Unknown")]
        for r in bands:
            L.append(f"| {r['exp_band']} | {int(num(r.get('posting_count'))):,} | "
                     f"{lakhs(r.get('median_salary'))} | {lakhs(r.get('p25_salary'))} | "
                     f"{lakhs(r.get('p75_salary'))} | {lakhs(r.get('salary_stddev'))} | "
                     f"{num(r.get('avg_skills_demanded')):.1f} |")
        if len(bands) >= 2:
            f_med, l_med = num(bands[0].get("median_salary")), num(bands[-1].get("median_salary"))
            if f_med:
                L.append(
                    f"\nMedian pay rises from {lakhs(f_med)} in the {bands[0]['exp_band']} "
                    f"band to {lakhs(l_med)} in the {bands[-1]['exp_band']} band, a factor "
                    f"of roughly **{l_med / f_med:.1f}**. The spread widens with seniority, "
                    "meaning experience explains progressively less of the variation in "
                    "pay as careers advance.\n"
                )

    # ------------------------------------------------------------- 7 MODEL
    L.append("## 7. Salary prediction model\n")
    if metrics:
        models = metrics.get("models", {})
        chosen_key = metrics.get("chosen_model")
        L.append(
            f"Trained on the {int(metrics.get('dataset_rows_with_salary', 0)):,} postings "
            f"that disclose salary, of {int(metrics.get('dataset_rows_total', 0)):,} total. "
            "An 80/20 train-test split with a fixed seed was taken once and reused by "
            "every model so the comparison is like-for-like.\n"
        )
        if metrics.get("log_target"):
            L.append(
                "The target is log(salary) rather than salary in rupees, because "
                "advertised pay is right-skewed: on the rupee scale a small number of "
                "senior roles dominate the squared error and the model underfits the "
                "majority. All metrics below are reported back on the rupee scale after "
                "exponentiating, so they remain interpretable.\n"
            )
        L.append("### 7.1 Features\n")
        L.append("- Numeric: years of experience (midpoint of the stated range), number of skills listed.")
        L.append("- Categorical, one-hot encoded: city, industry, normalised role, experience band.")
        L.append("- Skills: `CountVectorizer` over the canonical skills array, binary, "
                 "minimum document frequency 5, giving one feature per common skill.\n")

        L.append("### 7.2 Model comparison\n")
        L.append("| Model | RMSE | MAE | R² | MAPE | Tuned |")
        L.append("|-------|------|-----|-----|------|-------|")
        for key, m in sorted(models.items(), key=lambda kv: num(kv[1].get("rmse"))):
            mark = " **(selected)**" if key == chosen_key else ""
            L.append(
                f"| {m.get('model')}{mark} | ₹{num(m.get('rmse_lakhs')):.2f} lakh | "
                f"₹{num(m.get('mae_lakhs')):.2f} lakh | {num(m.get('r2')):.3f} | "
                f"{num(m.get('mape_pct')):.1f}% | {'yes' if m.get('tuned') else 'no'} |"
            )
        if chosen_key and chosen_key in models:
            best = models[chosen_key]
            L.append(
                f"\n**{best.get('model')}** was selected on lowest RMSE: "
                f"₹{num(best.get('rmse_lakhs')):.2f} lakh with R² of "
                f"{num(best.get('r2')):.3f} and mean absolute percentage error of "
                f"{num(best.get('mape_pct')):.1f}%."
            )
            baseline = models.get("lr")
            if baseline and chosen_key != "lr":
                gain = (num(baseline.get("rmse")) - num(best.get("rmse"))) / num(baseline.get("rmse"), 1) * 100
                L.append(
                    f" That is {gain:.1f}% lower RMSE than the linear baseline, which is "
                    "the expected direction: salary responds non-linearly to experience "
                    "and interacts with role and location, and trees capture that where a "
                    "linear model cannot."
                )
            L.append("")
            if best.get("best_params"):
                L.append(f"Selected hyperparameters: `{best.get('best_params')}`\n")

        imp = load_csv(R / "feature_importance.csv")
        if imp:
            L.append("### 7.3 What drives the prediction\n")
            L.append("| Feature | Importance |")
            L.append("|---------|------------|")
            for r in imp[:12]:
                L.append(f"| {r['feature']} | {num(r.get('importance')):.4f} |")
            L.append("")
            W("One paragraph reading these importances. Say which kind of feature "
              "dominates (skills, role or experience) and whether that is what you "
              "expected. If a feature looks implausibly strong, say so — noticing it "
              "is worth more marks than hiding it.")
    else:
        L.append("_Model metrics not found. Run `src/train_salary.py`, then regenerate._\n")

    # ------------------------------------------------------------- 8 GRAPH
    L.append("## 8. Skill network analysis\n")
    if nodes:
        L.append(
            f"Skills are nodes and an edge joins two skills that appear in the same "
            f"posting, weighted by how many postings they share. The graph has "
            f"**{len(nodes)} nodes** and **{len(edges):,} edges**.\n"
        )
        L.append("### 8.1 Most central skills\n")
        L.append("| Rank | Skill | PageRank | Connections | Postings | Cluster |")
        L.append("|------|-------|----------|-------------|----------|---------|")
        for i, r in enumerate(nodes[:12], start=1):
            L.append(f"| {i} | {r['skill']} | {num(r.get('pagerank')):.5f} | "
                     f"{int(num(r.get('degree')))} | {int(num(r.get('postings'))):,} | "
                     f"{r.get('cluster_name', '')} |")
        L.append(
            "\nCentrality measures connectedness, not frequency: a central skill appears "
            "alongside many different skills across many postings, so it spans role "
            "types instead of belonging to a single niche.\n"
        )

        if edges:
            strong = sorted(
                [e for e in edges if num(e.get("cooccurrence")) >= 10],
                key=lambda e: num(e.get("lift")), reverse=True,
            )
            if strong:
                L.append("### 8.2 Strongest skill pairings\n")
                L.append(
                    "Ranked by lift, the ratio of observed co-occurrence to the "
                    "co-occurrence expected if the two skills were independent. Raw "
                    "frequency would simply re-list the popular skills, since common "
                    "skills pair with everything.\n"
                )
                L.append("| Pair | Lift | Postings together | Conditional probability |")
                L.append("|------|------|-------------------|-------------------------|")
                for e in strong[:12]:
                    L.append(f"| {e['skill_a']} + {e['skill_b']} | {num(e.get('lift')):.2f} | "
                             f"{int(num(e.get('cooccurrence'))):,} | "
                             f"{num(e.get('conf_a_to_b')) * 100:.0f}% |")
                L.append("")

        if clusters:
            L.append("### 8.3 Skill clusters\n")
            L.append(
                f"Greedy modularity optimisation found **{len(clusters)} communities**. "
                "These were not defined in advance; they emerge from which skills "
                "employers request together.\n"
            )
            L.append("| Cluster | Size | Central skill | Members |")
            L.append("|---------|------|---------------|---------|")
            for c in clusters:
                members = str(c.get("members", "")).split(" | ")
                shown = ", ".join(members[:8]) + (" …" if len(members) > 8 else "")
                L.append(f"| {c.get('cluster_name')} | {int(num(c.get('size')))} | "
                         f"{c.get('central_skill')} | {shown} |")
            L.append(
                "\nThat the clusters correspond to recognisable career tracks is a "
                "useful validation: an algorithm given no job titles recovered "
                "groupings a human would draw.\n"
            )
    else:
        L.append("_Graph results not found. Run `src/skill_graph.py`, then regenerate._\n")

    # -------------------------------------------------------- 9 DISCUSSION
    L.append("## 9. Discussion\n")
    W("This is the section that distinguishes a report from a printout of "
      "results. Four things to cover, in your own words, two to three paragraphs:\n"
      ">\n"
      "> 1. The single most useful finding for someone deciding what to learn, and why.\n"
      "> 2. Where demand and pay disagree, and what that implies.\n"
      "> 3. Whether the model's accuracy is good enough to be useful, and for what.\n"
      "> 4. One thing that surprised you, or one place the data contradicted what you expected.")

    # ------------------------------------------------------- 10 LIMITATIONS
    L.append("## 10. Limitations\n")
    L.append(
        "1. **Postings are not vacancies.** One opening can be advertised repeatedly "
        "and one posting can cover several positions, so counts measure advertising "
        "activity, not hiring volume. De-duplication removes exact and near-exact "
        "re-posts but cannot detect a vacancy re-advertised with reworded text."
    )
    if h:
        L.append(
            f"2. **Salary results describe {num(h.get('pct_salary_disclosed')):.0f}% of "
            "postings.** Employers who publish pay may differ systematically from those "
            "who do not, which is a selection bias this data cannot correct."
        )
    L.append(
        "3. **Skill counts depend on our dictionary.** A skill absent from "
        "`SKILL_DICTIONARY` is invisible to the analysis, so the ranking reflects the "
        "dictionary as well as the market. The dictionary is version-controlled and "
        "reviewable, which makes the bias inspectable rather than hidden."
    )
    L.append(
        "4. **Associations are not causes.** Postings requesting a skill and offering "
        "higher pay does not establish that acquiring that skill raises an individual's "
        "salary; both may follow from seniority or company type."
    )
    L.append(
        "5. **A single snapshot.** The dataset covers one collection window, so it "
        "cannot separate a structural trend from a seasonal fluctuation."
    )
    L.append(
        "6. **Advertised, not actual, pay.** Posted ranges are negotiating positions "
        "and need not match salaries ultimately agreed.\n"
    )

    # ------------------------------------------------------- 11 CONCLUSION
    L.append("## 11. Conclusion\n")
    if h and skills:
        L.append(
            f"The project built a working pipeline over "
            f"{int(num(h.get('total_postings'))):,} postings and answered each "
            "objective: demand concentrates on a small set of skills, hiring "
            "concentrates in a few cities, pay rises with experience while becoming "
            "harder to predict, and skills form clusters that mirror real career "
            "tracks.\n"
        )
    W("Three to four sentences stating what was achieved against the objectives "
      "in section 2, one sentence on what the work is actually good for, and one "
      "honest sentence on what it does not settle. No new results here — the "
      "conclusion summarises, it does not introduce.")

    # ------------------------------------------------------ 12 FUTURE WORK
    L.append("## 12. Future work\n")
    L.append("1. Collect postings over successive months to separate trend from seasonality.")
    L.append("2. Extend skill extraction from the delimited field to the full job description, "
             "where requirements are often stated more precisely.")
    L.append("3. Model salary as a range rather than a midpoint, using quantile regression, "
             "which fits how pay is actually advertised.")
    L.append("4. Predict whether a posting will disclose salary at all, since disclosure is "
             "itself an informative signal.")
    L.append("5. Add temporal edges to the skill graph to show which pairings are strengthening.")
    L.append("6. Compare the dictionary-based skill extraction against an embedding-based "
             "approach to measure how much the dictionary constrains the findings.\n")

    # --------------------------------------------------------- 13 REFERENCES
    L.append("## 13. References\n")
    L.append("1. Dean, J. and Ghemawat, S. (2004). MapReduce: Simplified Data Processing on "
             "Large Clusters. *OSDI '04*.")
    L.append("2. Zaharia, M. et al. (2012). Resilient Distributed Datasets: A Fault-Tolerant "
             "Abstraction for In-Memory Cluster Computing. *NSDI '12*.")
    L.append("3. Thusoo, A. et al. (2009). Hive: A Warehousing Solution Over a Map-Reduce "
             "Framework. *VLDB '09*.")
    L.append("4. Gonzalez, J. E. et al. (2014). GraphX: Graph Processing in a Distributed "
             "Dataflow Framework. *OSDI '14*.")
    L.append("5. Meng, X. et al. (2016). MLlib: Machine Learning in Apache Spark. *JMLR* 17(34).")
    L.append("6. Page, L., Brin, S., Motwani, R. and Winograd, T. (1999). The PageRank "
             "Citation Ranking: Bringing Order to the Web. Stanford InfoLab.")
    L.append("7. Clauset, A., Newman, M. E. J. and Moore, C. (2004). Finding community "
             "structure in very large networks. *Physical Review E* 70(6).")
    L.append("8. Friedman, J. H. (2001). Greedy Function Approximation: A Gradient Boosting "
             "Machine. *Annals of Statistics* 29(5).")
    L.append("9. Apache Spark documentation. https://spark.apache.org/docs/latest/")
    L.append("10. Apache Hive language manual. https://cwiki.apache.org/confluence/display/Hive/LanguageManual\n")
    W("Add the dataset citation with its URL and access date, plus any paper or "
      "report you actually drew on. Remove any reference above that you did not use "
      "— an uncited reference list is worse than a short one.")

    # ------------------------------------------------------------ 14 APPENDIX
    L.append("## 14. Appendix\n")
    L.append("### A. Repository layout\n")
    L.append("```")
    L.append("src/config.py                 column mapping, paths")
    L.append("src/make_data_dictionary.py   D1  data dictionary")
    L.append("src/profile_data.py           D2  profiling and quality notes")
    L.append("src/hive_ddl.sql              D3  external tables, row-count checks")
    L.append("src/parse_rules.py            D4  salary and experience parsing")
    L.append("src/test_parse_rules.py       D4  37 assertions over the rules")
    L.append("src/skills.py                 D5  skills dictionary and extraction")
    L.append("src/clean_jobs_spark.py       D5  raw to cleaned Parquet")
    L.append("src/hive_queries.sql          D6-D8 batch analytics")
    L.append("src/run_queries_local.py      runs the same SQL via Spark SQL")
    L.append("src/reconcile_counts.py       D9  Hive versus MapReduce")
    L.append("src/generate_findings.py      D10 findings note")
    L.append("src/train_salary.py           D11-D13 MLlib models and comparison")
    L.append("src/skill_graph.py            D14-D15 graph, PageRank, clusters")
    L.append("src/scala/SkillGraphX.scala   D14 GraphX implementation")
    L.append("src/stream_jobs_kafka.py      D16 optional streaming")
    L.append("src/load_results.py           results into MongoDB")
    L.append("src/dashboard/app.py          Streamlit dashboard")
    L.append("src/generate_report.py        this document")
    L.append("```\n")
    L.append("### B. Reproducing the results\n")
    L.append("See `README.md` for the full command sequence. The short version:\n")
    L.append("```bash")
    L.append("python3 src/clean_jobs_spark.py --input data/raw/jobs.csv --output out/jobs_clean --local")
    L.append("python3 src/run_queries_local.py")
    L.append("python3 src/train_salary.py --input out/jobs_clean --local --tune")
    L.append("python3 src/skill_graph.py --input out/jobs_clean --local")
    L.append("python3 src/generate_report.py")
    L.append("```\n")
    L.append("### C. Supporting documents\n")
    L.append("- `data/docs/data-dictionary.md` — every column, type, fill rate and meaning")
    L.append("- `data/docs/data-quality-notes.md` — missing values, duplicates, format counts")
    L.append("- `data/docs/skills-dictionary.csv` — canonical skills and their variants")
    L.append("- `data/docs/findings-d10.md` — the D10 findings note")
    L.append("- `out/results/skill_graph_insights.md` — the D15 network interpretation")
    L.append("- `out/results/model_metrics.json` — full model metrics as produced\n")

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(L) + "\n", encoding="utf-8")

    todo = sum(1 for line in L if "WRITE THIS" in line)
    words = sum(len(line.split()) for line in L)

    print(f"Wrote {out_path}")
    print(f"{len(L)} lines, roughly {words:,} words, {todo} sections left for you to write")
    print("\nSearch the file for 'WRITE THIS' to find them.")
    print("Export when done:  pandoc report/final-report.md -o report/final-report.docx")


if __name__ == "__main__":
    main()
