"""
Job Market & Skill Demand Analytics — dashboard.

Reads the small result collections from MongoDB, and falls back to the CSVs in
out/results/ when MongoDB is not reachable. That fallback is deliberate: if
Mongo is down five minutes before the demo, the dashboard still works.

    streamlit run src/dashboard/app.py
    streamlit run src/dashboard/app.py -- --results out/results

No Hive or Spark query runs here. Everything on screen was precomputed by the
batch jobs, which is why the pages load instantly.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parents[2]
RESULTS_DIR = REPO_ROOT / "out" / "results"
MONGO_URI = "mongodb://localhost:27017"
MONGO_DB = "jobmarket"

st.set_page_config(
    page_title="Job Market & Skill Demand Analytics",
    page_icon="\U0001F4CA",
    layout="wide",
)


# ---------------------------------------------------------------------------
# Data access: Mongo first, CSV second. Cached so switching tabs is instant.
# ---------------------------------------------------------------------------

@st.cache_resource(show_spinner=False)
def mongo_db():
    try:
        from pymongo import MongoClient

        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=1500)
        client.admin.command("ping")
        return client[MONGO_DB]
    except Exception:
        return None


@st.cache_data(ttl=300, show_spinner=False)
def load(collection: str) -> pd.DataFrame:
    """One collection as a DataFrame, from Mongo or from the matching CSV."""
    db = mongo_db()
    if db is not None:
        try:
            rows = list(db[collection].find({}, {"_id": 0, "_loaded_at": 0}))
            if rows:
                return pd.DataFrame(rows)
        except Exception:
            pass

    for name in (f"res_{collection}.csv", f"{collection}.csv"):
        path = RESULTS_DIR / name
        if path.exists():
            return pd.read_csv(path)
    return pd.DataFrame()


def source_label() -> str:
    return "MongoDB" if mongo_db() is not None else f"CSV files in {RESULTS_DIR.name}/"


def lakhs(value) -> str:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return "n/a"
    if pd.isna(v) or v == 0:
        return "n/a"
    return f"₹{v / 100000:.1f}L"


# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------

st.title("Job Market & Skill Demand Analytics")
st.caption(
    f"Big Data Analytics project · Hadoop · Hive · Spark MLlib · GraphX  |  "
    f"reading from {source_label()}"
)

headline = load("headline")
if headline.empty:
    st.error(
        "No results found. Run the pipeline first:\n\n"
        "```\n"
        "python3 src/clean_jobs_spark.py --input data/raw/jobs.csv "
        "--output out/jobs_clean --local\n"
        "python3 src/run_queries_local.py\n"
        "python3 src/skill_graph.py --input out/jobs_clean --local\n"
        "```"
    )
    st.stop()

h = headline.iloc[0]

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Postings", f"{int(h.get('total_postings', 0)):,}")
c2.metric("Companies", f"{int(h.get('total_companies', 0)):,}")
c3.metric("Cities", f"{int(h.get('total_cities', 0)):,}")
c4.metric("Median salary", lakhs(h.get("median_salary")))
c5.metric("Salary disclosed", f"{float(h.get('pct_salary_disclosed', 0)):.0f}%")

st.info(
    f"Salary figures throughout describe the "
    f"{float(h.get('pct_salary_disclosed', 0)):.0f}% of postings that state pay. "
    "Undisclosed pay is treated as missing, never as zero.",
    icon="ℹ️",
)

tabs = st.tabs([
    "Skills in demand",
    "Locations & roles",
    "Experience & salary",
    "Skill network",
    "Salary model",
])


# ---------------------------------------------------------------------------
# Tab 1 — skills
# ---------------------------------------------------------------------------
with tabs[0]:
    skills = load("top_skills")
    if skills.empty:
        st.warning("No skill results. Run the D6 query.")
    else:
        left, right = st.columns([3, 2])

        with left:
            st.subheader("Most demanded skills")
            top_n = st.slider("Skills to show", 5, 40, 15, key="skill_n")
            chart_data = skills.nlargest(top_n, "posting_count").set_index("skill")
            st.bar_chart(chart_data["posting_count"], height=max(300, top_n * 22))

        with right:
            st.subheader("Highest paying skills")
            premium = load("skill_premium")
            if not premium.empty:
                st.caption("Minimum 30 salary-disclosing postings per skill.")
                st.dataframe(
                    premium.nlargest(15, "avg_salary")[
                        ["skill", "n", "avg_salary", "premium_pct"]
                    ].assign(avg_salary=lambda d: d["avg_salary"].map(lakhs)).rename(
                        columns={"n": "postings", "avg_salary": "avg salary",
                                 "premium_pct": "vs market %"}
                    ),
                    hide_index=True,
                    use_container_width=True,
                )

        st.subheader("Demand against pay")
        st.caption(
            "Bottom-right skills are common but ordinary paying; top-left are "
            "scarce and well paid. The gap between the two is the interesting part."
        )
        scatter = skills.dropna(subset=["avg_salary"]).copy()
        if not scatter.empty:
            st.scatter_chart(
                scatter, x="posting_count", y="avg_salary", color="skill",
                height=420,
            )

        with st.expander("Full skill table"):
            st.dataframe(skills, hide_index=True, use_container_width=True)


# ---------------------------------------------------------------------------
# Tab 2 — locations and roles
# ---------------------------------------------------------------------------
with tabs[1]:
    cities = load("city_demand")
    roles = load("salary_by_role")

    if not cities.empty:
        st.subheader("Postings by city")
        a, b = st.columns(2)
        with a:
            st.bar_chart(cities.nlargest(12, "posting_count").set_index("city")["posting_count"])
        with b:
            if "median_salary" in cities:
                st.bar_chart(
                    cities.nlargest(12, "posting_count").set_index("city")["median_salary"],
                    color="#4c9f70",
                )
                st.caption("Median salary by city, same ordering as the left chart.")

        st.dataframe(
            cities.assign(
                avg_salary=lambda d: d["avg_salary"].map(lakhs),
                median_salary=lambda d: d["median_salary"].map(lakhs),
            ),
            hide_index=True, use_container_width=True,
        )

    if not roles.empty:
        st.subheader("Salary by role")
        st.caption("Roles with at least 20 postings, titles normalised.")
        display = roles.copy()
        for col in ("avg_salary", "median_salary", "p25_salary", "p75_salary"):
            if col in display:
                display[col] = display[col].map(lakhs)
        st.dataframe(display, hide_index=True, use_container_width=True)

        if "median_salary" in roles:
            st.bar_chart(roles.nlargest(15, "median_salary").set_index("role")["median_salary"])

    industry = load("industry_demand")
    if not industry.empty:
        with st.expander("By industry"):
            st.dataframe(
                industry.assign(avg_salary=lambda d: d["avg_salary"].map(lakhs)),
                hide_index=True, use_container_width=True,
            )


# ---------------------------------------------------------------------------
# Tab 3 — experience
# ---------------------------------------------------------------------------
with tabs[2]:
    exp = load("exp_vs_salary")
    by_year = load("salary_by_exp_year")

    if not exp.empty:
        st.subheader("Salary by experience band")
        order = ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)",
                 "6-10 (Senior)", "10+ (Lead/Principal)"]
        banded = exp[exp["exp_band"].isin(order)].copy()
        if not banded.empty:
            banded["exp_band"] = pd.Categorical(banded["exp_band"], categories=order, ordered=True)
            banded = banded.sort_values("exp_band")
            st.bar_chart(banded.set_index("exp_band")["median_salary"])
            st.caption(
                "Median pay per band. The P25-P75 spread in the table below widens "
                "with seniority: experience explains less at the top."
            )
            show = banded.copy()
            for col in ("avg_salary", "median_salary", "p25_salary", "p75_salary", "salary_stddev"):
                if col in show:
                    show[col] = show[col].map(lakhs)
            st.dataframe(show, hide_index=True, use_container_width=True)

    if not by_year.empty:
        st.subheader("Year by year")
        st.line_chart(by_year.set_index("years_experience")[["median_salary", "avg_salary"]])
        st.caption("Only years with at least 10 postings are plotted.")


# ---------------------------------------------------------------------------
# Tab 4 — skill network
# ---------------------------------------------------------------------------
with tabs[3]:
    nodes = load("skill_nodes")
    edges = load("skill_edges")
    clusters = load("skill_clusters")

    if nodes.empty:
        st.warning("No graph results. Run: python3 src/skill_graph.py --input out/jobs_clean --local")
    else:
        st.subheader("Most central skills (PageRank)")
        st.caption(
            "Central means well connected across many postings and many other "
            "skills, which is different from simply being common."
        )
        a, b = st.columns([2, 3])
        with a:
            st.bar_chart(nodes.nlargest(15, "pagerank").set_index("skill")["pagerank"])
        with b:
            cols = [c for c in ["skill", "pagerank", "degree", "postings", "cluster_name"]
                    if c in nodes]
            st.dataframe(nodes.nlargest(20, "pagerank")[cols], hide_index=True,
                         use_container_width=True)

        if not clusters.empty:
            st.subheader("Skill clusters")
            st.caption(
                "Communities found by modularity on the co-occurrence graph. These "
                "emerged from the data; nobody assigned the categories."
            )
            for _, row in clusters.iterrows():
                with st.expander(f"{row['cluster_name']} — {int(row['size'])} skills"):
                    st.write(", ".join(str(row["members"]).split(" | ")))

        if not edges.empty and "lift" in edges:
            st.subheader("Strongest skill pairings")
            st.caption(
                "Ranked by lift: how much more often two skills appear together "
                "than their individual popularity predicts."
            )
            min_pairs = st.slider("Minimum postings together", 1, 100, 10, key="lift_min")
            strong = edges[edges["cooccurrence"] >= min_pairs].nlargest(20, "lift")
            if not strong.empty:
                strong = strong.assign(pair=strong["skill_a"] + " + " + strong["skill_b"])
                st.dataframe(
                    strong[["pair", "cooccurrence", "lift", "conf_a_to_b"]].rename(
                        columns={"cooccurrence": "postings together",
                                 "conf_a_to_b": "A implies B"}
                    ),
                    hide_index=True, use_container_width=True,
                )


# ---------------------------------------------------------------------------
# Tab 5 — model
# ---------------------------------------------------------------------------
with tabs[4]:
    metrics = load("model_metrics")
    run = load("model_run")

    if metrics.empty:
        st.warning(
            "No model results. Run:\n\n"
            "`python3 src/train_salary.py --input out/jobs_clean --local`"
        )
    else:
        st.subheader("Model comparison")
        cols = [c for c in ["model", "rmse_lakhs", "mae_lakhs", "r2", "mape_pct",
                            "tuned", "chosen"] if c in metrics]
        table = metrics[cols].sort_values("rmse_lakhs") if "rmse_lakhs" in metrics else metrics
        st.dataframe(
            table.rename(columns={
                "rmse_lakhs": "RMSE (lakhs)", "mae_lakhs": "MAE (lakhs)",
                "r2": "R²", "mape_pct": "MAPE %",
            }),
            hide_index=True, use_container_width=True,
        )

        chosen = metrics[metrics.get("chosen", False) == True] if "chosen" in metrics else metrics
        if not chosen.empty:
            row = chosen.iloc[0]
            m1, m2, m3 = st.columns(3)
            m1.metric("Chosen model", str(row.get("model", "")).split("(")[0].strip())
            m2.metric("RMSE", f"₹{row.get('rmse_lakhs', 0):.2f}L")
            m3.metric("R²", f"{row.get('r2', 0):.3f}")

        if not run.empty:
            r = run.iloc[0]
            st.caption(
                f"Trained on {int(r.get('dataset_rows_with_salary', 0)):,} "
                f"salary-disclosing postings of {int(r.get('dataset_rows_total', 0)):,} total. "
                f"Log-transformed target: {r.get('log_target')}. Tuned: {r.get('tuned')}."
            )

        importance = load("feature_importance")
        if not importance.empty:
            st.subheader("What drives the prediction")
            st.bar_chart(importance.nlargest(15, "importance").set_index("feature")["importance"])
            st.caption(
                "Feature importances from the tree model. Skill features are "
                "prefixed `skill:`; the rest are city, role, industry and experience."
            )

        st.warning(
            "The model predicts advertised pay for postings that disclose it. It is "
            "not a salary recommendation and it cannot speak for the majority of "
            "postings that stay silent on pay.",
            icon="⚠️",
        )

st.divider()
st.caption(
    "Pipeline: HDFS → Spark cleaning → Hive analytics → MLlib salary model "
    "→ GraphX skill network → MongoDB → this dashboard."
)
