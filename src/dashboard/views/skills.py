"""View 1: Skills. Which skills do employers ask for, and which of them pay?"""

from __future__ import annotations

import streamlit as st

import charts
from store import lakhs, load
from views.common import missing

TITLE = "Skills"
QUESTION = "Which skills do employers ask for, and which of them pay?"

MIN_PAY_SAMPLE = 30   # salary-disclosing postings a skill needs to be ranked on pay


def render() -> None:
    skills = load("top_skills")
    if skills.empty:
        missing("top_skills", "Run the D6 query, then load the results.")
        return

    skills = skills.assign(
        pay=skills["avg_salary"].map(lakhs),
        share=skills["pct_of_postings"].map(lambda v: f"{v:.1f}%"),
    )
    top = skills.nlargest(1, "posting_count").iloc[0]

    left, right = st.columns([3, 2])

    with left:
        st.subheader("Most demanded skills")
        top_n = st.select_slider("Skills to show", [10, 15, 25, 40], value=15,
                                 key="skills_top_n")
        st.plotly_chart(
            charts.hbar(skills, "skill", "posting_count", top=top_n,
                        value_title="postings asking for the skill",
                        hover={"share": "share of postings listing skills",
                               "pay": "average advertised pay",
                               "salary_sample_size": "postings stating pay"}),
            key="skills_bar", config={"displayModeBar": False},
        )
        st.caption(
            f"**{top['skill']}** is asked for in {int(top['posting_count']):,} "
            f"postings, {top['pct_of_postings']:.1f}% of those that list any skill. "
            f"{len(skills)} skills in total, after merging spellings "
            "(JS, Java Script and JavaScript count as one)."
        )

    with right:
        st.subheader("Highest paying skills")
        premium = load("skill_premium")
        if premium.empty:
            missing("skill_premium", "Run the D6 skill premium query.")
        else:
            st.caption(f"At least {MIN_PAY_SAMPLE} salary-disclosing postings per skill.")
            table = premium.nlargest(15, "avg_salary")[
                ["skill", "n", "avg_salary", "premium_pct"]
            ].assign(avg_salary=lambda d: d["avg_salary"].map(lakhs),
                     premium_pct=lambda d: d["premium_pct"].map(lambda v: f"+{v:.0f}%"
                                                                 if v >= 0 else f"{v:.0f}%"))
            st.dataframe(
                table.rename(columns={"n": "postings stating pay",
                                      "avg_salary": "average pay",
                                      "premium_pct": "vs all postings"}),
                hide_index=True,
            )

    st.subheader("Demand against pay")
    ranked = skills[skills["salary_sample_size"] >= MIN_PAY_SAMPLE]
    named = (set(ranked.nlargest(5, "posting_count")["skill"])
             | set(ranked.nlargest(5, "avg_salary")["skill"]))
    st.plotly_chart(charts.demand_vs_pay(skills, min_n=MIN_PAY_SAMPLE,
                                         named=sorted(named)),
                    key="skills_scatter", config={"displayModeBar": False})
    st.caption(
        f"One dot per skill with at least {MIN_PAY_SAMPLE} postings that state pay "
        f"({len(ranked)} of {len(skills)}). Named: the five most asked-for and the "
        "five best paid. The most common skills sit bottom right; the best paid "
        "are rarer, top left."
    )

    with st.expander("Full skill table"):
        st.dataframe(
            skills.drop(columns=["pay", "share"]).rename(columns={
                "posting_count": "postings", "pct_of_postings": "% of postings",
                "avg_salary": "average pay (₹)", "salary_sample_size": "stating pay",
                "avg_experience_required": "average years asked"}),
            hide_index=True,
        )
