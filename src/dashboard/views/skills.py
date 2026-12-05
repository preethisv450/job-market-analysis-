"""View 1: Skills. Which skills do employers ask for, and which of them pay?"""

from __future__ import annotations

import streamlit as st

from store import lakhs, load
from views.common import coming, missing

TITLE = "Skills"
QUESTION = "Which skills do employers ask for, and which of them pay?"


def render() -> None:
    skills = load("top_skills")
    if skills.empty:
        missing("top_skills", "Run the D6 query, then load the results.")
        return

    left, right = st.columns([3, 2])

    with left:
        st.subheader("Most demanded skills")
        top_n = st.select_slider("Skills to show", [10, 15, 25, 40], value=15,
                                 key="skills_top_n")
        coming("D6", "this becomes a sorted horizontal Plotly bar with the "
                     "share of postings on hover.")
        chart = skills.nlargest(top_n, "posting_count").set_index("skill")
        st.bar_chart(chart["posting_count"], height=max(300, top_n * 22))

    with right:
        st.subheader("Highest paying skills")
        premium = load("skill_premium")
        if premium.empty:
            missing("skill_premium", "Run the D6 skill premium query.")
        else:
            st.caption("At least 30 salary-disclosing postings per skill.")
            table = premium.nlargest(15, "avg_salary")[
                ["skill", "n", "avg_salary", "premium_pct"]
            ].assign(avg_salary=lambda d: d["avg_salary"].map(lakhs))
            st.dataframe(
                table.rename(columns={"n": "postings", "avg_salary": "avg salary",
                                      "premium_pct": "vs market %"}),
                hide_index=True,
            )

    st.subheader("Demand against pay")
    coming("D6", "scatter of postings against average pay, log x-axis, "
                 "skill name on hover.")

    with st.expander("Full skill table"):
        st.dataframe(skills, hide_index=True)
