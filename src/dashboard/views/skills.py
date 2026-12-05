"""View 1: Skills. Which skills do employers ask for, and which of them pay?"""

from __future__ import annotations

import streamlit as st

import pandas as pd

import charts
from filters import Filters, note
from store import lakhs, load
from views.common import missing

TITLE = "Skills"
QUESTION = "Which skills do employers ask for, and which of them pay?"

MIN_PAY_SAMPLE = 30   # salary-disclosing postings a skill needs to be ranked on pay


def filtered_skills(f: Filters) -> pd.DataFrame | None:
    """
    Skill counts for the chosen city and experience band, from
    skill_city_exp_counts (one row per skill x city x band, D2 request).

    Returns None when that collection is not loaded. The result has the same
    columns as top_skills, so the charts take it unchanged: counts are summed,
    and average pay is the sample-weighted mean over the matching rows.
    """
    rows = load("skill_city_exp_counts")
    if rows.empty:
        return None
    if f.city:
        rows = rows[rows["city"] == f.city]
    if f.exp_band:
        rows = rows[rows["exp_band"] == f.exp_band]
    if rows.empty:
        return rows
    rows = rows.assign(pay_total=rows["avg_salary"].fillna(0) * rows["salary_sample_size"])
    out = rows.groupby("skill", as_index=False).agg(
        posting_count=("posting_count", "sum"),
        salary_sample_size=("salary_sample_size", "sum"),
        pay_total=("pay_total", "sum"))
    out["avg_salary"] = (out["pay_total"] / out["salary_sample_size"]).where(
        out["salary_sample_size"] > 0)
    out["pct_of_postings"] = 100 * out["posting_count"] / out["posting_count"].sum()
    return out.drop(columns=["pay_total"])


def render(f: Filters = Filters()) -> None:
    skills = load("top_skills")
    if skills.empty:
        missing("top_skills", "Run the D6 query, then load the results.")
        return

    share_label = "share of postings listing skills"
    sliced_view = False
    if f.city or f.exp_band:
        sliced = filtered_skills(f)
        if sliced is None:
            note(f, applied=set(), reason=(
                "Skill counts by city and experience need the "
                "`skill_city_exp_counts` collection (requested from Pragna on D2), "
                "which is not loaded yet. Showing all postings."))
        elif sliced.empty:
            note(f, applied={"city", "experience"})
            st.warning("No postings list a skill for this combination.")
            return
        else:
            note(f, applied={"city", "experience"},
                 reason="Skills are not split by job title.")
            skills = sliced
            sliced_view = True
            share_label = "share of skill mentions in this selection"
    else:
        note(f, applied=set(), reason="Skills are not split by job title.")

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
                        hover={"share": share_label,
                               "pay": "average advertised pay",
                               "salary_sample_size": "postings stating pay"}),
            key="skills_bar", config={"displayModeBar": False},
        )
        st.caption(
            f"**{top['skill']}** is asked for in {int(top['posting_count']):,} "
            f"postings ({top['pct_of_postings']:.1f}%, {share_label}). "
            f"{len(skills)} skills, after merging spellings "
            "(JS, Java Script and JavaScript count as one)."
        )

    with right:
        st.subheader("Highest paying skills")
        premium = load("skill_premium")
        if premium.empty:
            missing("skill_premium", "Run the D6 skill premium query.")
        else:
            st.caption(f"At least {MIN_PAY_SAMPLE} salary-disclosing postings per skill."
                       + (" All postings: this table is not split by city or "
                          "experience." if sliced_view else ""))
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
