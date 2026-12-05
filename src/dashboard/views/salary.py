"""View 3: Salary. How does pay grow with experience, and what would a job pay?"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from filters import Filters, note
from store import lakhs, load, sample
import charts
from views.common import coming, missing, preview

TITLE = "Salary"
QUESTION = "How does pay grow with experience, and what would a job pay?"

BAND_ORDER = ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)",
              "6-10 (Senior)", "10+ (Lead/Principal)"]


def _experience(f: Filters) -> None:
    exp = load("exp_vs_salary")
    if exp.empty:
        missing("exp_vs_salary", "Run the D8 query, then load the results.")
        return

    st.subheader("Salary by experience band")
    sample_bands, source = sample("exp_vs_salary")
    preview("D9", "median pay per band with the middle half as whiskers",
            charts.band_bar(sample_bands, "exp_band", "median_salary",
                            "p25_salary", "p75_salary", BAND_ORDER),
            key="preview_band_bar", source=source)
    banded = exp[exp["exp_band"].isin(BAND_ORDER)].copy()
    banded["exp_band"] = pd.Categorical(banded["exp_band"], BAND_ORDER, ordered=True)
    banded = banded.sort_values("exp_band")
    st.bar_chart(banded.set_index("exp_band")["median_salary"])

    if f.exp_band:
        band = exp[exp["exp_band"] == f.exp_band]
        if not band.empty:
            b = band.iloc[0]
            m1, m2, m3 = st.columns(3)
            m1.metric(f"Median pay, {f.exp_band}", lakhs(b["median_salary"]))
            m2.metric("Middle half", f"{lakhs(b['p25_salary'])} – {lakhs(b['p75_salary'])}")
            m3.metric("Postings", f"{int(b['posting_count']):,}")

    show = exp.copy()
    for col in ("avg_salary", "median_salary", "p25_salary", "p75_salary",
                "salary_stddev"):
        if col in show:
            show[col] = show[col].map(lakhs)
    st.dataframe(show, hide_index=True)

    by_year = load("salary_by_exp_year")
    if not by_year.empty:
        st.subheader("Year by year")
        st.line_chart(by_year.set_index("years_experience")
                      [["median_salary", "avg_salary"]])

    roles = load("salary_by_role")
    if not roles.empty:
        st.subheader("By role")
        if f.role:
            top = roles[roles["role"] == f.role].copy()
            if not top.empty:
                r = top.iloc[0]
                overall = load("headline")
                m1, m2, m3 = st.columns(3)
                m1.metric(f"Median pay, {f.role}", lakhs(r["median_salary"]))
                if not overall.empty:
                    m2.metric("Median, all postings", lakhs(overall.iloc[0]["median_salary"]))
                m3.metric("Postings", f"{int(r['posting_count']):,}")
        else:
            top = roles.nlargest(15, "median_salary").copy()
            st.caption("The 15 best-paid roles by median. Pick a role in the "
                       "sidebar to see any of the 50 most posted.")
        for col in ("avg_salary", "median_salary", "p25_salary", "p75_salary",
                    "min_salary", "max_salary"):
            if col in top:
                top[col] = top[col].map(lakhs)
        st.dataframe(top, hide_index=True)


def _predict() -> None:
    st.subheader("Predict a salary")
    coming("D11", "form for role, skills, experience and city, with input checks.")
    coming("D13", "the form returns an estimate and an 80% range from the "
                  "saved model or `salary_predictions`.")
    sample_predictions, source = sample("salary_predictions")
    preview("D12", "advertised against predicted salary",
            charts.actual_vs_predicted(sample_predictions), key="preview_avp",
            source=source)

    metrics = load("model_metrics")
    if metrics.empty:
        missing("model_metrics", "Run the D11-D13 model training.")
        return

    st.subheader("Model comparison")
    cols = [c for c in ["model", "rmse_lakhs", "mae_lakhs", "r2", "mape_pct",
                        "tuned", "chosen"] if c in metrics]
    st.dataframe(
        metrics[cols].sort_values("rmse_lakhs").rename(columns={
            "rmse_lakhs": "RMSE (lakhs)", "mae_lakhs": "MAE (lakhs)",
            "r2": "R²", "mape_pct": "MAPE %"}),
        hide_index=True,
    )

    importance = load("feature_importance")
    if not importance.empty:
        st.subheader("What drives the prediction")
        st.bar_chart(importance.nlargest(15, "importance")
                     .set_index("feature")["importance"])

    st.warning(
        "The model predicts advertised pay for postings that disclose it. It is "
        "not a salary recommendation, and it cannot speak for the postings that "
        "stay silent on pay.",
        icon="⚠️",
    )


def render(f: Filters = Filters()) -> None:
    note(f, applied={"experience", "role"},
         reason="No salary data here is split by city; see the Locations view.")
    tab_exp, tab_predict = st.tabs(["Salary by experience", "Predict salary"])
    with tab_exp:
        _experience(f)
    with tab_predict:
        _predict()
