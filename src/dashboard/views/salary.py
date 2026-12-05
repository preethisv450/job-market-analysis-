"""View 3: Salary. How does pay grow with experience, and what would a job pay?"""

from __future__ import annotations

import streamlit as st

from filters import Filters, note
from store import lakhs, load, sample
import charts
import predict
from views.common import missing, preview

TITLE = "Salary"
QUESTION = "How does pay grow with experience, and what would a job pay?"

BAND_ORDER = ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)",
              "6-10 (Senior)", "10+ (Lead/Principal)"]


ROLE_PAY_FLOOR = 20   # salary-disclosing postings a role needs to be ranked on pay
BAND_YEARS = {                     # band -> (from, to) years, as parse_rules.experience_band
    "0-1 (Fresher)": (0, 1), "1-3 (Junior)": (1, 3), "3-6 (Mid)": (3, 6),
    "6-10 (Senior)": (6, 10), "10+ (Lead/Principal)": (10, None),
}


def _experience(f: Filters) -> None:
    exp = load("exp_vs_salary")
    if exp.empty:
        missing("exp_vs_salary", "Run the D8 query, then load the results.")
        return

    st.subheader("Salary by experience band")
    st.plotly_chart(
        charts.band_bar(exp, "exp_band", "median_salary", "p25_salary",
                        "p75_salary", BAND_ORDER, highlight=f.exp_band),
        key="salary_bands", config={"displayModeBar": False},
    )
    banded = exp.set_index("exp_band")
    caption = "Bar: median advertised pay. Whisker: the middle half (P25 to P75)."
    if BAND_ORDER[0] in banded.index and BAND_ORDER[-1] in banded.index:
        first, last = banded.loc[BAND_ORDER[0]], banded.loc[BAND_ORDER[-1]]
        caption += (
            f" Median pay rises from {lakhs(first['median_salary'])} for freshers "
            f"to {lakhs(last['median_salary'])} at 10+ years, "
            f"{last['median_salary'] / first['median_salary']:.1f}× as much, and "
            "the middle half widens with it: experience explains less at the top.")
    if "Unknown" in banded.index:
        caption += (f" {int(banded.loc['Unknown', 'posting_count']):,} postings with "
                    "no experience stated are in the table, not the chart.")
    st.caption(caption)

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
    st.dataframe(show.rename(columns={
        "exp_band": "experience", "posting_count": "postings",
        "salary_sample_size": "stating pay", "avg_salary": "mean",
        "median_salary": "median", "p25_salary": "P25", "p75_salary": "P75",
        "salary_stddev": "std dev", "avg_skills_demanded": "skills asked"}),
        hide_index=True)

    by_year = load("salary_by_exp_year")
    if not by_year.empty:
        st.subheader("Year by year")
        shade = None
        if f.exp_band in BAND_YEARS:
            lo, hi = BAND_YEARS[f.exp_band]
            hi = hi if hi is not None else float(by_year["years_experience"].max())
            shade = (lo, hi, f.exp_band)
        st.plotly_chart(charts.year_lines(by_year, shade=shade),
                        key="salary_years", config={"displayModeBar": False})
        above = by_year[by_year["avg_salary"] > by_year["median_salary"]]
        st.caption(
            "Each whole year of experience asked for, with at least 10 postings "
            "stating pay. Hollow points: fewer than 100, so read them loosely. "
            f"The mean is above the median in {len(above)} of {len(by_year)} years: "
            "a few very high salaries pull it up."
        )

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
            if not top.empty and top.iloc[0]["salary_sample_size"] < ROLE_PAY_FLOOR:
                st.caption(f"Only {int(top.iloc[0]['salary_sample_size'])} of these "
                           "postings state pay: read the median loosely.")
        else:
            ranked = roles[roles["salary_sample_size"] >= ROLE_PAY_FLOOR]
            top = ranked.nlargest(15, "median_salary").copy()
            st.caption(f"The 15 best-paid roles by median, among the {len(ranked)} "
                       f"with at least {ROLE_PAY_FLOOR} postings stating pay (a median "
                       "from 1 or 3 salaries would top the list on luck). Pick a role "
                       "in the sidebar to see any of the 50 most posted.")
        for col in ("avg_salary", "median_salary", "p25_salary", "p75_salary",
                    "min_salary", "max_salary"):
            if col in top:
                top[col] = top[col].map(lakhs)
        st.dataframe(top.rename(columns={
            "posting_count": "postings", "salary_sample_size": "stating pay",
            "avg_salary": "mean", "p25_salary": "P25", "median_salary": "median",
            "p75_salary": "P75", "min_salary": "lowest", "max_salary": "highest",
            "avg_experience": "average years"}), hide_index=True)


def _form() -> "predict.Inputs | None":
    """The D11 form. Returns the last valid input, kept across reruns."""
    opts = predict.options()
    with st.form("predict_form"):
        a, b = st.columns(2)
        role = a.selectbox("Role", opts["roles"], index=None,
                           placeholder="Pick a job title", key="pf_role",
                           help=f"{len(opts['roles']) - 1} job titles the model was "
                                "trained on, plus Other.")
        city = b.selectbox("City", opts["cities"], index=None,
                           placeholder="Pick a city", key="pf_city",
                           help="Cities the model was trained on, most postings first.")
        skills = st.multiselect("Skills", opts["skills"], key="pf_skills",
                                max_selections=predict.MAX_SKILLS,
                                placeholder="Pick 1 to 10 skills",
                                help=f"The {len(opts['skills'])} skills the model knows.")
        years = st.number_input("Years of experience", min_value=0.0,
                                max_value=predict.MAX_YEARS, value=3.0, step=0.5,
                                key="pf_years")
        sent = st.form_submit_button("Estimate salary", type="primary")

    if sent:
        checked = predict.validate(role, skills, years, city)
        for e in checked.errors:
            st.error(e, icon="✋")
        st.session_state["pf_valid"] = checked.inputs
        st.session_state["pf_notes"] = checked.notes
    for n in st.session_state.get("pf_notes", []):
        st.caption(n)
    return st.session_state.get("pf_valid")


FEATURE_NAMES = {
    "exp_mid": "Years of experience", "exp_missing": "Experience not stated",
    "skill_count": "Number of skills", "company_rating": "Company rating",
    "log_company_reviews": "Company reviews (log)",
    "has_company_profile": "Company has a profile",
}
FEATURE_PREFIXES = {"exp_band": "Experience", "skill": "Skill", "city": "City",
                    "title": "Role", "title_level": "Title level"}


def readable_feature(name: str) -> str:
    """'exp_band: 10+ (Lead/Principal)' -> 'Experience: 10+ (Lead/Principal)'."""
    if name in FEATURE_NAMES:
        return FEATURE_NAMES[name]
    prefix, _, value = name.partition(": ")
    return f"{FEATURE_PREFIXES.get(prefix, prefix)}: {value}" if value else name


def _accuracy() -> None:
    """D12: how close the model's predictions came on postings it never saw."""
    st.subheader("How close the model gets")
    preds, source = predict.predictions(load)
    test = predict.held_out(preds) if not preds.empty else preds
    if test.empty:
        sample_predictions, sample_source = sample("salary_predictions")
        preview("D12", "advertised against predicted salary",
                charts.actual_vs_predicted(sample_predictions), key="preview_avp",
                source=sample_source)
        st.caption("Waiting for the model's predictions: `salary_predictions` in "
                   "MongoDB, or `data/samples/salary_predictions_sample.csv` "
                   "(requested from Pragna on D2).")
        return

    acc = predict.accuracy(test)
    m1, m2, m3 = st.columns(3)
    m1.metric("Held-out postings", f"{acc['n']:,}")
    m2.metric("Typical miss (median)", lakhs(acc["median_abs_error"]))
    if "in_range" in acc:
        m3.metric("Inside the 80% range", f"{acc['in_range']:.0%}")
    else:
        m3.metric("Within ±25%", f"{acc['within_25pct']:.0%}")
    st.plotly_chart(charts.actual_vs_predicted(test, log=True), key="salary_avp",
                    config={"displayModeBar": False})
    st.caption(
        f"Each dot is a posting the model never trained on (`used_in = test`), from "
        f"`{source}`. On the dotted line the prediction equals the advertised pay; "
        f"{acc['within_25pct']:.0%} of postings are within ±25% of it."
    )


def _estimate(x: "predict.Inputs") -> None:
    """D13: the estimate for a valid input, from the model's stored predictions."""
    preds, source = predict.predictions(load)
    est = predict.estimate(x, preds)
    if est is None:
        st.info("The estimate needs the model's stored predictions: "
                "`salary_predictions` in MongoDB, or "
                "`data/samples/salary_predictions_sample.csv`. They are not "
                "loaded on this machine, so no number is shown.", icon="⏳")
        return
    m1, m2 = st.columns(2)
    m1.metric("Estimated advertised salary", lakhs(est.salary))
    if est.low is not None:
        m2.metric("80% range", f"{lakhs(est.low)} – {lakhs(est.high)}")
    n = len(est.used)
    st.caption(
        f"The median of the model's predictions for the {n} postings most like "
        f"this one ({source}): {est.same_role} with the same role, "
        f"{est.same_city} in {x.city}, "
        + ("from all experience levels, as this band has too few postings."
           if est.widened else f"all in the {predict.experience_band(x.years)} band.")
    )
    with st.expander(f"The {n} postings behind this estimate"):
        cols = [c for c in ["job_id", "job_title", "city", "exp_years", "skills",
                            "predicted_salary", "advertised_salary"] if c in est.used]
        table = est.used[cols].copy()
        table["skills"] = table["skills"].map(", ".join)
        for col in ("predicted_salary", "advertised_salary"):
            if col in table:
                table[col] = table[col].map(lakhs)
        st.dataframe(table, hide_index=True)


def _predict() -> None:
    st.subheader("Predict a salary")
    x = _form()
    if x is not None:
        feats = predict.features(x)
        st.success(
            f"**{x.role}** in **{x.city}**, {x.years:g} years "
            f"({feats['exp_band']}), {len(x.skills)} skill"
            f"{'s' if len(x.skills) != 1 else ''}: {', '.join(x.skills)}.",
            icon="✅")
        with st.expander("What the model receives"):
            st.json(feats)
        _estimate(x)
    _accuracy()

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
        named = importance.assign(feature_name=importance["feature"].map(readable_feature))
        st.plotly_chart(
            charts.hbar(named, "feature_name", "importance", top=15,
                        value_title="share of the model's decisions"),
            key="model_importance", config={"displayModeBar": False})
        top = named.nlargest(1, "importance").iloc[0]
        band = named[named["feature"].str.startswith("exp_")]["importance"].sum()
        st.caption(
            f"Feature importance from the chosen model. **{top['feature_name']}** "
            f"alone accounts for {top['importance']:.0%}; all experience features "
            f"together for {band:.0%}. Skills, city and role add the rest, which is "
            "why the same skills pay so differently at different seniority.")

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
