"""View 2: Locations. Where is the hiring, and what does each city pay?"""

from __future__ import annotations

import streamlit as st

import charts
from filters import Filters, note
from store import lakhs, load
from views.common import missing

TITLE = "Locations"
QUESTION = "Where is the hiring, and what does each city pay?"

PAY_FLOOR = 200   # salary-disclosing postings a city needs before its pay is ranked (D10)


def city_table():
    """
    city_demand with the pay detail from location_salary (Pragna's D8).

    Pay comes from location_salary because its median and quartiles are exact
    (Spark `percentile`). city_demand's median is Hive's `percentile_approx`,
    which differs for 695 of 1,271 cities (by up to 1.8% among the 25 ranked
    ones), and mixing it with exact quartiles could put a dot outside its own
    P25-P75 line.
    """
    cities = load("city_demand")
    if cities.empty:
        return cities
    pay = load("location_salary")
    if not pay.empty:
        cols = [c for c in ["city", "median_salary", "p25_salary", "p75_salary",
                            "pct_disclosed", "reliable"] if c in pay]
        cities = cities.drop(columns=["median_salary"]).merge(
            pay[cols], on="city", how="left")
    if "reliable" not in cities:
        cities["reliable"] = cities["salary_sample_size"] >= PAY_FLOOR
    cities["reliable"] = cities["reliable"].fillna(False).astype(bool)
    return cities


def render(f: Filters = Filters()) -> None:
    note(f, applied={"city", "role"},
         reason="No city data here is split by experience.")
    cities = city_table()
    if cities.empty:
        missing("city_demand", "Run the D7 query, then load the results.")
        return

    cities = cities.assign(
        share=cities["pct_of_postings"].map(lambda v: f"{v:.1f}%"),
        median_pay=cities["median_salary"].map(lakhs),
    )
    total = int(cities["posting_count"].sum())

    left, right = st.columns([1, 1])

    with left:
        st.subheader("Postings by city")
        top_n = st.select_slider("Cities to show", [12, 25, 40], value=12,
                                 key="cities_top_n")
        st.plotly_chart(
            charts.hbar(cities, "city", "posting_count", top=top_n,
                        value_title="postings", muted="reliable", highlight=f.city,
                        hover={"share": "share of all postings",
                               "median_pay": "median advertised pay",
                               "salary_sample_size": "postings stating pay"}),
            key="city_bar", config={"displayModeBar": False},
        )
        top = cities.nlargest(top_n, "posting_count")
        st.caption(
            f"The top {top_n} cities hold {top['posting_count'].sum() / total:.0%} of "
            f"all {total:,} postings, across {len(cities):,} places. Grey bars: "
            f"fewer than {PAY_FLOOR} postings state pay, so that city's pay is "
            "not ranked."
        )

    with right:
        st.subheader("What each city pays")
        ranked = cities[cities["reliable"]].dropna(subset=["p25_salary", "p75_salary"]) \
            if "p25_salary" in cities else cities.iloc[0:0]
        if ranked.empty:
            missing("location_salary", "Run Pragna's D8 location salary job.")
        else:
            st.plotly_chart(
                charts.range_dots(ranked, "city", "median_salary", "p25_salary",
                                  "p75_salary", n="salary_sample_size",
                                  x_title="advertised pay, lakhs a year",
                                  highlight=f.city),
                key="city_pay", config={"displayModeBar": False},
            )
            st.caption(
                f"Dot: median. Line: the middle half of postings (P25 to P75). Only "
                f"the {len(ranked)} places with at least {PAY_FLOOR} postings that "
                "state pay."
            )
            if "Remote" in set(ranked["city"]):
                st.caption("*Remote* is how postings without an office city are "
                           "listed; it is ranked with the cities but is not one.")
            if f.city and f.city not in set(ranked["city"]):
                st.caption(f"**{f.city}** is not ranked: fewer than {PAY_FLOOR} of "
                           "its postings state pay.")

    st.subheader("City table")
    rows = cities[cities["city"] == f.city] if f.city else cities
    show = rows[["city", "posting_count", "share", "median_pay",
                 "salary_sample_size", "reliable"]]
    if "hiring_companies" in cities:
        show = show.assign(hiring_companies=rows["hiring_companies"])
    st.dataframe(
        show.rename(columns={"posting_count": "postings", "share": "share",
                             "median_pay": "median pay",
                             "salary_sample_size": "stating pay",
                             "reliable": f"≥ {PAY_FLOOR} stating pay",
                             "hiring_companies": "companies hiring"}),
        hide_index=True,
    )

    st.subheader("Role by city")
    role_city = load("role_city_salary")
    if role_city.empty:
        missing("role_city_salary", "Run the D7 role x city query.")
    else:
        if f.role:
            role_city = role_city[role_city["role"] == f.role]
        if f.city:
            role_city = role_city[role_city["city"] == f.city]
        st.caption("Role and city pairs with enough postings to report "
                   f"({len(load('role_city_salary'))} pairs in all).")
        if role_city.empty:
            st.caption("No pair matches the filters.")
        st.dataframe(
            role_city.assign(avg_salary=lambda d: d["avg_salary"].map(lakhs))
            .rename(columns={"posting_count": "postings",
                             "avg_salary": "average pay"}),
            hide_index=True,
        )
