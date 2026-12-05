"""View 2: Locations. Where is the hiring, and what does each city pay?"""

from __future__ import annotations

import streamlit as st

from store import lakhs, load
from views.common import coming, missing

TITLE = "Locations"
QUESTION = "Where is the hiring, and what does each city pay?"


def render() -> None:
    cities = load("city_demand")
    if cities.empty:
        missing("city_demand", "Run the D7 query, then load the results.")
        return

    st.subheader("Postings by city")
    coming("D7", "Plotly bar of the top cities, with median pay from "
                 "`location_salary` alongside and small-sample cities greyed out.")
    top = cities.nlargest(12, "posting_count").set_index("city")
    a, b = st.columns(2)
    with a:
        st.bar_chart(top["posting_count"])
    with b:
        st.bar_chart(top["median_salary"], color="#4c9f70")
        st.caption("Median salary, same cities as the left chart.")

    st.subheader("City table")
    st.dataframe(
        cities.assign(
            avg_salary=lambda d: d["avg_salary"].map(lakhs),
            median_salary=lambda d: d["median_salary"].map(lakhs),
        ),
        hide_index=True,
    )

    st.subheader("Role by city")
    role_city = load("role_city_salary")
    if role_city.empty:
        missing("role_city_salary", "Run the D7 role x city query.")
    else:
        st.dataframe(
            role_city.assign(avg_salary=lambda d: d["avg_salary"].map(lakhs)),
            hide_index=True,
        )
