"""
The sidebar filters: role, city and experience band (D8).

Each view applies only the filters its data can answer, and says so under its
title. A filter that a view cannot apply is listed as "not applied here",
never silently ignored, so nobody reads an unfiltered chart as a filtered one.

What can be sliced by what, with the collections we have:

    view         role                    city                         experience
    Skills       -                       skill_city_exp_counts        skill_city_exp_counts
    Locations    role_city_salary        highlight + role_city_salary -
    Salary       salary_by_role          -                            exp_vs_salary
    Skill graph  -                       -                            -

skill_city_exp_counts is the collection requested from Pragna on D2. Until it
is loaded, the Skills view shows all postings and says why.
"""

from __future__ import annotations

from dataclasses import dataclass

import streamlit as st

from store import load

ALL_ROLES, ALL_CITIES, ALL_EXP = "All roles", "All cities", "All experience"
BAND_ORDER = ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)",
              "6-10 (Senior)", "10+ (Lead/Principal)"]
TOP_ROLES = 50     # roles offered: the most posted, all with 20+ postings
TOP_CITIES = 40    # cities offered: the most posted


@dataclass(frozen=True)
class Filters:
    role: str | None = None
    city: str | None = None
    exp_band: str | None = None

    def chosen(self) -> dict[str, str]:
        """The filters actually set, as {name: value}."""
        return {k: v for k, v in (("role", self.role), ("city", self.city),
                                  ("experience", self.exp_band)) if v}


def _options() -> tuple[list[str], list[str]]:
    roles = load("salary_by_role")
    cities = load("city_demand")
    role_list = (list(roles.nlargest(TOP_ROLES, "posting_count")["role"])
                 if not roles.empty else [])
    city_list = (list(cities.nlargest(TOP_CITIES, "posting_count")["city"])
                 if not cities.empty else [])
    return sorted(role_list), city_list


def sidebar() -> Filters:
    """Draw the three filters in the sidebar and return what is chosen."""
    roles, cities = _options()

    def start(param: str, choices: list[str]) -> int:
        """?city=Pune etc. preselects a filter (demo links, D18 screenshots)."""
        asked = st.query_params.get(param)
        return choices.index(asked) if asked in choices else 0

    role_opts, city_opts = [ALL_ROLES] + roles, [ALL_CITIES] + cities
    exp_opts = [ALL_EXP] + BAND_ORDER
    role = st.selectbox("Role", role_opts, index=start("role", role_opts),
                        key="filter_role", help=f"The {TOP_ROLES} most posted job titles.")
    city = st.selectbox("City", city_opts, index=start("city", city_opts),
                        key="filter_city",
                        help=f"The {TOP_CITIES} cities with the most postings, largest first.")
    exp = st.selectbox("Experience", exp_opts, index=start("exp", exp_opts),
                       key="filter_exp")
    chosen = Filters(role=None if role == ALL_ROLES else role,
                     city=None if city == ALL_CITIES else city,
                     exp_band=None if exp == ALL_EXP else exp)
    if chosen.chosen():
        st.caption("Each view says which of these it can apply.")
    return chosen


def note(f: Filters, applied: set[str], reason: str = "") -> None:
    """
    One line under a view's title: which chosen filters this view applied,
    and which it could not. Silent when no filter is chosen.
    """
    chosen = f.chosen()
    if not chosen:
        return
    used = [f"{k}: **{v}**" for k, v in chosen.items() if k in applied]
    unused = [k for k in chosen if k not in applied]
    parts = []
    if used:
        parts.append("Filtered by " + ", ".join(used) + ".")
    if unused:
        parts.append(f"Not applied here: {', '.join(unused)}."
                     + (f" {reason}" if reason else ""))
    st.info(" ".join(parts), icon="🔎")
