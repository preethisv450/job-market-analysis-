"""Small pieces every view uses."""

from __future__ import annotations

import streamlit as st


def coming(day: str, what: str) -> None:
    """A placeholder for a part of a view that a later day builds."""
    st.info(f"**{day}:** {what}", icon="🛠️")


def missing(collection: str, how: str) -> None:
    """Shown when a collection a view needs has no data yet."""
    st.warning(f"No `{collection}` data yet. {how}", icon="⚠️")
