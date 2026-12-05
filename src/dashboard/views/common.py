"""Small pieces every view uses."""

from __future__ import annotations

import streamlit as st


def coming(day: str, what: str) -> None:
    """A placeholder for a part of a view that a later day builds."""
    st.info(f"**{day}:** {what}", icon="🛠️")


def missing(collection: str, how: str) -> None:
    """Shown when a collection a view needs has no data yet."""
    st.warning(f"No `{collection}` data yet. {how}", icon="⚠️")


def preview(day: str, what: str, fig, key: str, source: str) -> None:
    """
    A chart built on D4 with dummy data, shown in place of the part it will
    replace. Collapsed, so the real tables stay the first thing on screen.
    `source` says where the sample documents came from (D5).
    """
    with st.expander(f"🛠️ {day}: {what} (preview, dummy data)"):
        st.caption("Shape and style only. The names and numbers are made up; "
                   f"the real data is wired in on {day}.")
        st.caption(f"Sample data: {source}")
        st.plotly_chart(fig, key=key, config={"displayModeBar": False})
