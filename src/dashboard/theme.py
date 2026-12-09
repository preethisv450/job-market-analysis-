"""
The dashboard's look beyond what .streamlit/config.toml can set: card-style
number tiles, rounded panels, gradient tabs and buttons, and the Career fit
banner. Midnight-blue palette; the chart colours in charts.py are unchanged
(checked against this background: all pass contrast and colour-blind checks).

Only CSS: if a Streamlit update renames an element, that element just falls
back to the plain theme, nothing breaks.
"""

from __future__ import annotations

import streamlit as st

NAVY, CARD, LINE = "#0b1020", "#121a2e", "rgba(148,163,184,0.16)"
ACCENT, ACCENT_2 = "#3b82f6", "#22d3ee"

CSS = f"""
<style>
[data-testid="stAppViewContainer"] {{
  background: radial-gradient(1100px 480px at 75% -8%, rgba(59,130,246,0.14), transparent 60%),
              {NAVY};
}}
[data-testid="stHeader"] {{ background: transparent; }}
[data-testid="stSidebar"] {{ background: #0e1527; border-right: 1px solid {LINE}; }}

[data-testid="stMetric"] {{
  background: {CARD}; border: 1px solid {LINE}; border-radius: 14px; padding: 14px 18px;
}}
[data-testid="stMetricValue"] {{ font-weight: 700; }}

[data-testid="stExpander"] details {{
  background: {CARD}; border: 1px solid {LINE}; border-radius: 12px;
}}
[data-testid="stAlert"] {{ border-radius: 12px; }}
[data-testid="stDataFrame"] {{ border: 1px solid {LINE}; border-radius: 12px; overflow: hidden; }}
[data-testid="stFileUploaderDropzone"] {{
  background: {CARD}; border: 1px dashed rgba(59,130,246,0.45); border-radius: 12px;
}}
[data-testid="stTextArea"] textarea {{ border-radius: 10px; }}

/* tabs: [role="tab"] matches both older (button) and newer (div) Streamlit tabs */
[role="tablist"] {{ gap: 6px; border-bottom: 1px solid {LINE}; }}
[role="tab"] {{
  background: {CARD} !important; border-radius: 10px 10px 0 0; padding: 8px 20px !important;
}}
[role="tab"][aria-selected="true"] {{
  background: linear-gradient(90deg, {ACCENT}, {ACCENT_2}) !important;
}}
[role="tab"][aria-selected="true"] p {{ color: #ffffff !important; font-weight: 600; }}
[data-baseweb="tab-highlight"], [data-baseweb="tab-border"] {{ display: none; }}

.stButton button, .stDownloadButton button {{ border-radius: 10px; border: 1px solid {LINE}; }}
.stButton button:hover {{ border-color: {ACCENT}; color: #ffffff; }}
.stDownloadButton button {{
  background: linear-gradient(90deg, {ACCENT}, {ACCENT_2}); color: #ffffff; border: 0;
}}

.cf-hero {{
  background: linear-gradient(135deg, rgba(59,130,246,0.92), rgba(34,211,238,0.78));
  border-radius: 18px; padding: 24px 28px; margin: 4px 0 18px; color: #ffffff;
  box-shadow: 0 10px 30px rgba(34,211,238,0.12);
}}
.cf-hero .cf-title {{ font-size: 1.45rem; font-weight: 700; line-height: 1.3; }}
.cf-hero .cf-sub {{ margin-top: 6px; opacity: 0.92; }}
</style>
"""


def apply() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def hero(title: str, sub: str) -> None:
    """A gradient banner: the first thing on the Career fit page."""
    from html import escape
    st.markdown(f'<div class="cf-hero"><div class="cf-title">{escape(title)}</div>'
                f'<div class="cf-sub">{escape(sub)}</div></div>', unsafe_allow_html=True)
