"""
Job Market & Skill Demand Analytics: the dashboard.

    streamlit run src/dashboard/app.py

Layout (D1 wireframes, D3 skeleton): a sidebar to pick a view (Career fit first,
then the four market-insight views) and
set the filters, then the same header on every view (four headline cards and
the salary disclosure banner), then the view itself from src/dashboard/views/.

Data comes from store.load(): MongoDB when it is reachable and loaded, otherwise
the result files, ending with the copies committed in data/docs/results/. So a
fresh clone opens with real numbers, with no MongoDB and no Hadoop.

No Hive or Spark query runs here. Everything on screen was precomputed by the
batch jobs, which is why pages load at once.
"""

from __future__ import annotations

import streamlit as st

from store import lakhs, load, loaded_at, source_label
import filters
import theme
from views import NAV_CAPTIONS, VIEWS

st.set_page_config(
    page_title="Job Market & Skill Demand Analytics",
    page_icon="📊",
    layout="wide",
)
theme.apply()


# ---------------------------------------------------------------------------
# Sidebar: navigation, filters, where the data came from
# ---------------------------------------------------------------------------

with st.sidebar:
    st.title("Job Market Analytics")
    # ?view=Locations opens that view directly: handy for demo links and the
    # D18 screenshots. Ignored if it names no view.
    asked = st.query_params.get("view")
    start = list(VIEWS).index(asked) if asked in VIEWS else 0
    view_name = st.radio("View", list(VIEWS), index=start, key="view",
                         captions=[NAV_CAPTIONS.get(v, "") for v in VIEWS])

    if view_name == "Career fit":
        chosen = filters.Filters()      # Career fit takes its target from the page
    else:
        st.divider()
        st.subheader("Filters")
        chosen = filters.sidebar()

    st.divider()
    with st.expander("About this dashboard"):
        st.markdown(
            "Indian job postings (88,089 after cleaning), analysed with Hadoop, "
            "Hive, Spark MLlib and GraphX. Every number here was computed by the "
            "batch pipeline and stored in MongoDB; nothing is calculated live.\n\n"
            "**Pay** is advertised annual pay, from the postings that state it "
            "(about 37%). Undisclosed pay is missing, never zero.\n\n"
            "Team: Preethi (analytics, ML, report) · Pragna (data engineering) · "
            "Nishanth (dashboard).")
    st.caption(f"Data: {source_label()}")
    when = loaded_at()
    if when:
        st.caption(f"Loaded: {when}")


# ---------------------------------------------------------------------------
# Header shared by every view
# ---------------------------------------------------------------------------

view = VIEWS[view_name]
st.title(view.TITLE)
if hasattr(view, "hero"):
    view.hero()                         # Career fit: a banner in place of the caption
else:
    st.caption(view.QUESTION)

headline = load("headline")
if headline.empty:
    st.error(
        "No results found in MongoDB, `out/results/` or `data/docs/results/`.\n\n"
        "Load the committed results with:\n\n"
        "```\npython src/load_results.py --results data/docs/results\n```"
    )
    st.stop()

h = headline.iloc[0]
c1, c2, c3, c4 = st.columns(4)
c1.metric("Postings", f"{int(h['total_postings']):,}")
c2.metric("Companies", f"{int(h['total_companies']):,}")
c3.metric("Cities", f"{int(h['total_cities']):,}")
c4.metric("Median salary", lakhs(h["median_salary"]))

st.info(
    f"Salary figures describe the {float(h['pct_salary_disclosed']):.0f}% of "
    f"postings that state pay ({int(h['postings_with_salary']):,} of "
    f"{int(h['total_postings']):,}). Undisclosed pay is treated as missing, "
    "never as zero.",
    icon="ℹ️",
)

st.divider()


# ---------------------------------------------------------------------------
# The chosen view
# ---------------------------------------------------------------------------

with st.spinner(f"Loading {view.TITLE}…"):
    view.render(chosen)

st.divider()
st.caption(
    "Pipeline: HDFS → Spark cleaning → Hive analytics → MLlib salary model "
    "→ GraphX skill network → MongoDB → this dashboard."
)
