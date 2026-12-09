"""View 4: Skill graph. Which skills are asked for together?"""

from __future__ import annotations

from html import escape

import streamlit as st

from filters import Filters, note
from store import load
import charts
from views.common import missing

TITLE = "Skill graph"
QUESTION = "Which skills are asked for together?"


def _embed(html: str, height: int) -> None:
    """
    Show a generated HTML page. st.iframe (Streamlit 1.50+) replaces
    components.html, which newer versions warn will be removed; older
    versions only have the latter. The HTML is built here from our own
    collections, never from user input.
    """
    if hasattr(st, "iframe"):
        st.iframe(html, height=height)
    else:
        import streamlit.components.v1 as components
        components.html(html, height=height, scrolling=False)


def legend(stats: dict, highlighted: bool = False) -> None:
    """How to read the network, in plain words, right above it."""
    dot = ('<span style="display:inline-block;width:12px;height:12px;border-radius:50%;'
           'background:{c};margin:0 6px 0 14px;vertical-align:middle"></span>')
    groups = "".join(dot.format(c=c) + escape(n)
                     for n, c in stats.get("colours", {}).items())
    ring = ('<span style="display:inline-block;width:12px;height:12px;border-radius:50%;'
            'border:3px solid #fff;margin:0 6px 0 14px;vertical-align:middle"></span>'
            "on your resume") if highlighted else ""
    st.markdown(
        f"""<div style="background:{charts_card()};border:1px solid rgba(148,163,184,.16);
border-radius:14px;padding:14px 18px;margin:6px 0 10px;line-height:1.7">
<b>How to read this map</b><br>
<b>Each circle is a skill.</b> Bigger circle = more central: it is asked for together
with many other popular skills.<br>
<b>A line joins two skills</b> that employers ask for in the same posting much more
often than chance. Thicker line = stronger pairing.<br>
<b>Colour = family</b> of skills that tend to go together:{groups}{ring}<br>
<span style="opacity:.75">Drag circles to untangle, scroll to zoom, hover a circle or
line for the numbers.</span></div>""",
        unsafe_allow_html=True)


def charts_card() -> str:
    import theme
    return theme.CARD


def render(f: Filters = Filters()) -> None:
    note(f, applied=set(), reason="The skill network is built from all postings.")
    nodes = load("skill_nodes")
    if nodes.empty:
        missing("skill_nodes", "Run the D14-D15 skill graph step.")
        return

    st.subheader("Skill network")
    edges = load("skill_edges")
    if edges.empty:
        missing("skill_edges", "Run the D14-D15 skill graph export.")
    else:
        a, b = st.columns(2)
        top_nodes = a.slider(
            "How many skills to show", 20, 80, charts.NETWORK_SKILLS, step=5,
            key="graph_top_nodes",
            help="The most central skills (highest PageRank) are shown first. "
                 "Fewer skills = an easier picture.")
        max_edges = b.select_slider(
            "How many connections to draw", [40, 60, 100, 150, 250, 400],
            value=charts.NETWORK_PAIRS, key="graph_max_edges",
            help="Only the strongest pairs (skills asked for together much more "
                 "often than chance) are drawn.")
        mine = set(st.session_state.get("career_mine") or [])
        highlight = None
        if mine:
            if st.toggle("Highlight the skills on my resume (from Career fit)",
                         value=True, key="graph_highlight"):
                highlight = mine
        with st.spinner("Laying out the network…"):
            html, stats = charts.pyvis_network(nodes, edges, top_nodes=top_nodes,
                                               max_edges=max_edges, highlight=highlight)
        legend(stats, highlighted=highlight is not None)
        _embed(html, height=640)
        if highlight is not None:
            shown = stats["highlighted"]
            off = sorted(mine - set(shown))
            st.caption(
                f"{len(shown)} of your {len(mine)} skills are on this map (white ring)"
                + (f". Not among the {top_nodes} most central: {', '.join(off)}; "
                   "show more skills to find them." if off else ".")
                + " Lines from a ringed skill lead to the skills most often asked "
                  "for alongside it: natural next things to learn.")
        elif not mine:
            st.caption("Tip: add your resume on the Career fit page and come back: "
                       "your skills will be highlighted here.")
        dropped = top_nodes - stats["skills"]
        if dropped:
            st.caption(f"{dropped} of the {top_nodes} skills have no connection strong "
                       "enough to draw, so they're left out.")

    st.subheader("Most central skills (PageRank)")
    a, b = st.columns([2, 3])
    with a:
        st.plotly_chart(
            charts.hbar(nodes.assign(pr=nodes["pagerank"].map(lambda v: f"{v:.4f}")),
                        "skill", "pagerank", top=15, value_title="PageRank",
                        hover={"cluster_name": "cluster", "postings": "postings"}),
            key="graph_pagerank", config={"displayModeBar": False})
    with b:
        cols = [c for c in ["skill", "pagerank", "degree", "postings",
                            "cluster_name"] if c in nodes]
        st.dataframe(nodes.nlargest(20, "pagerank")[cols].rename(columns={
            "degree": "skills linked", "cluster_name": "cluster"}), hide_index=True)
    st.caption("PageRank rewards a skill that is linked to other well-linked "
               "skills, so it measures how central a skill is in the network, not "
               "just how common it is.")

    clusters = load("skill_clusters")
    if not clusters.empty:
        st.subheader("Skill clusters")
        for _, row in clusters.iterrows():
            with st.expander(f"{row['cluster_name']}: {int(row['size'])} skills"):
                st.write(", ".join(str(row["members"]).split(" | ")))

    edges = load("skill_edges")
    if not edges.empty and "lift" in edges:
        st.subheader("Strongest skill pairings")
        min_pairs = st.slider("Minimum postings together", 1, 100, 10,
                              key="graph_min_pairs")
        strong = edges[edges["cooccurrence"] >= min_pairs].nlargest(20, "lift")
        strong = strong.assign(pair=strong["skill_a"] + " + " + strong["skill_b"])
        st.dataframe(
            strong[["pair", "cooccurrence", "lift", "conf_a_to_b"]].rename(
                columns={"cooccurrence": "postings together",
                         "conf_a_to_b": "A implies B"}),
            hide_index=True,
        )
