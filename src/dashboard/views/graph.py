"""View 4: Skill graph. Which skills are asked for together?"""

from __future__ import annotations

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
        top_nodes = a.slider("Most central skills to include", 20, 80, 40, step=10,
                             key="graph_top_nodes")
        max_edges = b.select_slider("Strongest pairs to draw", [50, 100, 150, 250, 400],
                                    value=150, key="graph_max_edges")
        with st.spinner("Laying out the network…"):
            html, stats = charts.pyvis_network(nodes, edges, top_nodes=top_nodes,
                                               max_edges=max_edges)
        _embed(html, height=640)
        parts = ", ".join(f"{n} {name}" for name, n in
                          sorted(stats["clusters"].items(), key=lambda kv: -kv[1]))
        dropped = top_nodes - stats["skills"]
        st.caption(
            f"The {stats['pairs']} pairs with the highest lift (seen together in 10+ "
            f"postings, more often than chance) among the {top_nodes} most central "
            f"skills. {stats['skills']} skills are drawn"
            + (f"; {dropped} have no pair strong enough to make the cut. "
               if dropped else ". ")
            + "Size: PageRank. Colour: cluster. Line width: lift. Drag to rearrange, "
            f"scroll to zoom, hover for numbers. Clusters shown: {parts}."
        )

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
