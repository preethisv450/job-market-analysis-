"""View 4: Skill graph. Which skills are asked for together?"""

from __future__ import annotations

import streamlit as st

from filters import Filters, note
from store import load, sample
import charts
from views.common import missing, preview

TITLE = "Skill graph"
QUESTION = "Which skills are asked for together?"


def render(f: Filters = Filters()) -> None:
    note(f, applied=set(), reason="The skill network is built from all postings.")
    nodes = load("skill_nodes")
    if nodes.empty:
        missing("skill_nodes", "Run the D14-D15 skill graph step.")
        return

    st.subheader("Skill network")
    sample_nodes, source = sample("skill_nodes")
    sample_edges, _ = sample("skill_edges")
    preview("D14", "the skill network: size = PageRank, colour = cluster, "
                   "line width = lift",
            charts.network(sample_nodes, sample_edges, min_together=1),
            key="preview_network", source=source)

    st.subheader("Most central skills (PageRank)")
    a, b = st.columns([2, 3])
    with a:
        st.bar_chart(nodes.nlargest(15, "pagerank").set_index("skill")["pagerank"])
    with b:
        cols = [c for c in ["skill", "pagerank", "degree", "postings",
                            "cluster_name"] if c in nodes]
        st.dataframe(nodes.nlargest(20, "pagerank")[cols], hide_index=True)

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
