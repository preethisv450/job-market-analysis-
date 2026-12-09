"""
Plotly chart builders for every view (D4).

Each function takes a DataFrame with the same column names as the MongoDB
collection it will draw on D6-D15, and returns a plotly Figure. On D4 they
are fed dummy data (dummy.py); on D6 onwards the same functions get the real
collections, so the views change only the line that picks the data.

Style, from the team's dataviz rules:
- one colour per job: a single series is always SERIES[0]; clusters take the
  first three categorical slots in fixed order (three is the most that stay
  distinguishable for colour-blind readers in a scatter or network);
- grey means "do not read too much into this" (small samples), never a series;
- thin bars with rounded ends, recessive grid, one y-axis only;
- every mark has a hover tooltip; no number printed on every bar.
"""

from __future__ import annotations

import math
import re

import networkx as nx
import numpy as np
import pandas as pd
import plotly.graph_objects as go

# Categorical slots, fixed order (blue, orange, aqua). Never cycled.
SERIES = ["#257de0", "#f47230", "#00b894"]
MUTED = "#4a4f57"          # small-sample marks: recessive on the black page
PICKED = "#f47230"         # the entity chosen in a sidebar filter (D8)
GRID = "rgba(128,128,128,0.22)"
# The page is midnight navy (.streamlit/config.toml). Marker outlines and hollow points take the
# page colour, so they read as gaps, not white rings; text is light.
BG = "#0b1020"
TEXT_1 = "#e6e8eb"
TEXT_2 = "#a0a6ae"


def lakhs(value: float) -> str:
    return "n/a" if value is None or pd.isna(value) else f"₹{value / 1e5:.1f}L"


def _style(fig: go.Figure, height: int, x_title: str = "", y_title: str = "") -> go.Figure:
    """The look every chart shares."""
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=16, t=8, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(size=13),
        hoverlabel=dict(font_size=13),
        showlegend=False,
        bargap=0.35,
    )
    # automargin: room for long names like "Operations Management" and for
    # tick labels, however tight the margins above are.
    fig.update_xaxes(title=x_title, gridcolor=GRID, zeroline=False,
                     title_font=dict(color=TEXT_2), automargin=True)
    fig.update_yaxes(title=y_title, gridcolor=GRID, zeroline=False,
                     title_font=dict(color=TEXT_2), automargin=True)
    return fig


# ---------------------------------------------------------------------------
# Bars
# ---------------------------------------------------------------------------

def hbar(df: pd.DataFrame, label: str, value: str, *, top: int = 15,
         value_title: str = "", hover: dict[str, str] | None = None,
         muted: str | None = None, highlight: str | None = None) -> go.Figure:
    """
    Horizontal bar of the top N rows, largest at the top.

    hover:      extra columns for the tooltip, {column: label}.
    muted:      name of a boolean column; rows where it is False are drawn grey
                (used for cities below the salary sample-size floor).
    highlight:  a label chosen in a filter; its bar is drawn orange, and added
                at the bottom if it is not in the top N.
    """
    data = df.nlargest(top, value)
    if highlight and highlight not in set(data[label]):
        data = pd.concat([data, df[df[label] == highlight]])
    data = data.iloc[::-1]
    colors = [SERIES[0]] * len(data)
    if muted and muted in data:
        colors = [SERIES[0] if bool(ok) else MUTED for ok in data[muted]]
    if highlight:
        colors = [PICKED if name == highlight else c
                  for name, c in zip(data[label], colors)]
    if len(set(colors)) == 1:
        colors = colors[0]

    hover = hover or {}
    custom = data[list(hover)].to_numpy() if hover else None
    template = f"<b>%{{y}}</b><br>{value_title or value}: %{{x:,}}"
    for i, title in enumerate(hover.values()):
        template += f"<br>{title}: %{{customdata[{i}]}}"

    fig = go.Figure(go.Bar(
        x=data[value], y=data[label], orientation="h",
        marker=dict(color=colors, cornerradius=4),
        customdata=custom, hovertemplate=template + "<extra></extra>",
    ))
    return _style(fig, height=max(280, 26 * len(data) + 40), x_title=value_title)


def band_bar(df: pd.DataFrame, band: str, median: str, low: str, high: str,
             order: list[str], highlight: str | None = None) -> go.Figure:
    """Median per experience band, with a P25-P75 whisker on each bar."""
    data = df[df[band].isin(order)].copy()
    data[band] = pd.Categorical(data[band], order, ordered=True)
    data = data.sort_values(band)
    colors = [PICKED if str(b) == highlight else SERIES[0] for b in data[band]]

    fig = go.Figure(go.Bar(
        x=data[band].astype(str), y=data[median] / 1e5,
        marker=dict(color=colors if highlight else SERIES[0], cornerradius=4),
        error_y=dict(type="data", symmetric=False,
                     array=(data[high] - data[median]) / 1e5,
                     arrayminus=(data[median] - data[low]) / 1e5,
                     color=TEXT_2, thickness=1.5, width=6),
        customdata=np.stack([data[low] / 1e5, data[high] / 1e5], axis=-1),
        hovertemplate=("<b>%{x}</b><br>median ₹%{y:.1f}L"
                       "<br>middle half ₹%{customdata[0]:.1f}L – ₹%{customdata[1]:.1f}L"
                       "<extra></extra>"),
    ))
    return _style(fig, height=380, y_title="salary, lakhs a year")


def range_dots(df: pd.DataFrame, label: str, median: str, low: str, high: str,
               *, n: str | None = None, x_title: str = "",
               highlight: str | None = None) -> go.Figure:
    """
    One row per item: a dot at the median and a line from P25 to P75.

    Sorted with the highest median at the top. Used for pay by city, where
    the spread matters as much as the middle: two cities with the same median
    can pay their top quarter very differently.
    """
    data = df.sort_values(median).reset_index(drop=True)
    lines_x, lines_y = [], []
    for row in data.itertuples():
        lines_x += [getattr(row, low) / 1e5, getattr(row, high) / 1e5, None]
        lines_y += [getattr(row, label), getattr(row, label), None]

    extra = data[n] if n and n in data else pd.Series(0, index=data.index)
    fig = go.Figure([
        go.Scatter(x=lines_x, y=lines_y, mode="lines",
                   line=dict(color="rgba(37,125,224,0.35)", width=4),
                   hoverinfo="skip"),
        go.Scatter(
            x=data[median] / 1e5, y=data[label], mode="markers",
            marker=dict(size=[14 if c == highlight else 10 for c in data[label]],
                        color=[PICKED if c == highlight else SERIES[0]
                               for c in data[label]],
                        line=dict(width=2, color=BG)),
            customdata=np.stack([data[low] / 1e5, data[high] / 1e5, extra], axis=-1),
            hovertemplate=("<b>%{y}</b><br>median ₹%{x:.1f}L"
                           "<br>middle half ₹%{customdata[0]:.1f}L – ₹%{customdata[1]:.1f}L"
                           "<br>from %{customdata[2]:,} postings stating pay"
                           "<extra></extra>")),
    ])
    fig = _style(fig, height=max(300, 24 * len(data) + 60), x_title=x_title)
    fig.update_xaxes(range=[0, float(data[high].max()) / 1e5 * 1.05], rangemode="tozero")
    return fig


def year_lines(df: pd.DataFrame, x: str = "years_experience",
               median: str = "median_salary", mean: str = "avg_salary",
               n: str = "posting_count", *, small: int = 100,
               shade: tuple[float, float, str] | None = None) -> go.Figure:
    """
    Median and mean pay for each whole year of experience: two lines, one axis.

    Years backed by fewer than `small` salary-disclosing postings are drawn as
    hollow points, so a jump at 24 years (13 postings) is not read like one at
    5 years (2,832). `shade` marks a band chosen in the filter: (from, to, label).
    """
    data = df.sort_values(x)
    solid = data[n] >= small
    fig = go.Figure()
    for col, name, color, dash in ((median, "median", SERIES[0], "solid"),
                                   (mean, "mean", SERIES[1], "dot")):
        fig.add_trace(go.Scatter(
            x=data[x], y=data[col] / 1e5, mode="lines+markers", name=name,
            line=dict(color=color, width=2, dash=dash),
            marker=dict(size=8, color=[color if s else BG for s in solid],
                        line=dict(width=2, color=color)),
            customdata=data[n],
            hovertemplate=(f"<b>%{{x}} years</b><br>{name} ₹%{{y:.1f}}L"
                           "<br>from %{customdata:,} postings stating pay<extra></extra>")))
        last = data.iloc[-1]
        fig.add_annotation(x=last[x], y=last[col] / 1e5, text=name, showarrow=False,
                           xanchor="left", xshift=8, font=dict(color=TEXT_2, size=12))
    if shade:
        lo, hi, label = shade
        fig.add_vrect(x0=lo, x1=hi, fillcolor=PICKED, opacity=0.10, line_width=0,
                      annotation_text=label, annotation_position="top left",
                      annotation_font=dict(color=TEXT_2, size=12))
    fig = _style(fig, height=400, x_title="years of experience asked for",
                 y_title="advertised pay, lakhs a year")
    fig.update_layout(showlegend=True, legend=dict(orientation="h", y=1.08, x=0))
    return fig


# ---------------------------------------------------------------------------
# Scatters
# ---------------------------------------------------------------------------

def demand_vs_pay(df: pd.DataFrame, label: str = "skill",
                  demand: str = "posting_count", pay: str = "avg_salary",
                  n: str = "salary_sample_size", min_n: int = 30,
                  named: list[str] | None = None) -> go.Figure:
    """
    Each skill as a dot: how often it is asked for against what it pays.

    Skills with fewer than min_n salary-disclosing postings are left out, so
    one outlier salary cannot put a rare skill at the top. `named` skills get
    their name printed next to the dot; every dot has a hover tooltip.
    """
    data = df.dropna(subset=[pay])
    data = data[data[n] >= min_n] if n in data else data
    named = set(named or [])
    sample = data[n] if n in data else pd.Series(0, index=data.index)
    fig = go.Figure(go.Scatter(
        x=data[demand], y=data[pay] / 1e5,
        mode="markers+text" if named else "markers",
        marker=dict(size=9, color=SERIES[0], opacity=0.8,
                    line=dict(width=1.5, color=BG)),
        text=[s if s in named else "" for s in data[label]],
        textposition="top center", textfont=dict(size=11, color=TEXT_2),
        customdata=np.stack([data[label], sample], axis=-1),
        hovertemplate=("<b>%{customdata[0]}</b><br>postings %{x:,}"
                       "<br>average pay ₹%{y:.1f}L"
                       "<br>from %{customdata[1]:,} postings stating pay"
                       "<extra></extra>"),
    ))
    fig = _style(fig, height=460, x_title="postings asking for the skill (log scale)",
                 y_title="average advertised pay, lakhs")
    fig.update_xaxes(type="log", dtick=1)
    return fig


def actual_vs_predicted(df: pd.DataFrame, actual: str = "advertised_salary",
                        predicted: str = "predicted_salary", *,
                        log: bool = False) -> go.Figure:
    """
    Held-out postings: advertised pay against the model's prediction.

    log=True puts both axes on a log scale: advertised pay runs from under
    ₹1L to over ₹1Cr, and on a linear scale everything below ₹10L, most
    postings, is squashed into one corner.
    """
    data = df.dropna(subset=[actual, predicted])
    top = float(max(data[actual].max(), data[predicted].max())) / 1e5 * 1.05
    low = float(min(data[actual].min(), data[predicted].min())) / 1e5 * 0.95 if log else 0
    fig = go.Figure([
        go.Scatter(x=[low, top], y=[low, top], mode="lines",
                   line=dict(color=TEXT_2, width=1.5, dash="dot"),
                   hoverinfo="skip", name="perfect prediction"),
        go.Scatter(x=data[actual] / 1e5, y=data[predicted] / 1e5, mode="markers",
                   marker=dict(size=8, color=SERIES[0], opacity=0.6,
                               line=dict(width=1, color=BG)),
                   hovertemplate=("advertised ₹%{x:.1f}L<br>predicted ₹%{y:.1f}L"
                                  "<extra></extra>")),
    ])
    fig = _style(fig, height=420, x_title="advertised salary, lakhs",
                 y_title="predicted salary, lakhs")
    fig.add_annotation(x=math.log10(top * 0.97) if log else top * 0.97,
                       y=math.log10(top * 0.97) if log else top * 0.97,
                       text="perfect prediction", showarrow=False, xanchor="right",
                       yanchor="bottom", font=dict(color=TEXT_2, size=12))
    if log:
        fig.update_xaxes(type="log", title="advertised salary, lakhs (log scale)")
        fig.update_yaxes(type="log", title="predicted salary, lakhs (log scale)")
    return fig


# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------

def network(nodes: pd.DataFrame, edges: pd.DataFrame, *, top_nodes: int = 40,
            max_edges: int = 150, min_together: int = 10,
            labels: int = 20) -> go.Figure:
    """
    Skill network: node size = PageRank, colour = cluster, edge width = lift.

    Shows the top_nodes skills by PageRank and, among them, the max_edges
    pairs with the highest lift that appear together in at least min_together
    postings. Restricting to central skills first keeps the picture readable:
    the highest-lift pairs overall are mostly rare niche pairs that scatter
    into small islands. Names are printed on the `labels` biggest nodes; the
    rest show on hover. D14 swaps this static Plotly drawing for an
    interactive PyVis graph with the same filters.
    """
    core = nodes.nlargest(top_nodes, "pagerank")
    keep = set(core["skill"])
    kept = edges[edges["skill_a"].isin(keep) & edges["skill_b"].isin(keep)
                 & (edges["cooccurrence"] >= min_together) & (edges["lift"] > 1)]
    kept = kept.nlargest(max_edges, "lift")

    graph = nx.Graph()
    graph.add_nodes_from(core["skill"])
    for row in kept.itertuples():
        graph.add_edge(row.skill_a, row.skill_b, lift=row.lift)
    graph.remove_nodes_from([n for n in list(graph) if graph.degree(n) == 0])
    pos = nx.spring_layout(graph, seed=7, weight="lift",
                           k=1.6 / math.sqrt(max(len(graph), 1)), iterations=200)

    traces = []
    max_lift = max((d["lift"] for _, _, d in graph.edges(data=True)), default=1)
    for a, b, d in graph.edges(data=True):
        traces.append(go.Scatter(
            x=[pos[a][0], pos[b][0]], y=[pos[a][1], pos[b][1]], mode="lines",
            line=dict(width=0.5 + 2.5 * d["lift"] / max_lift,
                      color="rgba(128,128,128,0.35)"),
            hoverinfo="skip", showlegend=False))

    shown = core[core["skill"].isin(graph.nodes)].copy()
    named = set(shown.nlargest(labels, "pagerank")["skill"])
    for i, cid in enumerate(sorted(shown["cluster_id"].unique())):
        part = shown[shown["cluster_id"] == cid]
        traces.append(go.Scatter(
            x=[pos[s][0] for s in part["skill"]], y=[pos[s][1] for s in part["skill"]],
            mode="markers+text",
            text=[s if s in named else "" for s in part["skill"]],
            textposition="top center", textfont=dict(size=11),
            marker=dict(size=10 + 34 * part["pagerank"] / shown["pagerank"].max(),
                        color=SERIES[i] if i < len(SERIES) else MUTED,
                        line=dict(width=2, color=BG)),
            name=str(part["cluster_name"].iloc[0]),
            customdata=np.stack([part["skill"], part["pagerank"],
                                 part["cluster_name"]], axis=-1),
            hovertemplate=("<b>%{customdata[0]}</b><br>PageRank %{customdata[1]:.4f}"
                           "<br>%{customdata[2]}<extra></extra>")))

    fig = _style(go.Figure(traces), height=560)
    fig.update_layout(showlegend=True, legend=dict(orientation="h", y=-0.02))
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False)
    return fig


# ---------------------------------------------------------------------------
# Interactive network (D14)
# ---------------------------------------------------------------------------

NETWORK_SKILLS, NETWORK_PAIRS = 30, 60     # what the Skill graph opens on: readable at a glance


def network_selection(nodes: pd.DataFrame, edges: pd.DataFrame, *,
                      top_nodes: int = NETWORK_SKILLS,
                      min_together: int = 10, max_edges: int = NETWORK_PAIRS
                      ) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Which skills and pairs to draw: the top_nodes skills by PageRank, and among
    them the max_edges pairs with the highest lift seen together in at least
    min_together postings (lift > 1 only: pairs that co-occur more than chance).
    Skills left with no pair are dropped. Shared by the Plotly and PyVis views.
    """
    core = nodes.nlargest(top_nodes, "pagerank")
    keep = set(core["skill"])
    kept = edges[edges["skill_a"].isin(keep) & edges["skill_b"].isin(keep)
                 & (edges["cooccurrence"] >= min_together) & (edges["lift"] > 1)]
    kept = kept.nlargest(max_edges, "lift")
    linked = set(kept["skill_a"]) | set(kept["skill_b"])
    return core[core["skill"].isin(linked)], kept


def pyvis_network(nodes: pd.DataFrame, edges: pd.DataFrame, *,
                  top_nodes: int = NETWORK_SKILLS,
                  min_together: int = 10, max_edges: int = NETWORK_PAIRS,
                  height: int = 620, highlight: set[str] | None = None) -> tuple[str, dict]:
    """
    The skill network as an interactive PyVis page: drag, zoom, hover.

    Node size = PageRank, colour = cluster (fixed order: blue, orange, aqua),
    edge width = lift, tooltip = the numbers. Returns (html, stats). The
    vis.js library is inlined, and pyvis's two Bootstrap links are removed,
    so the graph draws with no internet: the demo room's wifi can't break it.

    highlight: skills to pick out (the user's resume skills, from Career fit):
    they get a thick white ring and every other skill is faded, so "where do
    my skills sit?" can be read at a glance.
    """
    from pyvis.network import Network

    shown, kept = network_selection(nodes, edges, top_nodes=top_nodes,
                                    min_together=min_together, max_edges=max_edges)
    clusters = sorted(shown["cluster_id"].unique())
    colour = {cid: SERIES[i] if i < len(SERIES) else MUTED for i, cid in enumerate(clusters)}
    top_pr = float(shown["pagerank"].max()) if not shown.empty else 1.0

    net = Network(height=f"{height}px", width="100%", bgcolor=BG,
                  font_color=TEXT_1, cdn_resources="in_line")
    for row in shown.itertuples():
        mine = bool(highlight) and row.skill in highlight
        fill = colour[row.cluster_id] if (not highlight or mine) else colour[row.cluster_id] + "40"
        net.add_node(row.skill, label=row.skill,
                     color={"background": fill, "border": "#ffffff" if mine else fill},
                     borderWidth=4 if mine else 1,
                     font={"color": TEXT_1 if (not highlight or mine) else TEXT_2},
                     size=10 + 30 * row.pagerank / top_pr,
                     title=(f"{row.skill}{' (on your resume)' if mine else ''}\n"
                            f"{row.cluster_name}\nPageRank {row.pagerank:.4f}"
                            f"\n{int(row.postings):,} postings"))
    top_lift = float(kept["lift"].max()) if not kept.empty else 1.0
    for row in kept.itertuples():
        net.add_edge(row.skill_a, row.skill_b, value=float(row.lift),
                     width=0.5 + 4 * row.lift / top_lift, color="rgba(128,128,128,0.45)",
                     title=(f"{row.skill_a} + {row.skill_b}\n{int(row.cooccurrence):,} "
                            f"postings together\nlift {row.lift:.2f}"))
    # Labels: vis.js hides any label drawn smaller than 5 px, and the zoom that
    # fits 40 skills on screen shrinks 14 px labels below that, so the graph
    # showed dots with no names. A 20 px font and no draw threshold fix it.
    net.set_options("""{
      "nodes": {"font": {"size": 20, "color": "%s", "strokeWidth": 3,
                         "strokeColor": "%s"},
                "scaling": {"label": {"drawThreshold": 1}}},
      "edges": {"smooth": {"type": "continuous"}},
      "interaction": {"hover": true, "tooltipDelay": 100},
      "physics": {"barnesHut": {"gravitationalConstant": -9000,
                                "centralGravity": 0.4, "springLength": 120},
                  "stabilization": {"iterations": 300}}
    }""" % (TEXT_1, BG))
    html = _frameless(net.generate_html())
    for tag in re.findall(r'<(?:link|script)[^>]+(?:href|src)="https?://[^"]+"[^>]*>(?:</script>)?',
                          html):
        html = html.replace(tag, "")
    stats = {"skills": len(shown), "pairs": len(kept),
             "clusters": {str(n): int((shown["cluster_name"] == n).sum())
                          for n in shown["cluster_name"].unique()},
             "colours": {str(n): colour[c] for n, c in
                         shown.drop_duplicates("cluster_id")[["cluster_name", "cluster_id"]]
                         .itertuples(index=False)},
             "highlighted": sorted(set(shown["skill"]) & set(highlight or ()))}
    return html, stats


def _frameless(html: str) -> str:
    """pyvis draws a light-grey border round the graph; on the navy page it
    looked like a stray white box."""
    html = html.replace("border: 1px solid lightgray;", "border: none;")
    # A graph drawn inside a hidden tab is laid out at zero width and ends up
    # squashed into a corner; when the tab opens, the frame resizes: re-fit then.
    refit = ("<script>window.addEventListener('resize', function () {"
             " if (typeof network !== 'undefined') { network.redraw(); network.fit(); } });"
             "</script></body>")
    return html.replace("</body>", refit, 1)


HAVE, NEED, EXTRA = SERIES[2], "#f59e0b", "#64748b"   # green, amber, slate


def career_network(mine: list[str], target: pd.DataFrame, edges: pd.DataFrame, *,
                   min_together: int = 10, max_edges: int = 40,
                   height: int = 520) -> tuple[str, dict]:
    """
    Your skills and the target job's skills on one map (Career fit).

    Nodes: the target's core skills (green with a ring if you have them, amber
    if missing; size = points in the match score) plus your other skills
    (slate). Lines: pairs seen together in 10+ postings more often than chance
    (lift > 1), so a line from a green skill to an amber one reads as "this
    skill you have is a stepping stone to that one". Same offline PyVis page
    as the Skill graph.
    """
    from pyvis.network import Network

    have = set(mine)
    core = target[["skill", "points"]].copy()
    need = set(core["skill"])
    extra = sorted(have - need)
    keep = need | set(extra)
    kept = edges[edges["skill_a"].isin(keep) & edges["skill_b"].isin(keep)
                 & (edges["skill_a"].isin(need) | edges["skill_b"].isin(need))
                 & (edges["cooccurrence"] >= min_together) & (edges["lift"] > 1)]
    kept = kept.nlargest(max_edges, "lift")          # every line touches a job skill
    linked = set(kept["skill_a"]) | set(kept["skill_b"])
    extra = [s for s in extra if s in linked]       # only your skills that connect

    net = Network(height=f"{height}px", width="100%", bgcolor=BG,
                  font_color=TEXT_1, cdn_resources="in_line")
    top = float(core["points"].max()) if not core.empty else 1.0
    for row in core.itertuples():
        ok = row.skill in have
        c = HAVE if ok else NEED
        net.add_node(row.skill, label=("✓ " if ok else "+ ") + row.skill,
                     color={"background": c, "border": "#ffffff" if ok else c},
                     borderWidth=3 if ok else 1, size=12 + 12 * row.points / top,
                     title=(f"{row.skill}\n" + ("You have it" if ok else "Missing")
                            + f"\nWorth {row.points:.0f} points of the match"))
    for sk in extra:
        net.add_node(sk, label=sk, color={"background": EXTRA, "border": EXTRA}, size=10,
                     title=f"{sk}\nOn your resume, not asked for by this job")
    for row in kept.itertuples():
        bridge = ((row.skill_a in have) != (row.skill_b in have))
        net.add_edge(row.skill_a, row.skill_b, value=float(row.lift),
                     width=1 + 3 * min(row.lift, 20) / 20,
                     color="rgba(34,211,238,0.75)" if bridge else "rgba(148,163,184,0.35)",
                     title=(f"{row.skill_a} + {row.skill_b}\n{int(row.cooccurrence):,} "
                            f"postings together\n{row.lift:.1f}× more often than chance"))
    net.set_options("""{
      "nodes": {"font": {"size": 18, "color": "%s", "strokeWidth": 3,
                         "strokeColor": "%s"},
                "scaling": {"label": {"drawThreshold": 1}}},
      "edges": {"smooth": {"type": "continuous"}},
      "interaction": {"hover": true, "tooltipDelay": 100},
      "physics": {"barnesHut": {"gravitationalConstant": -16000,
                                "centralGravity": 0.3, "springLength": 220,
                                "avoidOverlap": 0.6},
                  "stabilization": {"iterations": 300}}
    }""" % (TEXT_1, BG))
    html = _frameless(net.generate_html())
    for tag in re.findall(r'<(?:link|script)[^>]+(?:href|src)="https?://[^"]+"[^>]*>(?:</script>)?',
                          html):
        html = html.replace(tag, "")
    bridges = kept[(kept["skill_a"].isin(have)) != (kept["skill_b"].isin(have))]
    steps = {}
    for row in bridges.sort_values("lift", ascending=False).itertuples():
        gap, known = ((row.skill_b, row.skill_a) if row.skill_a in have
                      else (row.skill_a, row.skill_b))
        if gap in need and gap not in steps:
            steps[gap] = (known, float(row.lift))
    return html, {"have": sorted(need & have), "need": sorted(need - have),
                  "extra": extra, "pairs": len(kept), "bridges": steps}
