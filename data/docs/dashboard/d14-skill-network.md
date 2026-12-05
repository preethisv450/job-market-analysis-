# D14 — Interactive skill network (Nishanth)

Date: 5 December 2026 · Status: **done**. The Skill graph view draws the real skill network from `skill_nodes` and `skill_edges` (Pragna's D15 export, Preethi's D14-D15 graph) as an interactive PyVis graph: drag, zoom, hover. The smoke test checks that it shows exactly the selected skills and pairs, and that it loads nothing from the internet.

![The skill network on the real data](d14-skill-network.png)

## What changed

| File | Change |
|---|---|
| `src/dashboard/charts.py` | `network_selection()`: which skills and pairs to draw. `pyvis_network()`: the interactive page |
| `src/dashboard/views/graph.py` | The network with two controls; the D4 preview is gone |
| `src/dashboard/test_dashboard.py` | `skill_network` check: nodes, pairs, no internet |
| `data/docs/dashboard/d14-skill-network.png` | The graph on the real data, for the report |

The timeline planned dummy data "until the export is ready". The export was already in the repo (Pragna's D15: 137 skills, 3,135 pairs), so the graph went straight to real data.

## What is drawn

- **Skills:** the 40 most central by PageRank (a slider sets 20-80).
- **Pairs:** among those skills, the 150 with the highest **lift** that appear together in at least 10 postings (a slider sets 5-100). Only lift above 1 is drawn: pairs that co-occur more than their popularity alone predicts. Skills left with no pair are dropped.
- **Size** = PageRank. **Colour** = cluster, in the fixed order blue, orange, aqua. **Line width** = lift. Hovering a skill shows its cluster, PageRank and postings; hovering a line shows the postings together and the lift.

On the real data the picture shows the finding from Preethi's D15 interpretation. A dense **tech cluster** (Python, SQL, Java, AWS, Kubernetes, React …) sits on the right. A looser **sales & business cluster** (Sales, Business Development, Marketing, Customer Service …) sits on the left. **Project Management, SAP and Data Analysis** form the bridge between them. Machine Learning, the one *Data science & ML* skill central enough to make the top 40, sits at the edge of the tech cluster.

## Two fixes made while building it

- **Names were invisible.** vis.js hides labels drawn smaller than 5 px, and the zoom that fits 40 skills shrinks the default 14 px labels below that, so the first render was unlabeled dots. The labels are now 20 px with a white outline, and the draw threshold is off.
- **It needed the internet.** PyVis links Bootstrap and vis.js from CDNs by default, so the graph would go blank on a room's bad wifi. vis.js is now inlined (`cdn_resources="in_line"`) and the two Bootstrap links are removed. The test fails if the page references any `http(s)://` file.

`st.iframe` shows the page on Streamlit 1.50 and later. It replaces `components.html`, which Streamlit 1.68 warns is going away. Older versions fall back to `components.html`.

## Checks

```
PASS  Skill graph  5 sections, 0 Plotly, postings 88,089, median ₹4.2L
Real-data charts matched against the source: skills_bar, skills_scatter, city_bar, city_pay, salary_bands, salary_years, skill_network

4 of 4 views pass, 13 of 13 feature checks pass.
```

`skill_network` reads the node and edge data out of the page the app actually embedded, and compares them with `network_selection()` on `skill_nodes` and `skill_edges`: the same 40 skills and the same 150 pairs. The rendered page was also screenshotted in a headless browser and checked by eye (the image above).

## Next, D15

Every page on real data: the PageRank and feature-importance charts in Plotly, and the D15 milestone.
