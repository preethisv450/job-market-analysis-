# D18 — Screenshots, README and user guide (Nishanth)

Date: 5 December 2026 · Status: **done**. There is a screenshot of every view, taken from the running app. The README has a Dashboard section, and a user guide covers every view, control and colour.

## What changed

| File | Change |
|---|---|
| `data/docs/dashboard/screenshots/` | **New.** `1-skills.png`, `2-locations-pune.png`, `3-salary-6-10.png`, `4-skill-graph.png` |
| `data/docs/dashboard/user-guide.md` | **New.** How to start it, what each view shows, how to read colours and samples, what to do when something looks wrong |
| `README.md` | A *Dashboard* section (start it, the 4 screenshots, the 3 pre-demo checks), and the dashboard files in *Repository layout* |
| `src/dashboard/app.py`, `filters.py` | Links can open a view with filters already set: `?view=Salary&exp=6-10%20(Senior)`. Used for the screenshots, and handy for the demo |
| `src/dashboard/views/skills.py` | Shorter column names in *Highest paying skills*: the screenshot showed the last column cut off |

## How the screenshots were made

Each is the real app (`streamlit run`, on the committed results), opened in headless Chrome at 1440 px wide and captured after the page finished drawing. Two show a filter at work:

| File | Shows |
|---|---|
| `1-skills.png` | Skills, no filter |
| `2-locations-pune.png` | Locations with City = Pune: Pune orange in both charts, tables narrowed to Pune |
| `3-salary-6-10.png` | Salary with Experience = 6-10: that band orange, those years shaded, its numbers as cards |
| `4-skill-graph.png` | Skill graph: network, PageRank, clusters |

Re-take them after any visual change with the same links: `?view=Skills`, `?view=Locations&city=Pune`, `?view=Salary&exp=6-10%20(Senior)`, `?view=Skill%20graph`.

## One thing the screenshots caught

The *Highest paying skills* table's last column (*vs all postings*) was cut off at 1440 px. The columns are now *stating pay*, *average pay* and *vs all*, and they fit.

## Also noticed in the Salary screenshot

In *By role*, *Data Solution Architect* shows the same ₹25.0L as its lowest, P25, median and highest pay, from 37 postings. Every one of its salary-stating postings advertises the same figure, most likely one employer posting many identical openings. It isn't a dashboard bug, but it's worth a sentence in Preethi's interpretation, because it makes that role's median look firmer than it is.

## Checks

```
python src/dashboard/test_dashboard.py  → 4 of 4 views pass, 13 of 13 feature checks pass
python src/dashboard/walkthrough.py     → 6 of 6 tasks answered correctly from the screen
```

## Next, D19

The demo script and the presentation slides.
