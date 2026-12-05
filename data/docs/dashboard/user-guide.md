# Dashboard user guide

*Job Market & Skill Demand Analytics* — what each view shows, how to use it, and how to read it.

## Start it

```bash
pip install -r requirements.txt
python src/load_results.py --results data/docs/results   # once, if MongoDB is installed
streamlit run src/dashboard/app.py
```

It opens at `http://localhost:8501`. Without MongoDB it still works, reading the result files committed in `data/docs/results/`. The bottom of the sidebar says which source is in use (*Data: MongoDB · jobmarket* or *Data: files · data/docs/results/*).

**Links that open a view directly:** add `?view=Locations`, `?view=Salary` or `?view=Skill%20graph`, and optionally a filter: `&city=Pune`, `&exp=6-10%20(Senior)`, `&role=Data%20Engineer`. These are handy for the demo.

## On every view

- **Four cards:** postings (88,089), companies, cities, and the median advertised salary (₹4.2L).
- **The blue banner:** salary figures describe only the ~37% of postings that state pay. A posting that doesn't state pay counts as missing, never as zero.
- **Colours:** **blue** is data, **orange** is the thing you picked in a filter, **grey** is a small sample (read it loosely).
- **Hover** any bar, dot or line for its exact numbers.

## Filters (sidebar)

| Filter | Choices |
|---|---|
| Role | the 50 most posted job titles |
| City | the 40 cities with the most postings |
| Experience | 0-1, 1-3, 3-6, 6-10, 10+ years |

Not every view can be split by every filter. When you pick one, a 🔎 line under the title says what was applied and what wasn't, and why. Nothing is ignored silently.

## Skills

*Which skills do employers ask for, and which of them pay?*

- **Most demanded skills:** postings per skill. Use *Skills to show* for 10-40.
- **Highest paying skills:** average advertised pay, for skills with at least 30 postings stating pay.
- **Demand against pay:** one dot per skill. Bottom right means common and ordinary pay; top left means rare and well paid.

*Spellings are merged: JS, Java Script and JavaScript count as one skill.*

## Locations

*Where is the hiring, and what does each city pay?*

- **Postings by city:** the top 12, 25 or 40 cities. Grey cities have fewer than 200 postings stating pay, so their pay isn't ranked.
- **What each city pays:** for the 25 cities with enough data, the dot is the median and the line is the middle half of postings (P25 to P75). A long line means pay varies a lot there.
- **City filter:** the city turns orange in both charts, and the tables narrow to it.
- *Remote* is how postings with no office city are listed. It's ranked with the cities, but it isn't one.

## Salary

*How does pay grow with experience, and what would a job pay?*

**Tab: Salary by experience**

- **By band:** the bar is the median, and the whisker is the middle half. Pick a band in the sidebar to highlight it and see its numbers.
- **Year by year:** median (solid) and mean (dotted). Hollow points rest on fewer than 100 salaries.
- **By role:** the 15 best-paid roles among those with 20+ salaries. Pick a role in the sidebar to see that role.

**Tab: Predict salary**

1. Pick a **role**, a **city**, 1-10 **skills** and the **years of experience**, then press **Estimate salary**. Only values the model was trained on are offered.
2. The estimate is the **median of the model's predictions for the 30 most similar postings**: same experience band, ranked by same role, same city and shared skills. The **80% range** is the median of their ranges. Open *The 30 postings behind this estimate* to see them.
3. **How close the model gets:** advertised against predicted pay, for postings the model never trained on, with the typical miss and how often the real pay falls inside the 80% range.

*The model predicts **advertised** pay for postings that state it. It is not a salary recommendation.*

If the model's predictions aren't loaded on the machine, the tab says so and shows no number.

## Skill graph

*Which skills are asked for together?*

- **Skill network:** drag nodes, scroll to zoom, hover for numbers. Size is PageRank, colour is cluster, and line width is lift (how much more often two skills appear together than chance). *Most central skills to include* and *Strongest pairs to draw* change how much is shown.
- **Most central skills (PageRank):** central means linked to other well-linked skills, not just common.
- **Skill clusters:** the three communities found in the data (tech, sales & marketing, data science & ML).
- **Strongest skill pairings:** pairs ranked by lift, with a minimum for how often they appear together.

## When something looks wrong

| You see | Do |
|---|---|
| *No results found* | `python src/load_results.py --results data/docs/results`, or run from the repo root |
| *Data: files* when you expected MongoDB | Windows: `Get-Service MongoDB` should say Running; then reload the page |
| ⚠️ *No `…` data yet* | That collection isn't loaded; the message names the step that makes it |
| A number you doubt | `python src/dashboard/audit.py` checks every number on screen against MongoDB |
