# D8 — Filters for role, city and experience (Nishanth)

Date: 5 December 2026 · Status: **done**. Three filters in the sidebar update the charts and tables that have the data to be split, and each view says which filters it applied and which it couldn't. All 5 filter checks pass. The Skills view's city and experience filter is built and tested, and switches on by itself when Pragna's `skill_city_exp_counts` collection is loaded.

## What changed

| File | Change |
|---|---|
| `src/dashboard/filters.py` | **New.** The three sidebar filters, and the note each view shows about which filters it applied |
| `src/dashboard/app.py` | Draws the filters (switched off since D3), and passes the choice to the view |
| `src/dashboard/charts.py` | `hbar` and `range_dots` take `highlight`: the chosen city is drawn orange, and added to the bar chart if it is outside the top N |
| `src/dashboard/views/*.py` | Each view applies the filters its data supports (table below) |
| `src/dashboard/test_dashboard.py` | 5 filter checks: set a filter in the sidebar, check that the chart or table follows |

## The filters

| Filter | Choices |
|---|---|
| Role | All roles, or one of the 50 most posted job titles (each has at least 20 postings) |
| City | All cities, or one of the 40 cities with the most postings, largest first |
| Experience | All experience, or one of the five bands: 0-1, 1-3, 3-6, 6-10, 10+ years |

## What each view can filter, and why

The data decides this. A chart can only be split by a column its collection has:

| View | Role | City | Experience |
|---|---|---|---|
| **Skills** | no: skills are not split by job title | **yes, once `skill_city_exp_counts` is loaded** | **yes, same** |
| **Locations** | role × city table (`role_city_salary`) | chosen city turns **orange** in both charts; tables narrow to it | no: no city data is split by experience |
| **Salary** | that role's median pay against all postings, and its row (`salary_by_role`) | no: no salary data here is split by city | that band's median, middle half and postings (`exp_vs_salary`) |
| **Skill graph** | no | no | no: the network is built from all postings |

**No filter is ignored silently.** When a filter is chosen, a 🔎 line under the view's title says what was applied and what wasn't, and why. For example, on Locations with a city and a band picked: *Filtered by city: **Pune**. Not applied here: experience. No city data here is split by experience.* This stops anyone screenshotting an unfiltered chart as if it were filtered.

Orange marks the chosen city. It is the second colour in the fixed order and is used only for "your selection". Blue still means a normal bar, and grey still means a small salary sample.

## The Skills filter and `skill_city_exp_counts`

On D2 I asked Pragna for `skill_city_exp_counts`: one row per skill × city × experience band, with `posting_count`, `salary_sample_size` and `avg_salary`. It is not in the repo yet. Until it is:

- the Skills view shows all postings, and the 🔎 note says the filter needs that collection;
- the test checks that the chart did **not** change. A filtered-looking chart drawn from unfiltered data would be worse than no filter.

The code that uses it is already written and tested (`filtered_skills()` in `views/skills.py`). It keeps the rows for the chosen city and band, sums the postings per skill, and weights average pay by each row's salary sample. The result has the same columns as `top_skills`, so both Skills charts take it unchanged.

To test that code before the real collection exists, the test builds a **stand-in** in a temporary folder. It splits every skill's postings over Bengaluru, Pune and Mumbai, and over two bands, so the totals equal `top_skills` exactly. It then picks Pune + 3-6 years and checks that the bar shows exactly that slice. The stand-in lives only for that one check and is never written to the repo or MongoDB.

When Pragna adds `data/docs/results/skill_city_exp_counts.csv` (or loads the collection into MongoDB), the Skills filter works with no code change. That turns check 4 below into "filtered" and check 5's stand-in no longer matters.

## Checks

```
python src/dashboard/test_dashboard.py

PASS  Skills       4 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Locations    5 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Salary       7 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Skill graph  5 sections, 1 Plotly, postings 88,089, median ₹4.2L
Real-data charts matched against the source: skills_bar, skills_scatter, city_bar, city_pay

Filters (D8)
PASS  Locations, city=Pune
PASS  Salary, experience=3-6 (Mid)
PASS  Salary, role=Data Engineer
PASS  Skills, city=Pune (collection not loaded)
PASS  Skills, city=Pune + 3-6 (with skill_city_exp_counts)

4 of 4 views pass, 5 of 5 filter checks pass.
```

Each check sets the filter in the sidebar the way a user would, runs the app, and reads what was drawn:

1. **Locations, Pune:** Pune's bar and dot are orange and every other one is blue; the city table shows one row.
2. **Salary, 3-6 years:** the band's median card reads ₹4.2L, the value in `exp_vs_salary`.
3. **Salary, Data Engineer:** the role's median card reads ₹19.2L, the value in `salary_by_role`. The card beside it shows the median for all postings, ₹4.2L.
4. **Skills, Pune, no collection:** the note names `skill_city_exp_counts`, and the bar is unchanged.
5. **Skills, Pune + 3-6, stand-in collection:** the bar shows exactly the summed slice, names and counts.

It passes reading from MongoDB and with `--no-mongo`.

## Hand-off

- **Pragna (repeat of the D2 request, now the only thing the Skills filter waits on):** `skill_city_exp_counts` with fields `skill`, `city`, `exp_band`, `posting_count`, `salary_sample_size`, `avg_salary`, committed as `data/docs/results/skill_city_exp_counts.csv`. The query is in `d2-mongodb-collections.md`. Check: summed over city and band, every skill's `posting_count` equals `top_skills`.
- **Next, D9:** the salary-by-experience chart becomes the Plotly band chart with P25-P75 whiskers, and the chosen band is highlighted.
