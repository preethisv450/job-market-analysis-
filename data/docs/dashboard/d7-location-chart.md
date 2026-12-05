# D7 — Jobs by location, and what each city pays (Nishanth)

Date: 5 December 2026 · Status: **done**. The Locations view draws two charts from real MongoDB data, and the smoke test checks both, city by city. Wiring them up found one data problem: two medians for the same city. It is fixed in the view.

## What changed

| File | Change |
|---|---|
| `src/dashboard/views/locations.py` | Postings by city and pay by city are now Plotly charts on real data. The city table carries the `reliable` flag. The D4 preview is gone |
| `src/dashboard/charts.py` | New `range_dots`: a dot at the median and a line from P25 to P75, one row per city, the x-axis starting at 0 |
| `src/dashboard/test_dashboard.py` | Real-data checks for both new charts |
| `data/docs/dashboard/d7-location-charts.png` | Both charts on the real data, for the report |

## The two charts

![Postings by city and what each city pays](d7-location-charts.png)

**Postings by city.** A horizontal bar of the top 12, 25 or 40 cities. Cities with fewer than **200 postings that state pay** are drawn grey. Their postings count, but their pay is not ranked: that is Preethi's D10 floor, carried as `reliable` in Pragna's `location_salary`. All 25 cities that pass the floor are also the 25 largest, so grey first appears when "Cities to show" is set to 40 (Ludhiana onwards). Hovering a bar shows the share of all postings, the median pay, and how many postings state pay.

A sentence under it is built from the data: *the top 12 cities hold 74% of all 88,089 postings, across 1,271 places.*

**What each city pays.** One row per ranked city (the 25 reliable ones), sorted by median. The dot is the median advertised pay. The line runs from P25 to P75, the middle half of postings, so the spread is visible as well as the middle:

| City | Median | Middle half (P25-P75) | Stating pay |
|---|---|---|---|
| Remote | ₹6.0L | ₹2.9L – ₹15.0L | 755 |
| Hyderabad | ₹5.5L | ₹3.3L – ₹14.0L | 3,168 |
| Pune | ₹5.0L | ₹3.3L – ₹10.0L | 2,730 |
| Bengaluru | ₹4.6L | ₹3.3L – ₹10.8L | 3,744 |
| … | | | |
| Lucknow | ₹2.8L | ₹2.0L – ₹5.0L | 233 |

Two cities with close medians can differ a lot higher up. Chennai and Mumbai both have a median of ₹4.0L, but Chennai's top quarter starts at ₹8.5L and Mumbai's at ₹7.0L. Delhi NCR has the same median as Navi Mumbai (₹4.25L) but a much narrower band (₹3.1L – ₹5.5L). A bar of medians alone would hide both.

## The data problem: two medians for one city

The first run of the test failed: *city_pay medians differ from location_salary*.

- `city_demand` (Preethi's Hive query) computes the median with `percentile_approx`.
- `location_salary` (Pragna's D8 Spark job) computes it exactly with `percentile`, together with exact quartiles.

The two medians differ for **695 of 1,271 cities**. Among the 25 ranked cities, two differ: Vadodara (₹3.375L against an exact ₹3.4375L) and Nashik (₹4.0L against ₹4.0625L). That is the 1.8% gap Pragna's D8 check measured. The view had been taking the median from `city_demand` and the quartiles from `location_salary`, mixing approximate and exact numbers in one row. With bad luck, that could put a dot outside its own P25-P75 line.

**Fix:** the view now takes **all pay figures from `location_salary`** (median, P25, P75 and `reliable`), and only the posting counts from `city_demand`. The test now checks that every plotted median equals `location_salary.median_salary` and lies between that city's P25 and P75. Pragna's D8 doc already recommended charting `location_salary.median_salary`. No upstream change is needed.

## Checks

```
python src/dashboard/test_dashboard.py

PASS  Skills       4 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Locations    5 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Salary       7 sections, 2 Plotly, postings 88,089, median ₹4.2L
PASS  Skill graph  5 sections, 1 Plotly, postings 88,089, median ₹4.2L
Real-data charts matched against the source: skills_bar, skills_scatter, city_bar, city_pay

4 of 4 views pass.
```

New in this run:

- `city_bar`: the 12 city names in order and their counts equal the top 12 of `city_demand`. Each bar is blue exactly when its city is `reliable` in `location_salary`.
- `city_pay`: exactly the 25 reliable cities, each median equal to the exact one, and every median between its P25 and P75.

It passes reading from MongoDB and with `--no-mongo`. Both charts were exported to an image and checked by eye.

## Hand-off

- **Preethi:** `d7-location-charts.png` is ready for the report. If the report quotes city medians, take them from `location_salary` (exact), as the dashboard now does.
- **Pragna:** nothing to change. For the record, `city_demand.median_salary` is approximate. The dashboard no longer reads it.
- **Next, D8:** the role, location and experience filters. They need `skill_city_exp_counts` (D2 request) to slice the Skills chart.
