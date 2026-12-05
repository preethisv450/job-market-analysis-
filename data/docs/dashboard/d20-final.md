# D20 — Final: demo ready, rehearsal (Nishanth)

Date: 5 December 2026 · Status: **ready for rehearsal.** One command, `demo_check.py`, says GO or NO-GO before the demo. The rehearsal log below is filled in during the team's run-throughs.

Milestone D20 (timeline): *Final demo ready: dashboard + report + presentation.*

## Pre-demo check: `src/dashboard/demo_check.py`

```bash
python src/dashboard/demo_check.py
```

It runs the four checks built over the 20 days and prints one line each:

| Step | Script | Passes when |
|---|---|---|
| 1 | `check_mongo.py` (D2) | 17 of 17 dashboard collections are in MongoDB with the right fields and counts |
| 2 | `audit.py` (D10) | 20 of 20: the collections agree with each other, and every number on screen matches them |
| 3 | `test_dashboard.py` (D3-D15) | 4 of 4 views, 9 real-data charts, 13 feature checks (filters, Predict form) |
| 4 | `walkthrough.py` (D17) | 6 of 6 demo tasks answered correctly from the screen |

**GO** when all four pass. If MongoDB isn't running, step 1 fails, steps 2-4 run on the committed files, and the verdict is **GO on files**, with the two commands that bring MongoDB back. The dashboard works either way (D3 fallback). Run in this workspace without MongoDB:

```
Pre-demo check

  FAIL  MongoDB collections            3.6s  Windows: check the service with  Get-Service MongoDB
  PASS  Audit (collections + screen)   1.8s  20 of 20 checks pass.
  PASS  Views, charts, filters, form   5.1s  4 of 4 views pass, 13 of 13 feature checks pass.
  PASS  Demo tasks                     2.7s  6 of 6 tasks answered correctly from the screen.

GO on files: MongoDB is not ready, but the dashboard works from data/docs/results/. ...
```

On Nishanth's laptop, with MongoDB loaded (D2), all four should pass and print **GO**.

## Rehearsal plan

From `d19-demo-script.md`:

1. **Run 1:** full script with Pragna's MongoDB, timed. Target 8:00.
2. **Run 2:** the same, after fixing anything from run 1.
3. **Run 3:** stop MongoDB first and practise the fallback line. The sidebar should say *Data: files*, with the same numbers.

## Rehearsal log

| Run | Date | Machine | `demo_check` | Time | What went wrong | Fixed by |
|---|---|---|---|---|---|---|
| 1 | | | | | | |
| 2 | | | | | | |
| 3 (no MongoDB) | | | | | | |

## The 20 days

| Day | Delivered | Doc |
|---|---|---|
| D1 | Repo flow, wireframes of the four views | `d1-repo-and-wireframes.md` |
| D2 | MongoDB on Windows, collection design, `check_mongo.py`; boolean loading bug fixed | `d2-mongodb-collections.md` |
| D3 | Skeleton: sidebar, four views, fallback to committed results, smoke test | `d3-dashboard-skeleton.md` |
| D4 | Plotly chart builders on dummy data | `d4-plotly-previews.md` |
| D5 | Charts read sample documents from MongoDB | `d5-charts-read-mongodb.md` |
| D6 | Skills charts on real data | `d6-skills-chart.md` |
| D7 | Location charts; approximate vs exact medians found and fixed | `d7-location-chart.md` |
| D8 | Role, city and experience filters | `d8-filters.md` |
| D9 | Salary by experience charts | `d9-salary-chart.md` |
| D10 | Milestone audit, 20 checks | `d10-milestone.md` |
| D11 | Predict Salary form and input checks | `d11-predict-form.md` |
| D12 | Actual vs predicted, held-out only | `d12-actual-vs-predicted.md` |
| D13 | Salary estimate from stored predictions | `d13-salary-estimate.md` |
| D14 | Interactive PyVis skill network, offline-safe | `d14-skill-network.md` |
| D15 | Milestone: every page on real data | `d15-milestone.md` |
| D16 | Polish; role ranking floor | `d16-polish.md` |
| D17 | User-test tasks, walkthrough, 3 fixes | `d17-user-testing.md` |
| D18 | Screenshots, README section, user guide | `d18-screenshots-and-guide.md`, `user-guide.md` |
| D19 | Demo script, failure plan, slide plan | `d19-demo-script.md` |
| D20 | `demo_check.py`, rehearsal plan | this file |

## Still open

These are data the dashboard is built and tested for, but that isn't in the repo yet. Each one is visible on screen, never faked:

| Waiting for | From | Unlocks | Without it |
|---|---|---|---|
| `skill_city_exp_counts` | Pragna (D2 request) | Skills view's city/experience filter | Skills shows all postings and says why |
| `salary_predictions` sample CSV | Pragna (D2 request) | Predict estimate and accuracy chart on any laptop | Works on the demo machine with her MongoDB; elsewhere shows ⏳ |
| User-test sessions | Nishanth + 3 testers | the D17 feedback table | the scripted walkthrough passes; the human table is empty |
| The slide deck | team | the presentation | the 10-slide plan is in `d19-demo-script.md` |
