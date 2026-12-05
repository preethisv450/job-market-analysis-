# D17 — Testing with users, and the fixes (Nishanth)

Date: 5 December 2026 · Status: **ready for testers; scripted run done, 3 issues found and fixed.** Six tasks, a feedback sheet, and a script that does the same tasks first. The scripted run answered all 6 tasks correctly from the screen and found 3 problems, all fixed below. The sessions with people go in the table at the end, filled in as they happen.

## The six tasks

Give each tester the dashboard open on the first page, and these tasks one at a time. Don't help unless they're stuck for a minute, and note where they look first.

| # | Task | Where the answer is | Answer (88,089-row data) |
|---|---|---|---|
| 1 | Which skill do employers ask for most? | Skills → top bar | Sales |
| 2 | Among cities with enough salary data, which pays best (median)? | Locations → top of *What each city pays* | Remote (6.0L), then Hyderabad (5.5L) |
| 3 | What is the median pay at 6-10 years of experience? | Sidebar *Experience* = 6-10 → card | ₹10.0L |
| 4 | What does a Data Engineer earn (median)? | Sidebar *Role* = Data Engineer → card | ₹19.2L |
| 5 | Which skill is the most central in the network? | Skill graph → top PageRank bar | Python |
| 6 | Which two skills go together most strongly? | Skill graph → first row of *Strongest skill pairings* | NumPy + Pandas |

On the demo machine with `salary_predictions` loaded, add task 7: *Estimate the pay for a Data Engineer in Pune with Python and SQL and 4 years.* The answer is whatever the form shows; note whether the tester trusts it, and whether they open the 30 postings behind it.

## The scripted run: `src/dashboard/walkthrough.py`

Before anyone tries the tasks, the script does each one as a tester would: it picks the view, sets the sidebar, and reads the answer off the screen. It then compares that answer with the one recomputed from the collections. If the script can't find an answer on screen, a person won't either.

```
python src/dashboard/walkthrough.py

PASS  1. Which skill do employers ask for most?
      Skills → top bar: Sales
PASS  2. Among cities with enough data, which pays best (median)?
      Locations → top of 'What each city pays': Remote
PASS  3. What is the median pay at 6-10 years of experience?
      Sidebar Experience = 6-10 → card: ₹10.0L
PASS  4. What does a Data Engineer earn (median)?
      Sidebar Role = Data Engineer → card: ₹19.2L
PASS  5. Which skill is the most central in the network?
      Skill graph → top PageRank bar: Python
PASS  6. Which two skills go together most strongly (10+ postings)?
      Skill graph → first row of 'Strongest skill pairings': NumPy + Pandas

6 of 6 tasks answered correctly from the screen.
```

## Issues found, and fixed

| # | Found while doing | Problem | Fix |
|---|---|---|---|
| 1 | task 5, moving the network's sliders | "Skills shown" set to 80 drew only 60 skills: the 150-pair limit ran out before every skill got a pair. The control said one number and the picture showed another. | The control is now *Most central skills to include*, and a second control sets *Strongest pairs to draw* (50-400). The caption says how many skills are drawn and how many had no pair strong enough (for example, at 80 skills and 400 pairs: 77 drawn, 3 without a pair). |
| 2 | task 6 | The old second slider (*pairs must appear together in at least 5-100 postings*) changed almost nothing. The strongest pairs among central skills all clear 100 postings, so moving it from 5 to 100 left the same 150 pairs. A control that does nothing confuses people. | Replaced by *Strongest pairs to draw* (issue 1). The 10-posting minimum stays fixed and is stated in the caption. |
| 3 | task 2 | The best-paying "city" is *Remote*, which isn't a city. A tester could fairly answer Hyderabad. | A note under the chart: *Remote is how postings without an office city are listed; it is ranked with the cities but is not one.* The answer sheet gives both. |

D16's role ranking fix (a 1-salary median topping the list) was found the same way.

## Feedback sheet

One row per tester. Ask the closing questions after the tasks.

| | Tester 1 | Tester 2 | Tester 3 |
|---|---|---|---|
| Who (classmate / non-CS friend / faculty) | | | |
| Tasks done without help (of 6) | | | |
| Task that took longest | | | |
| Where they looked first that was wrong | | | |
| "What does the grey bar mean?" Did they know? | | | |
| "What is the orange colour?" Did they know? | | | |
| One thing that confused you | | | |
| One thing you'd add | | | |
| Would you trust the salary estimate? Why? | | | |

**Issues from the sessions.** Add a row for each one, with the fix and the commit:

| # | Tester | Problem | Fix | Commit |
|---|---|---|---|---|
| | | | | |

## Checks

```
python src/dashboard/walkthrough.py   → 6 of 6 tasks answered correctly from the screen
python src/dashboard/test_dashboard.py → 4 of 4 views pass, 13 of 13 feature checks pass
python src/dashboard/audit.py          → 20 of 20 checks pass
```

## Next, D18

Screenshots of every view, the README section and a user guide.
