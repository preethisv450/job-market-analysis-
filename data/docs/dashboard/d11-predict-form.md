# D11 — Predict Salary form, with input checks (Nishanth)

Date: 5 December 2026 · Status: **done**. The Salary view's *Predict salary* tab has a form for role, skills, experience and city. It refuses bad input with a clear message, and turns good input into exactly the features the model was trained on. 4 new checks pass.

## What changed

| File | Change |
|---|---|
| `src/dashboard/predict.py` | **New.** `options()` (what the form offers), `validate()` (what it accepts), `features()` (what the model would receive). D13 adds the estimate here |
| `src/dashboard/views/salary.py` | The form, its error messages, and a summary of the accepted input |
| `src/dashboard/test_dashboard.py` | 4 checks for the form, in a new *Predict Salary* section |

## The form only offers what the model knows

Every choice comes from the model's feature manifest, `data/docs/results/ml_feature_manifest.json`, written by Pragna's D11 job. That makes it impossible to ask the model about something it never saw:

| Field | Choices | From the manifest |
|---|---|---|
| Role | 218 job titles + *Other* | `categorical.title_cat`: titles common enough to get their own level |
| City | 95 cities + *Other*, most postings first | `categorical.city_cat` |
| Skills | 1 to 10 of 132 | `skills_vocab` |
| Years of experience | 0 to 40, steps of 0.5 | `exp_mid` is a number of years |

*Other* is allowed for role and city, and a note says what it means: the model groups rare titles and places together, so the estimate treats them as a group.

## Input checks

`validate()` returns either a clean input or a list of messages, shown in red above the form:

| Input | Message |
|---|---|
| nothing picked | Pick a role. · Pick a city. · Pick at least one skill. |
| -1 or 41 years | Experience must be between 0 and 40 years. |
| a skill the model doesn't know | Not in the model's skill list: … |
| 11 skills | Pick at most 10 skills; postings list 2 on average. |
| a role or city not in the list | '…' is not a role / city the model knows. |

The widgets already stop most of these: the experience box won't go below 0, and the skills box stops at 10. The checks repeat them anyway, because D13 will call `validate()` directly and a test should not depend on the widgets.

## What the model receives

A valid input becomes the model's features, built the same way the training job builds them:

| Feature | Built by | Example: Data Engineer, Pune, 4 years, Python + SQL |
|---|---|---|
| `title_cat` | the role | Data Engineer |
| `title_level` | the manifest's regex rules, in priority order (leadership → manager → lead → senior → entry) | other |
| `city_cat` | the city | Pune |
| `exp_mid`, `exp_missing` | the years | 4.0, 0 |
| `exp_band` | `experience_band()` from `src/parse_rules.py`, the same function the Hive query uses | 3-6 (Mid) |
| `skill_count`, `skills` | the skills | 2, [Python, SQL] |

The accepted input shows in green, with the band spelled out, and *What the model receives* opens the feature list as JSON. The estimate itself arrives on D13. A 🛠️ note says so.

## Checks

```
Predict Salary (D11-D13)
PASS  Options are the model's: 219 roles, 96 cities, 132 skills
PASS  Input checks: 7 cases accepted or refused correctly
PASS  Features: experience bands and title levels as the model builds them
PASS  Form in the app: empty refused, valid accepted

4 of 4 views pass, 9 of 9 feature checks pass.
```

- The form's skills and cities are exactly the manifest's.
- 7 inputs, 1 good and 6 bad, each gives exactly the expected messages.
- Experience bands at the edges (0, 0.5, 1, 3, 5.5, 6, 10 years) match `experience_band()`. Six titles get the right level; *Management Trainee* is `entry`, not `manager`, because the rule matches the whole word *manager*.
- In the running app, an empty form shows the three messages, and *Data Engineer, Pune, Python + SQL, 4 years* is accepted as *3-6 (Mid)*.

## Next, D12

The actual-against-predicted chart, ready for Pragna's `salary_predictions`.
