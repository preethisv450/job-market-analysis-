# D13 — The form returns a salary estimate (Nishanth)

Date: 5 December 2026 · Status: **done**. A valid input on the *Predict salary* form now returns an estimated advertised salary and an 80% range, taken from the model's stored predictions (`salary_predictions`). The postings behind every estimate are listed under it. Both cases, with and without the predictions loaded, are tested.

## Why stored predictions, not the model itself

The timeline allowed either: load the saved Spark model, or read the stored predictions. This uses the stored ones:

- **The saved model lives on the cluster** (`/data/jobmarket/models/salary_model` in Pragna's HDFS). Loading it in the web page would need Spark and a JVM started in the dashboard process: several seconds per page load, and it wouldn't run on a laptop without the cluster.
- **Every posting already has the model's answer.** Pragna's D13 job predicts all 88,089 postings, with an 80% range, and stores them in `salary_predictions`. Reading them is instant, and it always agrees with the batch run and the accuracy numbers (D12), because it *is* the batch run.

## How the estimate is made: `predict.estimate()`

1. Keep postings in the **same experience band** as the input (`experience_band()`, as everywhere else). If the band has fewer than 30, use all postings and say so.
2. Rank them by similarity: **same role 3 points, same city 2 points, share of skills in common up to 2 points** (Jaccard: shared skills ÷ all skills of the two). Ties go to the closest number of years, then to `job_id`, so the same input always gives the same answer.
3. Take the **30 best**. The estimate is the **median** of their predicted salaries, and the range is the median of their 80% ranges.

On screen:

- *Estimated advertised salary* and *80% range*;
- a sentence: *The median of the model's predictions for the 30 postings most like this one: 12 with the same role, 18 in Pune, all in the 3-6 (Mid) band*;
- **The 30 postings behind this estimate**: their title, city, years, skills and predicted (and, where stated, advertised) pay. Anyone can see what the number rests on.

## When the predictions are not loaded

No number is shown. A note says the estimate needs `salary_predictions` in MongoDB or `data/samples/salary_predictions_sample.csv`. A guessed number from some other formula would look exactly like a model estimate, so there isn't one.

## Checks

```
Predict Salary (D11-D13)
PASS  Options are the model's: 219 roles, 96 cities, 132 skills
PASS  Input checks: 7 cases accepted or refused correctly
PASS  Features: experience bands and title levels as the model builds them
PASS  Form in the app: empty refused, valid accepted
PASS  Accuracy chart without predictions: shows the sample and says so
PASS  Accuracy chart with predictions: held-out dots and metrics match
PASS  Estimate without predictions: no number, says why
PASS  Estimate with predictions: median of 30 listed postings, same band

4 of 4 views pass, 13 of 13 feature checks pass.
```

The last check fills in the form as a user would (*Other*, Mumbai, Customer Service + Sales, 2.5 years) against the D12 stand-in predictions. It reads the 30 job IDs listed on screen, looks them up in the stand-in file, and confirms that:

- the estimate shown equals the median of those 30 predictions;
- the range shown equals the median of their ranges;
- all 30 are in the 1-3 (Junior) band;
- postings from Mumbai ranked in.

## D15 milestone note

*Analytics, salary prediction and skill network all on the dashboard.* The prediction side is complete. On the team's demo machine it runs on the real `salary_predictions` (Pragna's MongoDB). On other laptops it runs once the CSV sample is committed.

## Next, D14

The interactive skill network, with PyVis, on the real `skill_nodes` and `skill_edges`.
