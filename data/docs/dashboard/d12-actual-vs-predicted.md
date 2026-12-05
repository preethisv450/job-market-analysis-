# D12 — Actual against predicted salary (Nishanth)

Date: 5 December 2026 · Status: **done**. The *Predict salary* tab has a *How close the model gets* section: advertised pay against the model's prediction for postings it never trained on, plus three accuracy numbers. It reads Pragna's `salary_predictions` the moment it is loaded, and until then it shows the D5 sample with a clear note. Both cases are tested.

## What changed

| File | Change |
|---|---|
| `src/dashboard/predict.py` | `predictions()` finds the model's stored predictions; `held_out()` keeps postings with `used_in = "test"` that state pay; `accuracy()` computes the numbers below |
| `src/dashboard/charts.py` | `actual_vs_predicted(log=True)`: both axes on a log scale for real data |
| `src/dashboard/views/salary.py` | The section, its three numbers and its caption |
| `src/dashboard/test_dashboard.py` | 2 checks: without predictions, and with a stand-in |

## Where the predictions come from

1. `salary_predictions` in MongoDB: Pragna's D13 job writes one document per posting (88,089), with `predicted_salary`, an 80% range (`predicted_low`, `predicted_high`) and `used_in` (`train`, `test`, or `not used: no salary`);
2. `data/samples/salary_predictions_sample.csv`: a CSV export of it, the 2,000-row sample requested from Pragna on D2, so the chart works on a laptop without her MongoDB;
3. neither: the D5 sample chart, with the caption *Waiting for the model's predictions…*. A made-up chart is never shown as if it were the model's.

## Only held-out postings

The chart and the numbers use **only postings the model never saw while training** (`used_in = test`) that state their pay. Training postings would flatter the model, and postings without pay have nothing to compare against.

| Number | Meaning |
|---|---|
| Held-out postings | how many dots |
| Typical miss (median) | the median of \|predicted − advertised\|, in lakhs |
| Inside the 80% range | share of postings whose advertised pay falls between `predicted_low` and `predicted_high`. Pragna's D13 calibration says about 80%, and this shows whether it holds |

The caption adds the share within ±25% of the prediction. Both axes are on a log scale, because advertised pay runs from under ₹1L to over ₹1Cr, and on a linear scale most postings would sit in one corner. The dotted line is a perfect prediction.

## Checks

```
PASS  Accuracy chart without predictions: shows the sample and says so
PASS  Accuracy chart with predictions: held-out dots and metrics match

4 of 4 views pass, 11 of 11 feature checks pass.
```

The second check builds a **stand-in** `salary_predictions` in a temporary folder, for that one check only, from the 300 real postings in `data/samples/ml_features_sample.csv`. It uses their real salaries and splits, with each "prediction" set to the salary times a fixed factor from 0.6 to 1.5, and the range set to the prediction × 0.58 to × 1.83. The check confirms the chart draws exactly the 60 held-out postings, and that *Typical miss* and *Inside the 80% range* equal values computed independently from the same file.

## Hand-off

- **Pragna:** the 2,000-row export of `salary_predictions` (any columns from your D13 doc, `skills` joined with `|`) as `data/samples/salary_predictions_sample.csv`. With it, this section and D13's estimate work on any laptop.
- **Next, D13:** the form returns an estimate from these stored predictions.
