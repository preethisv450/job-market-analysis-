# D20 — Demo machine ready, rehearsal (Pragna)

6 December 2026. **Status: GO.** On the demo machine (this MacBook), every service starts from cold in under a minute, every web UI answers, and Nishanth's pre-demo check (`src/dashboard/demo_check.py`) passes all four steps with MongoDB.

The demo runs on this laptop: the dashboard reads this MongoDB, which the pipeline filled (D19 rebuilt it from scratch). This document is the machine side of the team's rehearsal: services, data, the pre-demo check, the fallback, and four problems found on the way. The timed run-throughs with the whole team (Nishanth's D20 plan, runs 1 and 2 against an 8:00 target) are still to do together.

## One command before the demo

```bash
source cluster/env.sh
python3 src/demo_ready.py          # starts what is not running, checks everything, prints READY
```

`src/demo_ready.py` (new) starts the cluster with `cluster/start_cluster.sh`, checks every service answers, starts the dashboard in the background if it is not running, and runs Nishanth's `demo_check.py`. `--cold` stops everything first, which is how it was rehearsed.

### Cold start, rehearsed

Everything stopped first, then `python3 src/demo_ready.py --cold`:

| Check | Time | Result |
|---|---:|---|
| Stop everything | 7.8 s | ok |
| Start the cluster (HDFS, YARN, both history servers, MongoDB, Kafka) | 34.7 s | ok |
| HDFS NameNode, YARN, MapReduce history, Spark history web UIs | 0.2 s | all HTTP 200 |
| MongoDB | 0.0 s | 27 collections; `headline.total_postings` = 88,089 |
| Kafka | 1.0 s | broker answers; topic `jobs-new` |
| HDFS data | 0.5 s | `/user/hive/warehouse/jobs_clean`: 9 files, 5.9 MB |
| Dashboard | 0.0 s | answers on :8501 |
| `demo_check.py` (Nishanth) | 5–9 s | **GO** (after the fixes below) |
| **Ready** | **50 s** | |

Then the final pre-demo check, with MongoDB:

```
  PASS  MongoDB collections            0.6s  17 of 17 required collections pass, 119,904 documents checked.
  PASS  Audit (collections + screen)   1.6s  20 of 20 checks pass.
  PASS  Views, charts, filters, form   3.7s  4 of 4 views pass, 13 of 13 feature checks pass.
  PASS  Demo tasks                     2.4s  6 of 6 tasks answered correctly from the screen.

GO: the dashboard shows the pipeline's numbers from MongoDB.
```

## The demo script, checked on screen

Each number the presenters say in Nishanth's `d19-demo-script.md`, opened in the five demo tabs on this machine and checked against MongoDB:

| Tab | Line in the script | On screen / in MongoDB |
|---|---|---|
| Skills | Sales: 15,440 postings, 20% of those listing skills | "Sales is asked for in 15,440 postings (20.1%)" |
| Skills | NLP ₹25.6L, Generative AI next | NLP ₹25.6L, Generative AI ₹25.1L |
| Locations (Pune) | Pune highlighted; Chennai and Mumbai share a median, Chennai's top quarter earns more | "Filtered by city: Pune"; both medians ₹4.0L, P75 ₹8.5L against ₹7.0L |
| Salary (6-10) | median rises 7.6× from freshers to 10+; ₹10L at 6-10 | "Median pay rises from ₹2.2L for freshers to ₹17.0L at 10+ years, 7.6× as much"; "Median pay, 6-10 (Senior): ₹10.0L" |
| Salary (Predict) | Random Forest, R² 0.44, RMSE ₹6.7L | chosen model Random Forest, R² 0.445, RMSE ₹6.7L (after the D20 re-run of D13) |
| Skill graph | Python the most central skill; NumPy + Pandas the strongest pairing | top PageRank: Python; top lift among pairs seen 10+ times: NumPy + Pandas (lift 327) |

Every line holds. Nishanth's `walkthrough.py` answers his six demo tasks from the screen: 6 of 6.

## Rehearsal run 3: MongoDB stopped

Nishanth's plan has one run with MongoDB stopped, to practise the fallback line. With `mongod` stopped and the dashboard left running:

| | MongoDB running | MongoDB stopped |
|---|---|---|
| Sidebar | *Data: MongoDB · jobmarket* | *Data: files · out/results/* |
| Skills headline | 88,089 postings | 88,089 postings |
| Sales | 15,440 postings (20.1%) | 15,440 postings (20.1%) |

The same numbers, as the script's line says. `bash cluster/start_cluster.sh` brought MongoDB back, and the next page load read it again.

## Before the demo: do not re-run the pipeline

Nishanth's script starts with `bash run_pipeline.sh --quick` ten minutes before the demo. Rehearsed here, it took **13.3 minutes** on the charger (12 steps, all ok, all 18 results identical to the last full run). On battery the laptop is much slower: the cleaning step took 59 s on battery and 34 s on the charger, so expect over 20 minutes. It is also not needed: HDFS and MongoDB already hold the pipeline's results, and they persist across restarts. **Plan: start the services with `python3 src/demo_ready.py` (under a minute), keep the laptop on the charger, and leave the pipeline alone on the day.** If the data ever needs rebuilding, do it the evening before.

## Problems found, and fixed

**1. The pre-demo check said NO-GO on a ready machine.** Nishanth's `test_dashboard.py` (step 3 of `demo_check.py`) crashed. Four of its checks test the screens for *data not loaded yet* or use stand-in fixtures, and were written while MongoDB had no predictions and before `skill_city_exp_counts` and the predictions sample existed (both delivered in D18). With the real data present, those checks read it instead of their fixtures. *Fixed in `src/dashboard/test_dashboard.py`:* a small helper, `_data()`, runs each of those checks with MongoDB switched off and only the files it should see; and the Salary view may show its three accuracy cards (they appear once predictions are loaded). Now 4 of 4 views and 13 of 13 feature checks pass, with MongoDB and with `--no-mongo`. **Nishanth: please review this change, it is your file.**

**2. Every pipeline refresh broke the MongoDB check.** After the rehearsal's pipeline run the check reported *GO on files: MongoDB is not ready*, wrongly: `feature_importance` had 450 documents and the committed CSV 447. D13 stored only the features with non-zero importance, and which rare features get a sliver of importance changes from fit to fit (446, 447, 450 in three runs). *Fixed in `src/salary_model.py`:* every feature of the model's input is stored, zeros included, ordered by importance then name, so the count is always 469 (the size of the D12 feature vector). D13 was re-run (8 of 8 checks pass, same model and scores) and `data/docs/results/feature_importance.csv` refreshed to match. The dashboard shows the top 15 and the experience total, so the zeros change nothing on screen.

**3. D19's fix confirmed.** The rehearsal's pipeline run left `git status` exactly as it was before the run; its report went to `out/pipeline/run_20261206_120756/pipeline.md`, not into `data/docs/`.

**4. The laptop's battery.** Twice in D19–D20 the work had to wait for the battery (3–8%). Running on battery also made the steps about 1.7× slower. On the day: charger in, before anything starts.

## For the team's rehearsal log

Rows for the table in `data/docs/dashboard/d20-final.md`, from this machine:

| Run | Date | Machine | `demo_check` | Time | What went wrong | Fixed by |
|---|---|---|---|---|---|---|
| services, cold start | 6 Dec | Pragna's MacBook | GO | 50 s to ready | `test_dashboard` crashed once the real predictions were loaded; `feature_importance` count changed after a refresh | `_data()` in the tests; D13 stores all 469 features |
| 3 (no MongoDB) | 6 Dec | Pragna's MacBook | GO on files | — | nothing: same numbers, sidebar says *Data: files* | — |

Runs 1 and 2 (the full script, timed, with all three of us) are still to do.

## On the day

```bash
# charger in; close other apps; notifications off
cd job-market-analysis-
source cluster/env.sh
python3 src/demo_ready.py              # READY in under a minute, GO from demo_check
# browser: the five tabs from d19-demo-script.md, zoom 110%
```

If something fails: `demo_ready.py` names the failing service. `bash cluster/stop_cluster.sh && python3 src/demo_ready.py` restarts everything; the dashboard keeps working from files meanwhile.

## Done in D20

| File | What |
|---|---|
| `src/demo_ready.py` (new) | start every service, check each one, run `demo_check.py`; `--cold` rehearses a cold start |
| `src/dashboard/test_dashboard.py` | the four data-state checks control their own data (for Nishanth to review) |
| `src/salary_model.py` | `feature_importance` holds every feature, a fixed 469 |
| `data/docs/results/feature_importance.csv` | refreshed from the D13 re-run, 469 rows |
| this document | |
