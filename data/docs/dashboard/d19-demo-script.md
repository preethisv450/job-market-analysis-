# D19 — Demo script and slide plan (Nishanth)

Date: 5 December 2026 · Status: **script ready; slide plan ready for the deck.** An 8-minute live demo with exact clicks, links and lines, a fallback for every failure, and the content of each slide.

## Before the demo (10 minutes before)

On the demo machine, from the repo root:

```bash
bash run_pipeline.sh --quick          # Pragna's machine: refresh MongoDB from the pipeline
python src/dashboard/check_mongo.py   # expect 17 of 17
python src/dashboard/audit.py         # expect 20 of 20
streamlit run src/dashboard/app.py
```

Open these as **browser tabs, in this order**, so each step is one click:

1. `http://localhost:8501/?view=Skills`
2. `http://localhost:8501/?view=Locations&city=Pune`
3. `http://localhost:8501/?view=Salary&exp=6-10%20(Senior)`
4. `http://localhost:8501/?view=Salary` (for Predict)
5. `http://localhost:8501/?view=Skill%20graph`

Zoom the browser to 110% so the back row can read the numbers. Close every other window and turn off notifications.

## The demo: 8 minutes

| Time | Who | Show | Say |
|---|---|---|---|
| 0:00 | Preethi | slide 1-2 | The question: which skills does the Indian job market want, where, and what do they pay? 88,089 real postings. |
| 0:45 | Pragna | slide 3 | The pipeline: HDFS → Spark cleaning → Hive + MapReduce → MLlib → GraphX → MongoDB. Three engines computed the same counts, and they agree exactly. |
| 1:45 | Nishanth | **tab 1, Skills** | "Everything on screen was computed by the batch pipeline. The dashboard only reads MongoDB, so it is instant." Point to the banner: *only 37% of postings state pay; missing is never zero.* Hover **Sales**: 15,440 postings, 20% of those listing skills. |
| 2:30 | Nishanth | Skills, scatter | "Common skills sit bottom right, best-paid top left." Hover **NLP** (₹25.6L) and **Generative AI**. "Volume and pay are different questions." |
| 3:10 | Nishanth | **tab 2, Locations (Pune)** | "Pune is orange because I filtered it." Point at the pay chart: "the dot is the median, the line is the middle half. Chennai and Mumbai have the same median, but Chennai's top quarter earns more." Mention the grey bars: small samples are not ranked. |
| 3:50 | Nishanth | **tab 3, Salary (6-10)** | "Median pay rises 7.6× from freshers to 10+ years. The biggest jump is from 3-6 to 6-10 years, where the median more than doubles to ₹10L." Point to the shaded years and the hollow points: "small samples, read loosely." |
| 4:40 | Preethi | Salary → *Predict salary* tab (tab 4) | Fill in: **Data Engineer · Pune · Python, SQL, Spark · 4 years** → *Estimate salary*. Read the estimate and range. Open *The 30 postings behind this estimate*: "it's the model's predictions for postings like this one, nothing hidden." Scroll to *How close the model gets* and *What drives the prediction*: experience is 73% of the model's decisions. |
| 6:00 | Nishanth | **tab 5, Skill graph** | Drag the network. "Tech on the right, sales on the left, Project Management and SAP bridge them." Hover **Python**, the most central skill. The strongest pairing is NumPy + Pandas: learn them together. |
| 7:00 | Preethi | slides 9-10 | Findings and limitations: advertised pay only, 37% disclosure, one dataset. |
| 7:40 | all | — | Questions. |

## If something fails

| Failure | Do | Say |
|---|---|---|
| MongoDB down | Nothing. The sidebar switches to *Data: files* and the same numbers show | "It falls back to the committed results; same numbers." |
| The predict estimate shows ⏳ (no predictions on this machine) | Show *What the model receives* and the model comparison instead | "The estimate reads the stored predictions from the cluster's MongoDB." |
| A page is slow or white | Refresh the tab (F5) | — |
| The laptop dies | Open the README on GitHub: the four screenshots are there | "These are screenshots of the same views." |
| Wifi is down | Nothing. Nothing in the dashboard needs the internet; the network graph is self-contained | — |

## Likely questions

| Question | Answer, with where to point |
|---|---|
| Why not query Hive live? | A Hive query takes tens of seconds. The batch jobs write small results to MongoDB once, and pages load instantly. |
| How do you know the numbers are right? | `audit.py`: 20 checks. City and band totals equal 88,089, Hive equals MapReduce for all 138 skills, and every sentence on screen is recomputed from MongoDB. `test_dashboard.py` checks every chart bar by bar. |
| Why median, not mean? | Pay is right-skewed: the mean is above the median in 25 of 26 experience years (Salary → year by year). |
| How good is the model? | Random Forest, R² 0.44, RMSE ₹6.7L on held-out postings. Moderate: the postings give experience, skills, city and title, but not company size or the full job description. |
| Why lift, not counts, for skill pairs? | Common skills pair with everything. Lift asks whether two skills appear together more than chance. |

## Slide plan: 10 slides

The live demo carries the middle of the talk. The slides frame it.

| # | Title | Content | Visual |
|---|---|---|---|
| 1 | Job Market & Skill Demand Analytics | team, course, date | — |
| 2 | The question | which skills, where, what pay; 88,089 Indian postings; 37% state pay | headline cards from `screenshots/1-skills.png` |
| 3 | The pipeline | HDFS → Spark → Hive/MapReduce → MLlib → GraphX → MongoDB → Streamlit; who built what | pipeline diagram |
| 4 | Checked, not assumed | 3 engines agree on every count; 20-point audit; every chart tested | the audit output |
| 5 | Skills in demand | Sales leads demand; NLP and GenAI lead pay; volume ≠ pay | `d6-skills-charts.png` |
| 6 | Where the jobs are | top 12 cities = 74% of postings; Remote and Hyderabad pay most | `d7-location-charts.png` |
| 7 | Experience and pay | 7.6× from fresher to 10+; biggest step at 6 years | `d9-salary-charts.png` |
| 8 | Predicting pay | RF, R² 0.44; experience is 73% of the decisions; estimate from 30 similar postings | Predict tab screenshot |
| 9 | How skills connect | tech vs business clusters; PM and SAP bridge; NumPy + Pandas | `d14-skill-network.png` |
| 10 | Limits and next steps | advertised pay only; 37% disclosure; one source; next: more sources, company size | — |

Speaker notes for slides 5-9 are the "Say" lines above.

## Rehearsal (D20)

Run it end to end twice with a timer, with Pragna's MongoDB, then once with MongoDB stopped to practise the fallback. Note anything that runs over in the D20 doc.
