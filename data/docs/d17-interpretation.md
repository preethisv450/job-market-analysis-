# D17 — Interpretation and limitations (Preethi)

Working notes for sections 9 and 10 of the report. Evidence is filled in;
the argument is mine to write.

## 1. The most useful finding, and to whom

EVIDENCE: Sales is the most demanded skill at 20.1% of postings, averaging
Rs 5.2L. NLP averages Rs 25.6L, 240% above market, and does not appear in the
top ten by demand. Each premium figure rests on >= 30 salary-disclosing postings.

A student entering the job market should weigh demand against earning
potential rather than chasing the highest-paying skill...
## 2. Where volume and value diverge

EVIDENCE: Bengaluru holds 17.8% of postings (15,676) with a median of Rs 4.62L.
Hyderabad pays Rs 5.50L, Pune Rs 5.00L. Remote pays most at Rs 10.1L average
across 1,727 postings. Top three cities hold 39.6% of the market.

WRITE:

## 3. Is the model useful, and for what

EVIDENCE: R2 between 0.41 and 0.47 depending on pipeline and split. MAE
Rs 2.96-3.05L against a median salary of Rs 4.2L. Trained on 32,968 of 88,089
postings. Across four runs with different seeds the winning model changed and
RMSE moved 17%, while the best-to-worst model gap within any one split stayed
under 4%.

WRITE:

## 4. What surprised me

EVIDENCE A: Python tops PageRank centrality on 4,373 postings while Sales has
12,574. Python connects to 116 of 137 other skills, Sales to 67.
EVIDENCE B: Median pay rises 7.6x from Rs 2.25L (fresher) to Rs 17L (10+ yrs),
but the interquartile range widens from Rs 1.38L to Rs 14.5L.

WRITE:

## 5. Limitations

1. Postings are not vacancies. 9,590 duplicate re-posts removed; D9 shows raw
   counts inflate skill mentions by 13.9%, unevenly, reordering the ranking.
2. 65.4% of postings disclose no salary. Every pay figure describes the
   disclosing third, and disclosing employers may differ systematically.
3. Skill counts depend on a dictionary we wrote: 139 skills, 557 spellings,
   matching 88.6% of postings. The ranking reflects the dictionary too.
4. Association is not causation.
5. One snapshot; no trend can be separated from seasonality. jobUploaded is
   relative text ("6 Days Ago") with no scrape date, so no time series.
6. Model selection in train_salary.py used the test set, which inflates the
   reported score. Pragna's D13 corrects this by selecting on cross-validated
   error first.
7. Community detection resolution is bounded by skill-list depth: postings
   average 2.07 skills, so the whole non-technical market collapsed into one
   of three clusters.

WRITE (one paragraph tying these together):
