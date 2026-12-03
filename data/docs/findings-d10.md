# D10 — First findings: skills, locations and salary

Prepared for Nishanth, 03 December 2026. Numbers come straight from the Hive result tables; the wording is the interpretation we will carry into the report.

## What the dataset covers

The cleaned dataset holds **4,999 postings** from **25 companies** across **11 cities**, covering **15 distinct normalised roles**. Average experience asked for is **5.5 years** and the average posting lists **3.9 skills**.

Only **62%** of postings (3,113 of 4,999) state a salary. This is the single biggest constraint on the project: every salary figure below describes the disclosing minority, and the model in week 3 can only train on those rows. We treat undisclosed pay as missing, never as zero, so the averages are not dragged down by silence.

Among postings that do disclose, the median is **₹10.3L per annum** and the mean is **₹12.1L**. The mean sitting above the median is the usual right skew: a small number of senior and niche roles pull the average up, which is why the report quotes medians.

## Finding 1 — Demand concentrates on a handful of skills

The five most demanded skills are **SQL** (32.3%), **Python** (25.2%), **Java** (14.3%), **AWS** (14.3%), **REST API** (14.2%).

| Rank | Skill | Postings | % of postings | Avg salary | Avg experience |
|------|-------|----------|---------------|------------|----------------|
| 1 | SQL | 1,584 | 32.3% | ₹10.3L | 5.4 yrs |
| 2 | Python | 1,237 | 25.2% | ₹12.7L | 5.4 yrs |
| 3 | Java | 701 | 14.3% | ₹9.5L | 5.2 yrs |
| 4 | AWS | 700 | 14.3% | ₹20.3L | 5.7 yrs |
| 5 | REST API | 698 | 14.2% | ₹9.6L | 5.4 yrs |
| 6 | Agile | 563 | 11.5% | ₹10.5L | 5.4 yrs |
| 7 | Git | 561 | 11.4% | ₹11.5L | 5.2 yrs |
| 8 | Communication | 514 | 10.5% | ₹10.5L | 5.5 yrs |
| 9 | Linux | 500 | 10.2% | ₹11.8L | 5.7 yrs |
| 10 | Docker | 494 | 10.1% | ₹12.7L | 5.7 yrs |

The top ten skills account for **39% of all skill mentions** across 48 distinct skills. Demand is concentrated rather than spread evenly, which is the practical takeaway for a student deciding what to learn: a short list covers most of the market.

## Finding 2 — The best-paid skills are not the most demanded

| Skill | Postings with salary | Avg salary | Premium vs overall |
|-------|----------------------|------------|--------------------|
| Azure | 140 | ₹27.8L | +130.4% |
| Terraform | 152 | ₹27.3L | +126.1% |
| System Design | 149 | ₹27.1L | +124.7% |
| Kubernetes | 290 | ₹21.6L | +78.8% |
| AWS | 427 | ₹20.3L | +67.9% |

**Azure** pays the most on average yet ranks #47 by demand. The pattern to carry into the conclusion is that volume and price are different questions: the common skills get you shortlisted, the scarce ones get you paid. Each figure here rests on at least 30 salary-disclosing postings, so the ranking is not a single outlier.

## Finding 3 — Hiring is concentrated in a few cities

| City | Postings | % | Avg salary | Median salary | Companies |
|------|----------|---|------------|---------------|-----------|
| Bengaluru | 1,090 | 21.8% | ₹13.2L | ₹11.1L | 25 |
| Hyderabad | 680 | 13.6% | ₹12.2L | ₹10.5L | 25 |
| Pune | 633 | 12.7% | ₹11.8L | ₹9.9L | 25 |
| Mumbai | 550 | 11.0% | ₹12.4L | ₹11.3L | 25 |
| Chennai | 517 | 10.3% | ₹11.1L | ₹9.2L | 25 |
| Delhi NCR | 438 | 8.8% | ₹12.3L | ₹10.8L | 25 |
| Gurgaon | 335 | 6.7% | ₹11.9L | ₹9.5L | 25 |
| Noida | 281 | 5.6% | ₹11.6L | ₹10.7L | 25 |

**Bengaluru** leads with 21.8% of all postings, and the top three cities together hold **48%** of the market. 
It also pays the most on average (₹13.2L), so volume and pay point the same way in this dataset.

## Finding 4 — Pay rises with experience, and so does the spread

| Experience band | Postings | Median salary | P25 | P75 | Skills asked |
|-----------------|----------|---------------|-----|-----|--------------|
| 0-1 (Fresher) | 444 | ₹6.6L | ₹5.3L | ₹9.8L | 3.8 |
| 1-3 (Junior) | 795 | ₹7.8L | ₹6.3L | ₹11.2L | 3.9 |
| 3-6 (Mid) | 1,445 | ₹9.2L | ₹7.0L | ₹13.6L | 3.9 |
| 6-10 (Senior) | 1,337 | ₹11.7L | ₹9.3L | ₹17.6L | 3.8 |
| 10+ (Lead/Principal) | 686 | ₹15.9L | ₹12.2L | ₹22.6L | 3.9 |

Median pay moves from **₹6.6L** in the 0-1 (Fresher) band to **₹15.9L** in the 10+ (Lead/Principal) band, roughly **2.4x**. The interquartile range widens along the way, which says experience alone explains less at senior level: the same years of experience can mean very different pay. That is a useful warning for the week-3 model, which should not be expected to predict senior salaries as tightly as junior ones.

## Finding 5 — Role pay ranges overlap more than titles suggest

| Role | Postings | Median | P25 | P75 | Avg experience |
|------|----------|--------|-----|-----|----------------|
| Cloud Architect | 338 | ₹25.8L | ₹21.9L | ₹31.8L | 5.6 yrs |
| Ml Engineer | 329 | ₹16.8L | ₹14.3L | ₹20.1L | 5.6 yrs |
| Big Data Engineer | 325 | ₹16.9L | ₹14.1L | ₹20.2L | 5.7 yrs |
| Data Engineer | 340 | ₹14.6L | ₹12.1L | ₹18.4L | 5.3 yrs |
| Devops Engineer | 327 | ₹14.3L | ₹12.1L | ₹17.4L | 5.9 yrs |
| Data Scientist | 348 | ₹12.8L | ₹11.2L | ₹16.0L | 5.4 yrs |
| Software Engineer | 324 | ₹9.8L | ₹8.3L | ₹12.4L | 5.3 yrs |
| Backend Developer | 351 | ₹9.7L | ₹8.2L | ₹12.0L | 5.5 yrs |
| Full Stack Developer | 336 | ₹9.2L | ₹7.6L | ₹11.0L | 5.7 yrs |
| Database Administrator | 342 | ₹8.7L | ₹7.5L | ₹10.8L | 5.4 yrs |

The P25-P75 bands of neighbouring roles overlap substantially, so a title on its own is a weak predictor of pay. This is the argument for the model using experience, city and skills together rather than title alone.

## Supporting cut — industry

| Industry | Postings | Avg salary | Avg experience |
|----------|----------|------------|----------------|
| IT Services & Consulting | 668 | ₹12.1L | 5.5 yrs |
| Internet/E-commerce | 646 | ₹12.1L | 5.6 yrs |
| Manufacturing | 642 | ₹12.1L | 5.8 yrs |
| Telecom | 632 | ₹12.3L | 5.3 yrs |
| BFSI | 623 | ₹11.5L | 5.5 yrs |
| Analytics / KPO | 601 | ₹11.9L | 5.6 yrs |
| Education | 596 | ₹12.1L | 5.5 yrs |
| Healthcare | 591 | ₹12.4L | 5.1 yrs |

## What these findings cannot say

1. **Postings are not jobs.** One vacancy can be posted several times and one posting can represent several openings, so counts measure advertising activity, not headcount.
2. **Salary figures describe 62% of postings.** Companies that disclose pay may differ systematically from those that do not, which is a selection bias we cannot correct for with this data.
3. **Skills come from a dictionary we wrote.** A skill absent from `SKILL_DICTIONARY` is invisible to the counts, so the ranking reflects our dictionary as much as the market. The dictionary is in the repo and reviewable.
4. **No causal claim.** Postings asking for a skill and offering more money does not mean learning that skill raises an individual's pay.

## For Nishanth — what to put on the dashboard

- Headline cards: total postings, companies, cities, % disclosing salary, median salary.
- Bar chart: top 15 skills by posting count (Finding 1).
- Bar chart: postings and median salary by city, dual axis (Finding 3).
- Line or box plot: median salary by experience band, with P25-P75 as the band (Finding 4).
- Keep the 'salary disclosed in X% of postings' note visible next to every salary chart.

