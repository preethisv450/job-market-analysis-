# D10 — First findings: skills, locations and salary

Prepared for Nishanth, 03 December 2026. Numbers come straight from the Hive result tables; the wording is the interpretation we will carry into the report.

## What the dataset covers

The cleaned dataset holds **88,171 postings** from **18,561 companies** across **1,273 cities**, covering **52,500 distinct normalised roles**. Average experience asked for is **5.8 years** and the average posting lists **2.1 skills**.

Only **37%** of postings (32,973 of 88,171) state a salary. This is the single biggest constraint on the project: every salary figure below describes the disclosing minority, and the model in week 3 can only train on those rows. We treat undisclosed pay as missing, never as zero, so the averages are not dragged down by silence.

Among postings that do disclose, the median is **₹4.2L per annum** and the mean is **₹7.5L**. The mean sitting above the median is the usual right skew: a small number of senior and niche roles pull the average up, which is why the report quotes medians.

## Finding 1 — Demand concentrates on a handful of skills

The five most demanded skills are **Sales** (20.1%), **Customer Service** (10.6%), **Operations Management** (8.7%), **Business Development** (8.3%), **SAP** (8.1%).

| Rank | Skill | Postings | % of postings | Avg salary | Avg experience |
|------|-------|----------|---------------|------------|----------------|
| 1 | Sales | 15,427 | 20.1% | ₹5.2L | 4.6 yrs |
| 2 | Customer Service | 8,172 | 10.6% | ₹3.4L | 3.3 yrs |
| 3 | Operations Management | 6,698 | 8.7% | ₹7.7L | 6.1 yrs |
| 4 | Business Development | 6,396 | 8.3% | ₹5.8L | 4.7 yrs |
| 5 | SAP | 6,235 | 8.1% | ₹11.0L | 7.4 yrs |
| 6 | Marketing | 5,698 | 7.4% | ₹5.4L | 4.7 yrs |
| 7 | Banking | 5,640 | 7.3% | ₹6.0L | 4.8 yrs |
| 8 | Communication | 5,045 | 6.6% | ₹3.7L | 3.1 yrs |
| 9 | Project Management | 4,876 | 6.3% | ₹13.9L | 7.8 yrs |
| 10 | Recruitment | 4,609 | 6.0% | ₹5.7L | 5.1 yrs |

The top ten skills account for **38% of all skill mentions** across 138 distinct skills. Demand is concentrated rather than spread evenly, which is the practical takeaway for a student deciding what to learn: a short list covers most of the market.

## Finding 2 — The best-paid skills are not the most demanded

| Skill | Postings with salary | Avg salary | Premium vs overall |
|-------|----------------------|------------|--------------------|
| NLP | 49 | ₹25.6L | +239.6% |
| Generative AI | 115 | ₹25.1L | +231.8% |
| PyTorch | 32 | ₹23.3L | +208.5% |
| TensorFlow | 41 | ₹22.6L | +199.3% |
| Go | 71 | ₹22.4L | +196.2% |

**NLP** pays the most on average yet ranks #86 by demand. The pattern to carry into the conclusion is that volume and price are different questions: the common skills get you shortlisted, the scarce ones get you paid. Each figure here rests on at least 30 salary-disclosing postings, so the ranking is not a single outlier.

## Finding 3 — Hiring is concentrated in a few cities

| City | Postings | % | Avg salary | Median salary | Companies |
|------|----------|---|------------|---------------|-----------|
| Bengaluru | 15,676 | 17.8% | ₹8.8L | ₹4.6L | 3,456 |
| Hyderabad | 11,091 | 12.6% | ₹10.0L | ₹5.5L | 2,571 |
| Pune | 8,190 | 9.3% | ₹8.3L | ₹5.0L | 2,383 |
| Chennai | 5,990 | 6.8% | ₹7.4L | ₹4.0L | 1,974 |
| Mumbai | 5,907 | 6.7% | ₹6.3L | ₹4.0L | 1,851 |
| Gurgaon | 4,908 | 5.6% | ₹7.6L | ₹4.5L | 1,718 |
| Noida | 4,798 | 5.4% | ₹6.3L | ₹4.1L | 1,801 |
| Ahmedabad | 2,383 | 2.7% | ₹5.6L | ₹3.6L | 1,091 |

**Bengaluru** leads with 17.8% of all postings, and the top three cities together hold **40%** of the market. 
The highest average pay is in **Remote** (₹10.1L), not in the city with the most openings, so volume and pay separate here too. This ranking counts only places with at least 200 salary-disclosing postings; without that floor a town with two disclosed salaries tops the table on a single outlier.

## Finding 4 — Pay rises with experience, and so does the spread

| Experience band | Postings | Median salary | P25 | P75 | Skills asked |
|-----------------|----------|---------------|-----|-----|--------------|
| 0-1 (Fresher) | 2,547 | ₹2.2L | ₹1.6L | ₹3.0L | 1.8 |
| 1-3 (Junior) | 16,734 | ₹3.0L | ₹2.2L | ₹3.8L | 1.8 |
| 3-6 (Mid) | 31,129 | ₹4.2L | ₹3.2L | ₹5.9L | 2.0 |
| 6-10 (Senior) | 24,650 | ₹10.0L | ₹6.0L | ₹16.0L | 2.4 |
| 10+ (Lead/Principal) | 11,051 | ₹17.0L | ₹10.5L | ₹25.0L | 2.2 |

Median pay moves from **₹2.2L** in the 0-1 (Fresher) band to **₹17.0L** in the 10+ (Lead/Principal) band, roughly **7.6x**. The interquartile range widens along the way, which says experience alone explains less at senior level: the same years of experience can mean very different pay. That is a useful warning for the week-3 model, which should not be expected to predict senior salaries as tightly as junior ones.

## Finding 5 — Role pay ranges overlap more than titles suggest

| Role | Postings | Median | P25 | P75 | Avg experience |
|------|----------|--------|-----|-----|----------------|
| Deputy Manager | 32 | ₹9.0L | ₹2.9L | ₹11.0L | 6.4 yrs |
| Engineering Manager | 31 | ₹31.2L | ₹16.0L | ₹32.5L | 10.0 yrs |
| Lead Data Engineer | 25 | ₹30.0L | ₹25.5L | ₹45.0L | 9.3 yrs |
| Data Architect | 41 | ₹24.0L | ₹21.2L | ₹31.2L | 11.0 yrs |
| Senior Product Manager | 25 | ₹27.5L | ₹27.5L | ₹27.5L | 7.8 yrs |
| Java Lead | 21 | ₹27.5L | ₹20.0L | ₹33.8L | 9.3 yrs |
| Data Solution Architect | 38 | ₹25.0L | ₹25.0L | ₹25.0L | 14.8 yrs |
| Technical Architect | 29 | ₹30.0L | ₹12.0L | ₹32.5L | 13.2 yrs |
| Solution Architect | 96 | ₹25.0L | ₹25.0L | ₹25.0L | 14.4 yrs |
| Technical Project Manager | 31 | ₹22.5L | ₹12.0L | ₹33.8L | 10.2 yrs |

The P25-P75 bands of neighbouring roles overlap substantially, so a title on its own is a weak predictor of pay. This is the argument for the model using experience, city and skills together rather than title alone.

## What these findings cannot say

1. **Postings are not jobs.** One vacancy can be posted several times and one posting can represent several openings, so counts measure advertising activity, not headcount.
2. **Salary figures describe 37% of postings.** Companies that disclose pay may differ systematically from those that do not, which is a selection bias we cannot correct for with this data.
3. **Skills come from a dictionary we wrote.** A skill absent from `SKILL_DICTIONARY` is invisible to the counts, so the ranking reflects our dictionary as much as the market. The dictionary is in the repo and reviewable.
4. **No causal claim.** Postings asking for a skill and offering more money does not mean learning that skill raises an individual's pay.

## For Nishanth — what to put on the dashboard

- Headline cards: total postings, companies, cities, % disclosing salary, median salary.
- Bar chart: top 15 skills by posting count (Finding 1).
- Bar chart: postings and median salary by city, dual axis (Finding 3).
- Line or box plot: median salary by experience band, with P25-P75 as the band (Finding 4).
- Keep the 'salary disclosed in X% of postings' note visible next to every salary chart.

