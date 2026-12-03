# Job Market & Skill Demand Analytics

**A Big Data Analytics study of the Indian technology job market**

Submitted by: Preethi (analytics, machine learning and report), Pragna (data engineering), Nishanth (dashboard and visualisation)

Date: 03 December 2026

---

## Contents

1. Introduction
2. Objectives
3. Dataset
4. Methodology
5. System architecture
6. Results
7. Salary prediction model
8. Skill network analysis
9. Discussion
10. Limitations
11. Conclusion
12. Future work
13. References
14. Appendix

## 1. Introduction

Job postings are a large, continuously produced record of what employers want. Read one at a time they say little; read in bulk they describe which skills are in demand, where hiring happens and how pay varies. The volume, the inconsistency of the text and the need to join several views of the same data make this a big-data problem rather than a spreadsheet one.

This project analyses **4,999 job postings** from **25 companies** across **11 cities** in the Indian technology sector, using the Hadoop ecosystem for storage and batch analytics, Spark MLlib for salary prediction and GraphX for skill network analysis.

> **WRITE THIS:** Two or three sentences on why this matters to you specifically — a student choosing what to learn before placements is the obvious motivation and it is a true one. Keep it concrete.

## 2. Objectives

1. Store a large volume of raw job postings in HDFS and clean them into a queryable form.
2. Identify the most demanded skills and quantify how demand concentrates.
3. Analyse how job volume and pay vary by city, role and industry.
4. Quantify the relationship between required experience and advertised salary.
5. Predict advertised salary from posting attributes and report honest accuracy.
6. Model skills as a network to find which skills are central and which cluster together.
7. Present the findings on a dashboard reading precomputed results.

## 3. Dataset

| Property | Value |
|----------|-------|
| Postings after cleaning | 4,999 |
| Companies | 25 |
| Cities | 11 |
| Distinct normalised roles | 15 |
| Postings disclosing salary | 3,113 (62.3%) |
| Median advertised salary | ₹10.35 lakh per annum |
| Mean advertised salary | ₹12.06 lakh per annum |
| Mean experience required | 5.5 years |
| Mean skills per posting | 3.9 |

> **WRITE THIS:** Name the dataset and its source, the collection period, and the licence. Add the row and column count of the raw file before cleaning. The full column-level description is in data/docs/data-dictionary.md — reference it rather than repeating it.

### 3.1 Data quality

Three properties of the raw data shaped every downstream decision.

**Salary is frequently undisclosed.** Around 38% of postings state no pay, using phrases such as "Not Disclosed by Recruiter" or "As per industry standards". These are stored as NULL rather than zero. Imputing zero would have pulled every average down and taught the salary model a value that does not exist; imputing the mean would have manufactured confidence. The consequence is that all salary results describe the disclosing subset, and this is stated wherever a salary figure appears.

**Salary and experience are free text in many formats.** The same pay can be written as `2,00,000 - 4,00,000 PA.`, `10 - 15 LPA`, `Rs 3.5 - 6 Lakhs P.A.` or `50,000 /month`. A documented rule set in `src/parse_rules.py` normalises all of these to annual rupees, with 37 assertions in `src/test_parse_rules.py` covering each format and each edge case.

**The same skill appears under many names.** `JS`, `Java Script` and `javascript` are one skill; `Java` is a different one and is a substring of the first. A dictionary in `src/skills.py` maps variants to canonical names, matching longest-alias-first so that `Java` cannot match inside `JavaScript`. Without this step every count and every graph node would be split across spellings.

## 4. Methodology

| Stage | Technology | What it does |
|-------|-----------|--------------|
| Storage | HDFS | Raw CSV landed as a distributed file |
| Cleaning | PySpark | Parsing rules, de-duplication, skill canonicalisation; writes Parquet |
| Batch analytics | Hive (HiveQL) | Skill, city, role and experience aggregations over Parquet |
| Cross-check | MapReduce | Independent skill counts, reconciled against Hive |
| Prediction | Spark MLlib | Linear Regression, Random Forest, GBT with cross-validation |
| Network analysis | GraphX / Spark | Skill co-occurrence graph, degree, PageRank, communities |
| Serving | MongoDB | Small precomputed result collections |
| Presentation | Streamlit | Dashboard reading MongoDB |

### 4.1 Cleaning decisions

1. Postings with no job title are dropped; they support no analysis.
2. Byte-identical rows are removed, then re-posts sharing title, company, location, experience and salary.
3. Salary and experience are parsed to numbers; undisclosed values stay NULL.
4. Parsed salaries outside ₹50,000 to ₹10 crore per year are flagged and excluded as scrape errors.
5. Titles are normalised (`SR.` to `senior`, level suffixes removed) so role aggregation is not split by typography.
6. City is taken as the first location listed and mapped through an alias table (Bangalore to Bengaluru).
7. Skills become an array of canonical names, which lets Hive use `LATERAL VIEW explode` instead of string splitting.

### 4.2 Experience bands

Bands are defined once, in `experience_band()` in `src/parse_rules.py`, and used by both the Hive queries and the Python code so the boundaries cannot drift apart: 0-1 fresher, 1-3 junior, 3-6 mid, 6-10 senior, 10+ lead.

## 5. System architecture

```
  Raw CSV
     |
     v
  HDFS  /user/hive/warehouse/jobs_raw
     |
     v
  PySpark cleaning  (parse_rules.py + skills.py)
     |
     v
  Parquet  /user/hive/warehouse/jobs_clean   <-- Hive external table
     |
     +---> Hive queries      --> res_* tables ---+
     +---> Spark MLlib       --> model + metrics -+--> MongoDB --> Dashboard
     +---> GraphX            --> skill network ---+
```

> **WRITE THIS:** If a diagram is expected, redraw the block above as a figure and caption it 'Figure 1: pipeline architecture'.

## 6. Results

### 6.1 Most demanded skills

| Rank | Skill | Postings | % of postings | Mean salary | Mean experience |
|------|-------|----------|---------------|-------------|-----------------|
| 1 | SQL | 1,584 | 32.3% | ₹10.31 lakh | 5.4 yrs |
| 2 | Python | 1,237 | 25.2% | ₹12.65 lakh | 5.4 yrs |
| 3 | Java | 701 | 14.3% | ₹9.50 lakh | 5.2 yrs |
| 4 | AWS | 700 | 14.3% | ₹20.26 lakh | 5.7 yrs |
| 5 | REST API | 698 | 14.2% | ₹9.60 lakh | 5.4 yrs |
| 6 | Agile | 563 | 11.5% | ₹10.53 lakh | 5.4 yrs |
| 7 | Git | 561 | 11.4% | ₹11.50 lakh | 5.2 yrs |
| 8 | Communication | 514 | 10.5% | ₹10.49 lakh | 5.5 yrs |
| 9 | Linux | 500 | 10.2% | ₹11.85 lakh | 5.7 yrs |
| 10 | Docker | 494 | 10.1% | ₹12.72 lakh | 5.7 yrs |
| 11 | CSS | 489 | 10.0% | ₹9.08 lakh | 5.5 yrs |
| 12 | JavaScript | 488 | 10.0% | ₹9.02 lakh | 5.5 yrs |
| 13 | Spark | 480 | 9.8% | ₹16.28 lakh | 5.4 yrs |
| 14 | Hadoop | 480 | 9.8% | ₹16.13 lakh | 5.4 yrs |
| 15 | React | 477 | 9.7% | ₹9.18 lakh | 5.6 yrs |

The leading skills are SQL, Python, Java. The ten most demanded skills account for **39% of all skill mentions** across 48 distinct skills, so demand is concentrated rather than evenly spread.

### 6.2 Pay by skill

| Skill | Postings with salary | Mean salary | Difference from market mean |
|-------|----------------------|-------------|------------------------------|
| Azure | 140 | ₹27.79 lakh | +130.4% |
| Terraform | 152 | ₹27.28 lakh | +126.1% |
| System Design | 149 | ₹27.10 lakh | +124.7% |
| Kubernetes | 290 | ₹21.57 lakh | +78.8% |
| AWS | 427 | ₹20.26 lakh | +67.9% |
| Deep Learning | 142 | ₹18.10 lakh | +50.1% |
| TensorFlow | 130 | ₹17.95 lakh | +48.8% |
| HDFS | 125 | ₹17.06 lakh | +41.4% |
| Scala | 135 | ₹17.05 lakh | +41.4% |
| Hive | 284 | ₹16.46 lakh | +36.5% |

The best-paid skill is **Azure**, which ranks #47 by demand. Demand and pay are therefore distinct questions: the frequently requested skills are necessary to be considered, while the scarcer ones carry the premium. Each figure rests on at least 30 salary-disclosing postings.

### 6.3 Geography

| City | Postings | % | Mean salary | Median salary | Companies |
|------|----------|---|-------------|---------------|-----------|
| Bengaluru | 1,090 | 21.8% | ₹13.21 lakh | ₹11.10 lakh | 25 |
| Hyderabad | 680 | 13.6% | ₹12.18 lakh | ₹10.50 lakh | 25 |
| Pune | 633 | 12.7% | ₹11.79 lakh | ₹9.95 lakh | 25 |
| Mumbai | 550 | 11.0% | ₹12.43 lakh | ₹11.30 lakh | 25 |
| Chennai | 517 | 10.3% | ₹11.14 lakh | ₹9.20 lakh | 25 |
| Delhi NCR | 438 | 8.8% | ₹12.31 lakh | ₹10.85 lakh | 25 |
| Gurgaon | 335 | 6.7% | ₹11.86 lakh | ₹9.50 lakh | 25 |
| Noida | 281 | 5.6% | ₹11.65 lakh | ₹10.65 lakh | 25 |
| Kolkata | 228 | 4.6% | ₹10.67 lakh | ₹9.15 lakh | 25 |
| Ahmedabad | 146 | 2.9% | ₹9.41 lakh | ₹8.30 lakh | 25 |

**Bengaluru** leads on volume and the top three cities hold **48%** of all postings, confirming that technology hiring in India is geographically concentrated.

### 6.4 Pay by role

| Role | Postings | Median | P25 | P75 | Mean experience |
|------|----------|--------|-----|-----|-----------------|
| Cloud Architect | 338 | ₹25.80 lakh | ₹21.90 lakh | ₹31.80 lakh | 5.6 yrs |
| Ml Engineer | 329 | ₹16.80 lakh | ₹14.35 lakh | ₹20.15 lakh | 5.6 yrs |
| Big Data Engineer | 325 | ₹16.95 lakh | ₹14.10 lakh | ₹20.25 lakh | 5.7 yrs |
| Data Engineer | 340 | ₹14.60 lakh | ₹12.10 lakh | ₹18.35 lakh | 5.3 yrs |
| Devops Engineer | 327 | ₹14.35 lakh | ₹12.10 lakh | ₹17.45 lakh | 5.9 yrs |
| Data Scientist | 348 | ₹12.85 lakh | ₹11.15 lakh | ₹16.00 lakh | 5.4 yrs |
| Software Engineer | 324 | ₹9.85 lakh | ₹8.30 lakh | ₹12.45 lakh | 5.3 yrs |
| Backend Developer | 351 | ₹9.70 lakh | ₹8.15 lakh | ₹12.00 lakh | 5.5 yrs |
| Full Stack Developer | 336 | ₹9.15 lakh | ₹7.60 lakh | ₹11.00 lakh | 5.7 yrs |
| Database Administrator | 342 | ₹8.70 lakh | ₹7.55 lakh | ₹10.75 lakh | 5.4 yrs |
| Frontend Developer | 349 | ₹8.05 lakh | ₹6.70 lakh | ₹9.90 lakh | 5.5 yrs |
| Android Developer | 317 | ₹7.95 lakh | ₹6.45 lakh | ₹9.70 lakh | 5.1 yrs |

The interquartile ranges of adjacent roles overlap substantially, so a job title alone is a weak predictor of pay. This motivated giving the model experience, city and skills rather than title alone.

### 6.5 Experience and salary

| Band | Postings | Median | P25 | P75 | Std dev | Skills asked |
|------|----------|--------|-----|-----|---------|--------------|
| 0-1 (Fresher) | 444 | ₹6.60 lakh | ₹5.30 lakh | ₹9.75 lakh | ₹3.56 lakh | 3.8 |
| 1-3 (Junior) | 795 | ₹7.80 lakh | ₹6.30 lakh | ₹11.20 lakh | ₹3.93 lakh | 3.9 |
| 3-6 (Mid) | 1,445 | ₹9.15 lakh | ₹7.05 lakh | ₹13.55 lakh | ₹4.95 lakh | 3.9 |
| 6-10 (Senior) | 1,337 | ₹11.70 lakh | ₹9.35 lakh | ₹17.60 lakh | ₹6.44 lakh | 3.8 |
| 10+ (Lead/Principal) | 686 | ₹15.95 lakh | ₹12.15 lakh | ₹22.65 lakh | ₹8.35 lakh | 3.9 |

Median pay rises from ₹6.60 lakh in the 0-1 (Fresher) band to ₹15.95 lakh in the 10+ (Lead/Principal) band, a factor of roughly **2.4**. The spread widens with seniority, meaning experience explains progressively less of the variation in pay as careers advance.

## 7. Salary prediction model

Trained on the 3,113 postings that disclose salary, of 4,999 total. An 80/20 train-test split with a fixed seed was taken once and reused by every model so the comparison is like-for-like.

The target is log(salary) rather than salary in rupees, because advertised pay is right-skewed: on the rupee scale a small number of senior roles dominate the squared error and the model underfits the majority. All metrics below are reported back on the rupee scale after exponentiating, so they remain interpretable.

### 7.1 Features

- Numeric: years of experience (midpoint of the stated range), number of skills listed.
- Categorical, one-hot encoded: city, industry, normalised role, experience band.
- Skills: `CountVectorizer` over the canonical skills array, binary, minimum document frequency 5, giving one feature per common skill.

### 7.2 Model comparison

| Model | RMSE | MAE | R² | MAPE | Tuned |
|-------|------|-----|-----|------|-------|
| Gradient Boosted Trees (D12) **(selected)** | ₹0.97 lakh | ₹0.65 lakh | 0.977 | 5.3% | no |
| Linear Regression (D11 baseline) | ₹1.42 lakh | ₹0.87 lakh | 0.950 | 7.1% | no |
| Random Forest (D12) | ₹1.79 lakh | ₹1.24 lakh | 0.922 | 11.0% | no |

**Gradient Boosted Trees (D12)** was selected on lowest RMSE: ₹0.97 lakh with R² of 0.977 and mean absolute percentage error of 5.3%.
 That is 31.7% lower RMSE than the linear baseline, which is the expected direction: salary responds non-linearly to experience and interacts with role and location, and trees capture that where a linear model cannot.

### 7.3 What drives the prediction

| Feature | Importance |
|---------|------------|
| skill:SQL | 0.1752 |
| job_title_norm=Data Scientist | 0.0898 |
| skill:Agile | 0.0895 |
| job_title_norm=Cloud Architect | 0.0815 |
| job_title_norm=Business Analyst | 0.0725 |
| job_title_norm=Android Developer | 0.0382 |
| job_title_norm=Frontend Developer | 0.0358 |
| skill:Kubernetes | 0.0319 |
| skill:HTML | 0.0292 |
| city=Bengaluru | 0.0289 |
| job_title_norm=Data Analyst | 0.0279 |
| job_title_norm=Ml Engineer | 0.0278 |

> **WRITE THIS:** One paragraph reading these importances. Say which kind of feature dominates (skills, role or experience) and whether that is what you expected. If a feature looks implausibly strong, say so — noticing it is worth more marks than hiding it.

## 8. Skill network analysis

Skills are nodes and an edge joins two skills that appear in the same posting, weighted by how many postings they share. The graph has **48 nodes** and **345 edges**.

### 8.1 Most central skills

| Rank | Skill | PageRank | Connections | Postings | Cluster |
|------|-------|----------|-------------|----------|---------|
| 1 | SQL | 0.06862 | 23 | 1,582 | Data science & ML |
| 2 | Python | 0.05540 | 22 | 1,236 | Data science & ML |
| 3 | AWS | 0.03701 | 17 | 700 | Cloud & DevOps |
| 4 | Java | 0.03038 | 12 | 701 | Data science & ML |
| 5 | REST API | 0.02989 | 12 | 698 | Data science & ML |
| 6 | Agile | 0.02852 | 47 | 563 | Data science & ML |
| 7 | Git | 0.02800 | 47 | 561 | Data science & ML |
| 8 | Kubernetes | 0.02704 | 13 | 467 | Cloud & DevOps |
| 9 | Docker | 0.02630 | 14 | 494 | Data science & ML |
| 10 | CSS | 0.02597 | 11 | 489 | Frontend & web |
| 11 | JavaScript | 0.02576 | 11 | 488 | Frontend & web |
| 12 | HTML | 0.02573 | 11 | 476 | Frontend & web |

Centrality measures connectedness, not frequency: a central skill appears alongside many different skills across many postings, so it spans role types instead of belonging to a single niche.

### 8.2 Strongest skill pairings

Ranked by lift, the ratio of observed co-occurrence to the co-occurrence expected if the two skills were independent. Raw frequency would simply re-list the popular skills, since common skills pair with everything.

| Pair | Lift | Postings together | Conditional probability |
|------|------|-------------------|-------------------------|
| HDFS + Scala | 15.74 | 157 | 72% |
| Manual Testing + Selenium | 15.67 | 179 | 77% |
| Automation Testing + JIRA | 15.58 | 172 | 74% |
| Android + Kotlin | 15.40 | 175 | 72% |
| Azure + Terraform | 15.34 | 159 | 74% |
| Automation Testing + Manual Testing | 15.28 | 168 | 73% |
| JIRA + Manual Testing | 15.27 | 170 | 73% |
| JIRA + Selenium | 15.26 | 175 | 75% |
| Azure + System Design | 14.98 | 154 | 71% |
| CI/CD + Jenkins | 14.88 | 186 | 73% |
| Deep Learning + TensorFlow | 14.79 | 164 | 70% |
| System Design + Terraform | 14.75 | 165 | 71% |

### 8.3 Skill clusters

Greedy modularity optimisation found **5 communities**. These were not defined in advance; they emerge from which skills employers request together.

| Cluster | Size | Central skill | Members |
|---------|------|---------------|---------|
| Data science & ML | 19 | SQL | SQL, Python, Java, REST API, Agile, Git, Docker, Communication … |
| Cloud & DevOps | 11 | AWS | AWS, Kubernetes, Linux, Teamwork, CI/CD, Jenkins, Terraform, System Design … |
| Frontend & web | 7 | CSS | CSS, JavaScript, HTML, React, MongoDB, Node.js, TypeScript |
| Data engineering & big data | 6 | Hadoop | Hadoop, Spark, Hive, Kafka, Scala, HDFS |
| Testing | 5 | Problem Solving | Problem Solving, Selenium, Manual Testing, JIRA, Automation Testing |

That the clusters correspond to recognisable career tracks is a useful validation: an algorithm given no job titles recovered groupings a human would draw.

## 9. Discussion

> **WRITE THIS:** This is the section that distinguishes a report from a printout of results. Four things to cover, in your own words, two to three paragraphs:
>
> 1. The single most useful finding for someone deciding what to learn, and why.
> 2. Where demand and pay disagree, and what that implies.
> 3. Whether the model's accuracy is good enough to be useful, and for what.
> 4. One thing that surprised you, or one place the data contradicted what you expected.

## 10. Limitations

1. **Postings are not vacancies.** One opening can be advertised repeatedly and one posting can cover several positions, so counts measure advertising activity, not hiring volume. De-duplication removes exact and near-exact re-posts but cannot detect a vacancy re-advertised with reworded text.
2. **Salary results describe 62% of postings.** Employers who publish pay may differ systematically from those who do not, which is a selection bias this data cannot correct.
3. **Skill counts depend on our dictionary.** A skill absent from `SKILL_DICTIONARY` is invisible to the analysis, so the ranking reflects the dictionary as well as the market. The dictionary is version-controlled and reviewable, which makes the bias inspectable rather than hidden.
4. **Associations are not causes.** Postings requesting a skill and offering higher pay does not establish that acquiring that skill raises an individual's salary; both may follow from seniority or company type.
5. **A single snapshot.** The dataset covers one collection window, so it cannot separate a structural trend from a seasonal fluctuation.
6. **Advertised, not actual, pay.** Posted ranges are negotiating positions and need not match salaries ultimately agreed.

## 11. Conclusion

The project built a working pipeline over 4,999 postings and answered each objective: demand concentrates on a small set of skills, hiring concentrates in a few cities, pay rises with experience while becoming harder to predict, and skills form clusters that mirror real career tracks.

> **WRITE THIS:** Three to four sentences stating what was achieved against the objectives in section 2, one sentence on what the work is actually good for, and one honest sentence on what it does not settle. No new results here — the conclusion summarises, it does not introduce.

## 12. Future work

1. Collect postings over successive months to separate trend from seasonality.
2. Extend skill extraction from the delimited field to the full job description, where requirements are often stated more precisely.
3. Model salary as a range rather than a midpoint, using quantile regression, which fits how pay is actually advertised.
4. Predict whether a posting will disclose salary at all, since disclosure is itself an informative signal.
5. Add temporal edges to the skill graph to show which pairings are strengthening.
6. Compare the dictionary-based skill extraction against an embedding-based approach to measure how much the dictionary constrains the findings.

## 13. References

1. Dean, J. and Ghemawat, S. (2004). MapReduce: Simplified Data Processing on Large Clusters. *OSDI '04*.
2. Zaharia, M. et al. (2012). Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing. *NSDI '12*.
3. Thusoo, A. et al. (2009). Hive: A Warehousing Solution Over a Map-Reduce Framework. *VLDB '09*.
4. Gonzalez, J. E. et al. (2014). GraphX: Graph Processing in a Distributed Dataflow Framework. *OSDI '14*.
5. Meng, X. et al. (2016). MLlib: Machine Learning in Apache Spark. *JMLR* 17(34).
6. Page, L., Brin, S., Motwani, R. and Winograd, T. (1999). The PageRank Citation Ranking: Bringing Order to the Web. Stanford InfoLab.
7. Clauset, A., Newman, M. E. J. and Moore, C. (2004). Finding community structure in very large networks. *Physical Review E* 70(6).
8. Friedman, J. H. (2001). Greedy Function Approximation: A Gradient Boosting Machine. *Annals of Statistics* 29(5).
9. Apache Spark documentation. https://spark.apache.org/docs/latest/
10. Apache Hive language manual. https://cwiki.apache.org/confluence/display/Hive/LanguageManual

> **WRITE THIS:** Add the dataset citation with its URL and access date, plus any paper or report you actually drew on. Remove any reference above that you did not use — an uncited reference list is worse than a short one.

## 14. Appendix

### A. Repository layout

```
src/config.py                 column mapping, paths
src/make_data_dictionary.py   D1  data dictionary
src/profile_data.py           D2  profiling and quality notes
src/hive_ddl.sql              D3  external tables, row-count checks
src/parse_rules.py            D4  salary and experience parsing
src/test_parse_rules.py       D4  37 assertions over the rules
src/skills.py                 D5  skills dictionary and extraction
src/clean_jobs_spark.py       D5  raw to cleaned Parquet
src/hive_queries.sql          D6-D8 batch analytics
src/run_queries_local.py      runs the same SQL via Spark SQL
src/reconcile_counts.py       D9  Hive versus MapReduce
src/generate_findings.py      D10 findings note
src/train_salary.py           D11-D13 MLlib models and comparison
src/skill_graph.py            D14-D15 graph, PageRank, clusters
src/scala/SkillGraphX.scala   D14 GraphX implementation
src/stream_jobs_kafka.py      D16 optional streaming
src/load_results.py           results into MongoDB
src/dashboard/app.py          Streamlit dashboard
src/generate_report.py        this document
```

### B. Reproducing the results

See `README.md` for the full command sequence. The short version:

```bash
python3 src/clean_jobs_spark.py --input data/raw/jobs.csv --output out/jobs_clean --local
python3 src/run_queries_local.py
python3 src/train_salary.py --input out/jobs_clean --local --tune
python3 src/skill_graph.py --input out/jobs_clean --local
python3 src/generate_report.py
```

### C. Supporting documents

- `data/docs/data-dictionary.md` — every column, type, fill rate and meaning
- `data/docs/data-quality-notes.md` — missing values, duplicates, format counts
- `data/docs/skills-dictionary.csv` — canonical skills and their variants
- `data/docs/findings-d10.md` — the D10 findings note
- `out/results/skill_graph_insights.md` — the D15 network interpretation
- `out/results/model_metrics.json` — full model metrics as produced

