# Job Market & Skill Demand Analytics

**A Big Data Analytics study of the Indian technology job market**

Submitted by: Preethi (analytics, machine learning and report), Pragna (data engineering), Nishanth (dashboard and visualisation)

Date: 05 December 2026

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

This project analyses **88,089 job postings** from **18,559 companies** across **1,271 cities** in the Indian technology sector, using the Hadoop ecosystem for storage and batch analytics, Spark MLlib for salary prediction and GraphX for skill network analysis.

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
| Postings after cleaning | 88,089 |
| Companies | 18,559 |
| Cities | 1,271 |
| Distinct normalised roles | 52,327 |
| Postings disclosing salary | 32,968 (37.4%) |
| Median advertised salary | ₹4.20 lakh per annum |
| Mean advertised salary | ₹7.55 lakh per annum |
| Mean experience required | 5.8 years |
| Mean skills per posting | 2.1 |

> **WRITE THIS:** Name the dataset and its source, the collection period, and the licence. Add the row and column count of the raw file before cleaning. The full column-level description is in data/docs/data-dictionary.md — reference it rather than repeating it.

### 3.1 Data quality

Three properties of the raw data shaped every downstream decision.

**Salary is frequently undisclosed.** Around 63% of postings state no pay, using phrases such as "Not Disclosed by Recruiter" or "As per industry standards". These are stored as NULL rather than zero. Imputing zero would have pulled every average down and taught the salary model a value that does not exist; imputing the mean would have manufactured confidence. The consequence is that all salary results describe the disclosing subset, and this is stated wherever a salary figure appears.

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
| 1 | Sales | 15,440 | 20.1% | ₹5.21 lakh | 4.6 yrs |
| 2 | Customer Service | 8,165 | 10.6% | ₹3.44 lakh | 3.3 yrs |
| 3 | Operations Management | 6,699 | 8.7% | ₹7.66 lakh | 6.1 yrs |
| 4 | Business Development | 6,413 | 8.3% | ₹5.78 lakh | 4.7 yrs |
| 5 | SAP | 6,209 | 8.1% | ₹10.95 lakh | 7.4 yrs |
| 6 | Marketing | 5,696 | 7.4% | ₹5.43 lakh | 4.7 yrs |
| 7 | Banking | 5,635 | 7.3% | ₹5.97 lakh | 4.8 yrs |
| 8 | Communication | 5,054 | 6.6% | ₹3.71 lakh | 3.1 yrs |
| 9 | Project Management | 4,896 | 6.4% | ₹13.84 lakh | 7.8 yrs |
| 10 | Recruitment | 4,578 | 6.0% | ₹5.72 lakh | 5.1 yrs |
| 11 | Python | 4,515 | 5.9% | ₹17.62 lakh | 7.2 yrs |
| 12 | Supply Chain | 4,023 | 5.2% | ₹7.69 lakh | 6.5 yrs |
| 13 | Accounting | 3,799 | 4.9% | ₹6.88 lakh | 5.7 yrs |
| 14 | Java | 3,623 | 4.7% | ₹17.00 lakh | 7.5 yrs |
| 15 | SQL | 3,586 | 4.7% | ₹15.79 lakh | 6.9 yrs |

The leading skills are Sales, Customer Service, Operations Management. The ten most demanded skills account for **38% of all skill mentions** across 138 distinct skills, so demand is concentrated rather than evenly spread.

### 6.2 Pay by skill

| Skill | Postings with salary | Mean salary | Difference from market mean |
|-------|----------------------|-------------|------------------------------|
| NLP | 49 | ₹25.64 lakh | +239.6% |
| Generative AI | 115 | ₹25.05 lakh | +231.8% |
| PyTorch | 32 | ₹23.29 lakh | +208.4% |
| TensorFlow | 41 | ₹22.60 lakh | +199.3% |
| Go | 71 | ₹22.36 lakh | +196.1% |
| Data Modelling | 99 | ₹21.94 lakh | +190.6% |
| Kafka | 123 | ₹20.68 lakh | +174.0% |
| Machine Learning | 163 | ₹20.32 lakh | +169.1% |
| System Design | 42 | ₹20.02 lakh | +165.2% |
| Databricks | 73 | ₹19.96 lakh | +164.3% |

The best-paid skill is **NLP**, which ranks #86 by demand. Demand and pay are therefore distinct questions: the frequently requested skills are necessary to be considered, while the scarcer ones carry the premium. Each figure rests on at least 30 salary-disclosing postings.

### 6.3 Geography

| City | Postings | % | Mean salary | Median salary | Companies |
|------|----------|---|-------------|---------------|-----------|
| Bengaluru | 15,648 | 17.8% | ₹8.84 lakh | ₹4.62 lakh | 3,456 |
| Hyderabad | 11,074 | 12.6% | ₹9.97 lakh | ₹5.50 lakh | 2,571 |
| Pune | 8,187 | 9.3% | ₹8.28 lakh | ₹5.00 lakh | 2,383 |
| Mumbai | 6,671 | 7.6% | ₹6.28 lakh | ₹4.00 lakh | 2,111 |
| Chennai | 5,985 | 6.8% | ₹7.42 lakh | ₹4.00 lakh | 1,974 |
| Gurgaon | 4,904 | 5.6% | ₹7.61 lakh | ₹4.50 lakh | 1,717 |
| Noida | 4,796 | 5.4% | ₹6.34 lakh | ₹4.12 lakh | 1,801 |
| Ahmedabad | 2,382 | 2.7% | ₹5.55 lakh | ₹3.62 lakh | 1,090 |
| Kolkata | 1,880 | 2.1% | ₹6.91 lakh | ₹3.88 lakh | 757 |
| Remote | 1,722 | 1.9% | ₹10.07 lakh | ₹6.00 lakh | 977 |

**Bengaluru** leads on volume and the top three cities hold **40%** of all postings, confirming that technology hiring in India is geographically concentrated.

### 6.4 Pay by role

| Role | Postings | Median | P25 | P75 | Mean experience |
|------|----------|--------|-----|-----|-----------------|
| Deputy Manager | 32 | ₹9.00 lakh | ₹2.88 lakh | ₹11.00 lakh | 6.4 yrs |
| Engineering Manager | 31 | ₹31.25 lakh | ₹16.00 lakh | ₹32.50 lakh | 10.0 yrs |
| Lead Data Engineer | 25 | ₹30.00 lakh | ₹25.50 lakh | ₹45.00 lakh | 9.3 yrs |
| Data Architect | 41 | ₹24.00 lakh | ₹21.25 lakh | ₹31.25 lakh | 11.0 yrs |
| Senior Product Manager | 26 | ₹27.50 lakh | ₹27.50 lakh | ₹27.50 lakh | 7.8 yrs |
| Java Lead | 21 | ₹27.50 lakh | ₹20.00 lakh | ₹33.75 lakh | 9.3 yrs |
| Data Solution Architect | 38 | ₹25.00 lakh | ₹25.00 lakh | ₹25.00 lakh | 14.8 yrs |
| Technical Architect | 29 | ₹30.00 lakh | ₹12.00 lakh | ₹32.50 lakh | 13.2 yrs |
| Solution Architect | 96 | ₹25.00 lakh | ₹25.00 lakh | ₹25.00 lakh | 14.4 yrs |
| Technical Project Manager | 31 | ₹22.50 lakh | ₹12.00 lakh | ₹33.75 lakh | 10.2 yrs |
| Scrum Master | 48 | ₹13.00 lakh | ₹4.00 lakh | ₹17.50 lakh | 8.3 yrs |
| Senior Software Engineer | 238 | ₹22.50 lakh | ₹15.00 lakh | ₹27.50 lakh | 6.7 yrs |

The interquartile ranges of adjacent roles overlap substantially, so a job title alone is a weak predictor of pay. This motivated giving the model experience, city and skills rather than title alone.

### 6.5 Experience and salary

| Band | Postings | Median | P25 | P75 | Std dev | Skills asked |
|------|----------|--------|-----|-----|---------|--------------|
| 0-1 (Fresher) | 2,546 | ₹2.25 lakh | ₹1.62 lakh | ₹3.00 lakh | ₹2.87 lakh | 1.8 |
| 1-3 (Junior) | 16,727 | ₹3.00 lakh | ₹2.25 lakh | ₹3.75 lakh | ₹6.23 lakh | 1.8 |
| 3-6 (Mid) | 31,097 | ₹4.25 lakh | ₹3.25 lakh | ₹5.88 lakh | ₹5.60 lakh | 2.0 |
| 6-10 (Senior) | 24,614 | ₹10.00 lakh | ₹6.00 lakh | ₹16.00 lakh | ₹7.99 lakh | 2.4 |
| 10+ (Lead/Principal) | 11,045 | ₹17.00 lakh | ₹10.50 lakh | ₹25.00 lakh | ₹21.76 lakh | 2.2 |

Median pay rises from ₹2.25 lakh in the 0-1 (Fresher) band to ₹17.00 lakh in the 10+ (Lead/Principal) band, a factor of roughly **7.6**. The spread widens with seniority, meaning experience explains progressively less of the variation in pay as careers advance.

## 7. Salary prediction model

Trained on the 32,968 postings that disclose salary, of 88,089 total. An 80/20 train-test split with a fixed seed was taken once and reused by every model so the comparison is like-for-like.

The target is log(salary) rather than salary in rupees, because advertised pay is right-skewed: on the rupee scale a small number of senior roles dominate the squared error and the model underfits the majority. All metrics below are reported back on the rupee scale after exponentiating, so they remain interpretable.

### 7.1 Features

- Numeric: years of experience (midpoint of the stated range), number of skills listed.
- Categorical, one-hot encoded: city, industry, normalised role, experience band.
- Skills: `CountVectorizer` over the canonical skills array, binary, minimum document frequency 5, giving one feature per common skill.

### 7.2 Model comparison

| Model | RMSE | MAE | R² | MAPE | Tuned |
|-------|------|-----|-----|------|-------|
| Gradient Boosted Trees (D12) **(selected)** | ₹6.30 lakh | ₹2.82 lakh | 0.437 | 46.2% | yes |
| Random Forest (D12) | ₹6.46 lakh | ₹2.89 lakh | 0.409 | 46.5% | yes |
| Linear Regression (D11 baseline) | ₹6.49 lakh | ₹2.91 lakh | 0.403 | 46.7% | yes |

**Gradient Boosted Trees (D12)** was selected on lowest RMSE: ₹6.30 lakh with R² of 0.437 and mean absolute percentage error of 46.2%.
 That is 2.9% lower RMSE than the linear baseline, which is the expected direction: salary responds non-linearly to experience and interacts with role and location, and trees capture that where a linear model cannot.

Selected hyperparameters: `{'maxDepth': '6', 'maxIter': '100'}`

### 7.3 What drives the prediction

| Feature | Importance |
|---------|------------|
| skill:Sales | 0.3606 |
| skill:Customer Service | 0.0756 |
| job_title_norm=Other | 0.0171 |
| exp_band=3-6 (Mid) | 0.0126 |
| exp_band=Unknown | 0.0121 |
| exp_band=1-3 (Junior) | 0.0114 |
| exp_band=6-10 (Senior) | 0.0106 |
| city=Bengaluru | 0.0105 |
| skill:Java | 0.0093 |
| skill:AWS | 0.0091 |
| skill:Communication | 0.0090 |
| city=Remote | 0.0088 |

> **WRITE THIS:** One paragraph reading these importances. Say which kind of feature dominates (skills, role or experience) and whether that is what you expected. If a feature looks implausibly strong, say so — noticing it is worth more marks than hiding it.

## 8. Skill network analysis

Skills are nodes and an edge joins two skills that appear in the same posting, weighted by how many postings they share. The graph has **137 nodes** and **3,135 edges**.

### 8.1 Most central skills

| Rank | Skill | PageRank | Connections | Postings | Cluster |
|------|-------|----------|-------------|----------|---------|
| 1 | Python | 0.04140 | 116 | 4,373 | Data engineering & big data |
| 2 | Sales | 0.03648 | 67 | 12,574 | Sales & marketing |
| 3 | Java | 0.02992 | 97 | 3,518 | Data engineering & big data |
| 4 | SQL | 0.02889 | 112 | 3,453 | Data engineering & big data |
| 5 | Operations Management | 0.02156 | 76 | 5,479 | Sales & marketing |
| 6 | Project Management | 0.02040 | 93 | 4,311 | Sales & marketing |
| 7 | Business Development | 0.01999 | 48 | 6,094 | Sales & marketing |
| 8 | JavaScript | 0.01974 | 92 | 2,390 | Data engineering & big data |
| 9 | CSS | 0.01904 | 91 | 2,269 | Data engineering & big data |
| 10 | Marketing | 0.01874 | 62 | 5,217 | Sales & marketing |
| 11 | Customer Service | 0.01821 | 70 | 5,608 | Sales & marketing |
| 12 | SAP | 0.01797 | 83 | 4,495 | Sales & marketing |

Centrality measures connectedness, not frequency: a central skill appears alongside many different skills across many postings, so it spans role types instead of belonging to a single niche.

### 8.2 Strongest skill pairings

Ranked by lift, the ratio of observed co-occurrence to the co-occurrence expected if the two skills were independent. Raw frequency would simply re-list the popular skills, since common skills pair with everything.

| Pair | Lift | Postings together | Conditional probability |
|------|------|-------------------|-------------------------|
| NumPy + Pandas | 326.86 | 35 | 58% |
| PyTorch + TensorFlow | 204.56 | 92 | 74% |
| Swift + iOS | 193.48 | 60 | 59% |
| Django + Flask | 147.24 | 120 | 44% |
| TensorFlow + scikit-learn | 144.12 | 46 | 24% |
| NumPy + scikit-learn | 118.43 | 12 | 20% |
| PyTorch + scikit-learn | 114.61 | 24 | 19% |
| FastAPI + Flask | 113.11 | 36 | 34% |
| Android + Kotlin | 109.82 | 104 | 30% |
| Flutter + iOS | 96.69 | 19 | 30% |
| Hive + Pig | 94.03 | 15 | 3% |
| Pandas + scikit-learn | 89.14 | 14 | 15% |

### 8.3 Skill clusters

Greedy modularity optimisation found **3 communities**. These were not defined in advance; they emerge from which skills employers request together.

| Cluster | Size | Central skill | Members |
|---------|------|---------------|---------|
| Data engineering & big data | 81 | Python | Python, Java, SQL, JavaScript, CSS, AWS, CI/CD, Azure … |
| Sales & marketing | 40 | Sales | Sales, Operations Management, Project Management, Business Development, Marketing, Customer Service, SAP, Banking … |
| Data science & ML | 16 | Machine Learning | Machine Learning, Power BI, NLP, Generative AI, Tableau, TensorFlow, Deep Learning, PyTorch … |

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
2. **Salary results describe 37% of postings.** Employers who publish pay may differ systematically from those who do not, which is a selection bias this data cannot correct.
3. **Skill counts depend on our dictionary.** A skill absent from `SKILL_DICTIONARY` is invisible to the analysis, so the ranking reflects the dictionary as well as the market. The dictionary is version-controlled and reviewable, which makes the bias inspectable rather than hidden.
4. **Associations are not causes.** Postings requesting a skill and offering higher pay does not establish that acquiring that skill raises an individual's salary; both may follow from seniority or company type.
5. **A single snapshot.** The dataset covers one collection window, so it cannot separate a structural trend from a seasonal fluctuation.
6. **Advertised, not actual, pay.** Posted ranges are negotiating positions and need not match salaries ultimately agreed.

## 11. Conclusion

The project built a working pipeline over 88,089 postings and answered each objective: demand concentrates on a small set of skills, hiring concentrates in a few cities, pay rises with experience while becoming harder to predict, and skills form clusters that mirror real career tracks.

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

