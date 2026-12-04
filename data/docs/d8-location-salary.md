# D8 — Salary mean and median by location (Pragna)

Generated 04 December 2026, 23:49 by `src/location_salary_spark.py`. Status: **done**, 7/7 checks passed.

Spark groups the cleaned postings by city and computes the salary mean, exact median and quartiles for each. The result is the **location salary table**, written to HDFS for Hive and to CSV for the MongoDB load (D9).

## The run

| | |
|---|---|
| Spark | 3.5.10 on `yarn`, application `application_1796386678154_0032` |
| Input | D5 Parquet `/user/hive/warehouse/jobs_clean`, 88,089 cleaned postings |
| Postings that disclose a salary | 32,968 (37.4%) |
| Salary flags | not_disclosed 54,738, parsed 32,968, unparseable 309, out_of_range 74 |
| Output | 1,271 cities → `/user/hive/warehouse/res_location_salary` (Parquet), `out/results/res_location_salary.csv` |
| Time | 37 s in total, 3.8 s for the grouping itself |

```python
pq.filter(city IS NOT NULL).groupBy("city").agg(
    count(*),  count(salary_mid),  avg(salary_mid),
    percentile(salary_mid, [0.25, 0.5, 0.75]),   # exact
    percentile_approx(salary_mid, 0.5),          # what Hive's PERCENTILE_APPROX gives
    min, max, stddev, avg(exp_mid), countDistinct(company))
```

**Exact median.** `percentile` sorts every city's salaries, so it needs all of a city's values in one task: a wider shuffle than `avg`, which only moves a running (sum, count) per partition. At 32,968 salaries that costs nothing, and the exact value can be checked against a plain Python median, which check 3 does. `percentile_approx` (the Hive query's function) keeps a compact summary instead and always returns one of the actual salaries, where the exact median of an even-sized sample is the average of the middle two. Check 6 shows how close it gets.

## Checks

| Check | Result | Detail |
|---|---|---|
| Every cleaned posting with a city is counted once | PASS | 88,089 postings in 1,271 cities; 88,089 of the 88,089 cleaned postings have a city |
| Salary samples add up | PASS | 32,968 across cities vs 32,968 postings with a salary |
| Mean, median, p25, p75 match an independent Python recomputation | PASS | 852 cities recomputed from the raw salary values, all within ₹1 |
| min ≤ p25 ≤ median ≤ p75 ≤ max in every city | PASS | holds for all cities with a salary |
| posting_count equals the D7 MapReduce city counts | PASS | 1,271 of 1,271 cities identical to out/mr_city_counts.tsv |
| Hive's approximate median agrees with the exact one | PASS | largest gap among the 25 reliable cities: 1.82% |
| Table written to HDFS and readable | PASS | 1,271 rows, 17 columns in /user/hive/warehouse/res_location_salary |

## Mean or median?

Across India the mean advertised salary is **₹7.6 L** but the median is **₹4.2 L**: the mean is 1.8× the median. Pay is right-skewed. A minority of senior and specialist roles advertise very high ranges and pull the mean up, while the typical posting sits near the median. **The median is the figure to quote for "what a job in this city pays"**; the mean is kept because the gap between them is itself a finding (column `mean_to_median`).

## Location salary table

Cities with at least 200 salary-disclosing postings (`reliable = true`), ranked by median: 25 of 1,271 cities, holding 25,438 of the 32,968 disclosed salaries (77%). The full table, every city, is in the CSV.

| Rank | City | Postings | Disclose salary | Median | Mean | Mean ÷ median | 25th–75th percentile | Rank by mean |
|---|---|---|---|---|---|---|---|---|
| 1 | Remote | 1,722 | 755 (44%) | **₹6.0 L** | ₹10.1 L | 1.68 | ₹2.9 L – ₹15.0 L | 1 |
| 2 | Hyderabad | 11,074 | 3,168 (29%) | **₹5.5 L** | ₹10.0 L | 1.81 | ₹3.3 L – ₹14.0 L | 2 |
| 3 | Pune | 8,187 | 2,730 (33%) | **₹5.0 L** | ₹8.3 L | 1.66 | ₹3.2 L – ₹10.0 L | 4 |
| 4 | Bengaluru | 15,648 | 3,744 (24%) | **₹4.6 L** | ₹8.8 L | 1.91 | ₹3.2 L – ₹10.8 L | 3 |
| 5 | Gurgaon | 4,904 | 1,940 (40%) | **₹4.5 L** | ₹7.6 L | 1.69 | ₹3.0 L – ₹8.5 L | 5 |
| 6 | Navi Mumbai | 1,146 | 496 (43%) | **₹4.2 L** | ₹7.2 L | 1.70 | ₹2.6 L – ₹8.0 L | 7 |
| 7 | Delhi NCR | 460 | 288 (63%) | **₹4.2 L** | ₹6.9 L | 1.63 | ₹3.1 L – ₹5.5 L | 8 |
| 8 | Noida | 4,796 | 2,216 (46%) | **₹4.1 L** | ₹6.3 L | 1.54 | ₹3.0 L – ₹6.2 L | 11 |
| 9 | Nashik | 454 | 240 (53%) | **₹4.1 L** | ₹5.6 L | 1.38 | ₹2.7 L – ₹6.5 L | 16 |
| 10 | Mumbai | 6,671 | 1,805 (27%) | **₹4.0 L** | ₹6.3 L | 1.57 | ₹2.8 L – ₹7.0 L | 12 |
| 11 | Chennai | 5,985 | 2,268 (38%) | **₹4.0 L** | ₹7.4 L | 1.85 | ₹2.7 L – ₹8.5 L | 6 |
| 12 | Kolkata | 1,880 | 867 (46%) | **₹3.9 L** | ₹6.9 L | 1.78 | ₹2.4 L – ₹7.5 L | 9 |
| 13 | Kochi | 976 | 461 (47%) | **₹3.9 L** | ₹6.9 L | 1.77 | ₹2.7 L – ₹7.0 L | 10 |
| 14 | Chandigarh | 623 | 235 (38%) | **₹3.9 L** | ₹6.2 L | 1.60 | ₹2.7 L – ₹6.0 L | 13 |
| 15 | Faridabad | 373 | 202 (54%) | **₹3.8 L** | ₹6.0 L | 1.60 | ₹2.5 L – ₹5.7 L | 14 |
| 16 | Ahmedabad | 2,382 | 1,097 (46%) | **₹3.6 L** | ₹5.6 L | 1.53 | ₹2.7 L – ₹5.8 L | 17 |
| 17 | Thane | 1,012 | 591 (58%) | **₹3.5 L** | ₹5.4 L | 1.53 | ₹2.7 L – ₹5.5 L | 18 |
| 18 | Jaipur | 815 | 412 (51%) | **₹3.5 L** | ₹4.9 L | 1.41 | ₹2.5 L – ₹5.2 L | 20 |
| 19 | Vadodara | 587 | 222 (38%) | **₹3.4 L** | ₹5.8 L | 1.70 | ₹2.4 L – ₹5.7 L | 15 |
| 20 | Nagpur | 573 | 291 (51%) | **₹3.4 L** | ₹4.8 L | 1.41 | ₹2.4 L – ₹5.2 L | 23 |
| 21 | Mohali | 611 | 409 (67%) | **₹3.2 L** | ₹5.3 L | 1.62 | ₹2.6 L – ₹4.8 L | 19 |
| 22 | Surat | 496 | 271 (55%) | **₹3.2 L** | ₹4.5 L | 1.37 | ₹2.5 L – ₹4.5 L | 25 |
| 23 | Ghaziabad | 335 | 221 (66%) | **₹3.2 L** | ₹4.7 L | 1.45 | ₹2.4 L – ₹4.5 L | 24 |
| 24 | Coimbatore | 695 | 276 (40%) | **₹3.1 L** | ₹4.9 L | 1.58 | ₹2.4 L – ₹4.8 L | 21 |
| 25 | Lucknow | 471 | 233 (50%) | **₹2.8 L** | ₹4.8 L | 1.75 | ₹2.0 L – ₹5.0 L | 22 |

**Ranking by mean instead of median reorders 22 of 25 cities.** Where the rank by mean is higher than the rank by median, a few high-paying postings are lifting the city's average above what its typical posting pays.

**Disclosure differs by city.** Only 37% of postings state a salary, and the rate ranges from Bengaluru 24%, Mumbai 27%, Hyderabad 29% to Mohali 67%, Ghaziabad 66%, Delhi NCR 63%. Every salary figure describes the postings that disclose one, which may not pay like those that do not. The report should say so once.

**Remote** (not a city, see D7) has 1,722 postings and 755 disclosed salaries, median ₹6.0 L.

## Why the sample-size floor

827 cities have some disclosed salaries but fewer than 200. Ranked without the floor, the top city by mean would be **Tamil Nadu** at ₹119.0 L from 2 postings. The rows stay in the table, flagged `reliable = false`, so the dashboard can show them with a warning or filter them out.

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit src/location_salary_spark.py
hdfs dfs -ls /user/hive/warehouse/res_location_salary
column -s, -t < out/results/res_location_salary.csv | head
```

## Hand-off

- **D9 (MongoDB):** `src/load_results.py` loads every CSV in `out/results/`, so this table becomes the collection **`location_salary`**, one document per city.
- **Nishanth (dashboard):** chart `median_salary` and filter on `reliable`. The column names match Preethi's `city_demand` (`posting_count`, `avg_salary`, `median_salary`, `salary_sample_size`, `avg_experience`, `hiring_companies`), so the existing city chart can read either collection.
- **Preethi (Hive):** the Parquet is ready for an external table:

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS res_location_salary (
  city STRING, posting_count BIGINT, pct_of_postings DOUBLE, salary_sample_size BIGINT,
  pct_disclosed DOUBLE, avg_salary DOUBLE, median_salary DOUBLE, median_salary_approx DOUBLE,
  p25_salary DOUBLE, p75_salary DOUBLE, min_salary DOUBLE, max_salary DOUBLE, stddev_salary DOUBLE,
  mean_to_median DOUBLE, avg_experience DOUBLE, hiring_companies BIGINT, reliable BOOLEAN)
STORED AS PARQUET LOCATION '/user/hive/warehouse/res_location_salary';
```
