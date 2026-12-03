-- ===========================================================================
-- D6, D7, D8 — The batch analytics. Every query reads jobmarket.jobs_clean.
--
-- Run the whole file:
--     hive -f src/hive_queries.sql
--
-- Run one query while developing:
--     hive -e "USE jobmarket; $(sed -n '/-- Q1 START/,/-- Q1 END/p' src/hive_queries.sql)"
--
-- Each query writes a small result table (res_*). Those tables are what
-- load_results.py pushes into MongoDB for the dashboard, so the dashboard
-- never runs a Hive query at page load.
--
-- The same SQL runs under Spark SQL, which is how you test it without the
-- cluster:  python3 src/run_queries_local.py
-- ===========================================================================

USE jobmarket;

SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.vectorized.execution.enabled = true;
SET hive.cli.print.header = true;

-- ===========================================================================
-- D6 — Most demanded skills
--
-- skills is ARRAY<STRING>, so LATERAL VIEW explode gives one row per
-- (posting, skill). That is why D5 stored an array instead of a delimited
-- string: no split, no trim, no empty-string rows to filter out.
-- ===========================================================================

-- Q1 START
DROP TABLE IF EXISTS res_top_skills;
CREATE TABLE res_top_skills AS
SELECT
    skill,
    COUNT(*)                                             AS posting_count,
    ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM jobs_clean WHERE size(skills) > 0), 2)
                                                         AS pct_of_postings,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    COUNT(salary_mid)                                    AS salary_sample_size,
    ROUND(AVG(exp_mid), 2)                               AS avg_experience_required
FROM jobs_clean
LATERAL VIEW explode(skills) s AS skill
WHERE skill IS NOT NULL AND skill <> ''
GROUP BY skill
ORDER BY posting_count DESC;
-- Q1 END

SELECT * FROM res_top_skills LIMIT 25;

-- The skill premium: which skills pay above the overall median. Needs a
-- decent sample size per skill or the ranking is noise, hence the HAVING.
DROP TABLE IF EXISTS res_skill_premium;
CREATE TABLE res_skill_premium AS
SELECT
    skill,
    COUNT(salary_mid)                                    AS n,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    ROUND(AVG(salary_mid) - (SELECT AVG(salary_mid) FROM jobs_clean WHERE salary_mid IS NOT NULL), 0)
                                                         AS premium_vs_overall,
    ROUND(100.0 * (AVG(salary_mid) / (SELECT AVG(salary_mid) FROM jobs_clean WHERE salary_mid IS NOT NULL) - 1), 1)
                                                         AS premium_pct
FROM jobs_clean
LATERAL VIEW explode(skills) s AS skill
WHERE salary_mid IS NOT NULL
GROUP BY skill
HAVING COUNT(salary_mid) >= 30
ORDER BY avg_salary DESC;

SELECT * FROM res_skill_premium LIMIT 20;


-- ===========================================================================
-- D7 — Postings by location, and average salary by role
-- ===========================================================================

-- Q2 START
DROP TABLE IF EXISTS res_city_demand;
CREATE TABLE res_city_demand AS
SELECT
    city,
    COUNT(*)                                             AS posting_count,
    ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM jobs_clean), 2)
                                                         AS pct_of_postings,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.5), 0)         AS median_salary,
    COUNT(salary_mid)                                    AS salary_sample_size,
    ROUND(AVG(exp_mid), 2)                               AS avg_experience,
    COUNT(DISTINCT company)                              AS hiring_companies
FROM jobs_clean
WHERE city IS NOT NULL AND city <> ''
GROUP BY city
ORDER BY posting_count DESC;
-- Q2 END

SELECT * FROM res_city_demand LIMIT 20;

-- Q3 START
-- Average salary by role. job_title_norm, not job_title: the raw column has
-- "SR. DATA ENGINEER" and "Senior Data Engineer" as separate strings.
-- HAVING COUNT(*) >= 20 keeps one-off titles out of the ranking.
DROP TABLE IF EXISTS res_salary_by_role;
CREATE TABLE res_salary_by_role AS
SELECT
    job_title_norm                                       AS role,
    COUNT(*)                                             AS posting_count,
    COUNT(salary_mid)                                    AS salary_sample_size,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.25), 0)        AS p25_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.5), 0)         AS median_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.75), 0)        AS p75_salary,
    ROUND(MIN(salary_mid), 0)                            AS min_salary,
    ROUND(MAX(salary_mid), 0)                            AS max_salary,
    ROUND(AVG(exp_mid), 2)                               AS avg_experience
FROM jobs_clean
WHERE job_title_norm IS NOT NULL
GROUP BY job_title_norm
HAVING COUNT(*) >= 20
ORDER BY avg_salary DESC;
-- Q3 END

SELECT * FROM res_salary_by_role LIMIT 25;

-- Role x city, the cross-tab the dashboard uses for its heat map. Restricted
-- to the top cities and roles or the result is mostly empty cells.
DROP TABLE IF EXISTS res_role_city_salary;
CREATE TABLE res_role_city_salary AS
SELECT
    job_title_norm                                       AS role,
    city,
    COUNT(*)                                             AS posting_count,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary
FROM jobs_clean
WHERE salary_mid IS NOT NULL
  AND city IS NOT NULL
  AND job_title_norm IS NOT NULL
GROUP BY job_title_norm, city
HAVING COUNT(*) >= 10
ORDER BY posting_count DESC;


-- ===========================================================================
-- D8 — Experience versus salary, in bands
--
-- exp_band comes from experience_band() in src/parse_rules.py, so the
-- boundaries here and in the Python are the same by construction.
-- ===========================================================================

-- Q4 START
DROP TABLE IF EXISTS res_exp_vs_salary;
CREATE TABLE res_exp_vs_salary AS
SELECT
    exp_band,
    COUNT(*)                                             AS posting_count,
    COUNT(salary_mid)                                    AS salary_sample_size,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.5), 0)         AS median_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.25), 0)        AS p25_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.75), 0)        AS p75_salary,
    ROUND(STDDEV_POP(salary_mid), 0)                     AS salary_stddev,
    ROUND(AVG(skill_count), 2)                           AS avg_skills_demanded
FROM jobs_clean
WHERE exp_band IS NOT NULL
GROUP BY exp_band
ORDER BY
    CASE exp_band
        WHEN '0-1 (Fresher)'        THEN 1
        WHEN '1-3 (Junior)'         THEN 2
        WHEN '3-6 (Mid)'            THEN 3
        WHEN '6-10 (Senior)'        THEN 4
        WHEN '10+ (Lead/Principal)' THEN 5
        ELSE 6
    END;
-- Q4 END

SELECT * FROM res_exp_vs_salary;

-- Year-by-year rather than banded, for the scatter and the regression line in
-- the report. Rounded to whole years so each point has a real sample behind it.
DROP TABLE IF EXISTS res_salary_by_exp_year;
CREATE TABLE res_salary_by_exp_year AS
SELECT
    CAST(ROUND(exp_mid, 0) AS INT)                       AS years_experience,
    COUNT(*)                                             AS posting_count,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.5), 0)         AS median_salary
FROM jobs_clean
WHERE salary_mid IS NOT NULL AND exp_mid IS NOT NULL
GROUP BY CAST(ROUND(exp_mid, 0) AS INT)
HAVING COUNT(*) >= 10
ORDER BY years_experience;

SELECT * FROM res_salary_by_exp_year;


-- ===========================================================================
-- Supporting result sets: industry, company and the headline numbers the
-- dashboard shows as cards and the report quotes in its results section.
-- ===========================================================================

DROP TABLE IF EXISTS res_industry_demand;
CREATE TABLE res_industry_demand AS
SELECT
    industry,
    COUNT(*)                                             AS posting_count,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    ROUND(AVG(exp_mid), 2)                               AS avg_experience
FROM jobs_clean
WHERE industry IS NOT NULL AND industry <> ''
GROUP BY industry
ORDER BY posting_count DESC;

DROP TABLE IF EXISTS res_top_companies;
CREATE TABLE res_top_companies AS
SELECT
    company,
    COUNT(*)                                             AS posting_count,
    ROUND(AVG(salary_mid), 0)                            AS avg_salary,
    COUNT(DISTINCT city)                                 AS cities
FROM jobs_clean
WHERE company IS NOT NULL AND company <> '' AND LOWER(company) <> 'confidential'
GROUP BY company
ORDER BY posting_count DESC
LIMIT 50;

DROP TABLE IF EXISTS res_headline;
CREATE TABLE res_headline AS
SELECT
    COUNT(*)                                                  AS total_postings,
    COUNT(DISTINCT company)                                   AS total_companies,
    COUNT(DISTINCT city)                                      AS total_cities,
    COUNT(DISTINCT job_title_norm)                            AS distinct_roles,
    COUNT(salary_mid)                                         AS postings_with_salary,
    ROUND(100.0 * COUNT(salary_mid) / COUNT(*), 1)            AS pct_salary_disclosed,
    ROUND(AVG(salary_mid), 0)                                 AS avg_salary,
    ROUND(PERCENTILE_APPROX(salary_mid, 0.5), 0)              AS median_salary,
    ROUND(AVG(exp_mid), 2)                                    AS avg_experience,
    ROUND(AVG(skill_count), 2)                                AS avg_skills_per_posting
FROM jobs_clean;

SELECT * FROM res_headline;


-- ===========================================================================
-- D9 — Reconciliation against Pragna's MapReduce skill counts.
--
-- Load her output as an external table first (see run_reconcile.sh), then this
-- FULL OUTER JOIN shows every skill where the two pipelines disagree. A clean
-- run returns zero rows; anything that comes back needs an explanation in the
-- report, not a quiet fix.
-- ===========================================================================

DROP TABLE IF EXISTS mr_skill_counts;
CREATE EXTERNAL TABLE IF NOT EXISTS mr_skill_counts (
    skill STRING,
    posting_count BIGINT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/mr_skill_counts';

DROP TABLE IF EXISTS res_reconciliation;
CREATE TABLE res_reconciliation AS
SELECT
    COALESCE(h.skill, m.skill)                           AS skill,
    h.posting_count                                      AS hive_count,
    m.posting_count                                      AS mapreduce_count,
    COALESCE(h.posting_count, 0) - COALESCE(m.posting_count, 0)
                                                         AS difference,
    CASE
        WHEN m.skill IS NULL                             THEN 'only in Hive'
        WHEN h.skill IS NULL                             THEN 'only in MapReduce'
        WHEN h.posting_count = m.posting_count            THEN 'match'
        ELSE 'count differs'
    END                                                  AS status
FROM res_top_skills h
FULL OUTER JOIN mr_skill_counts m ON h.skill = m.skill
ORDER BY ABS(COALESCE(h.posting_count, 0) - COALESCE(m.posting_count, 0)) DESC;

-- D9 done-when: this returns only 'match', or every other row is explained.
SELECT status, COUNT(*) AS skills FROM res_reconciliation GROUP BY status;
SELECT * FROM res_reconciliation WHERE status <> 'match' LIMIT 40;
