CREATE DATABASE IF NOT EXISTS jobmarket
  COMMENT 'Job Market & Skill Demand Analytics'
  LOCATION '/user/hive/warehouse/jobmarket.db';

USE jobmarket;

DROP TABLE IF EXISTS jobs_raw;

CREATE EXTERNAL TABLE jobs_raw (
  title               STRING,
  job_id              STRING,
  currency            STRING,
  job_uploaded        STRING,
  company_name        STRING,
  tags_and_skills     STRING,
  experience          STRING,
  salary              STRING,
  location            STRING,
  company_id          STRING,
  reviews_count       STRING,
  aggregate_rating    STRING,
  minimum_salary      STRING,
  maximum_salary      STRING,
  minimum_experience  STRING,
  maximum_experience  STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
  'separatorChar' = ',',
  'quoteChar'     = '"'
)
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/jobs_raw'
TBLPROPERTIES ('skip.header.line.count' = '1');

SELECT 'jobs_raw row count' AS check_name, COUNT(*) AS value FROM jobs_raw;

SELECT
  COUNT(*)                                                                         AS total_rows,
  SUM(CASE WHEN title IS NULL OR title = '' THEN 1 ELSE 0 END)                     AS blank_title,
  SUM(CASE WHEN tags_and_skills IS NULL OR tags_and_skills = '' THEN 1 ELSE 0 END) AS blank_skills,
  SUM(CASE WHEN salary IS NULL OR salary = '' THEN 1 ELSE 0 END)                   AS blank_salary,
  SUM(CASE WHEN experience IS NULL OR experience = '' THEN 1 ELSE 0 END)           AS blank_experience
FROM jobs_raw;

SELECT title, company_name, experience, salary, location FROM jobs_raw LIMIT 10;

SELECT
  COUNT(*)                                                              AS total_rows,
  SUM(CASE WHEN LOWER(salary) LIKE '%not disclosed%' THEN 1 ELSE 0 END) AS undisclosed,
  ROUND(100.0 * SUM(CASE WHEN LOWER(salary) LIKE '%not disclosed%' THEN 1 ELSE 0 END)
        / COUNT(*), 1)                                                  AS pct_undisclosed
FROM jobs_raw;

DROP TABLE IF EXISTS jobs_clean;

CREATE EXTERNAL TABLE jobs_clean (
  job_id          STRING,
  job_title       STRING,
  job_title_norm  STRING,
  company         STRING,
  location        STRING,
  city            STRING,
  industry        STRING,
  functional_area STRING,
  role_category   STRING,
  posted_date     DATE,
  salary_raw      STRING,
  salary_min      DOUBLE,
  salary_max      DOUBLE,
  salary_mid      DOUBLE,
  salary_flag     STRING,
  experience_raw  STRING,
  exp_min         DOUBLE,
  exp_max         DOUBLE,
  exp_mid         DOUBLE,
  exp_flag        STRING,
  exp_band        STRING,
  skills          ARRAY<STRING>,
  skill_count     INT
)
STORED AS PARQUET
LOCATION '/user/hive/warehouse/jobs_clean';

MSCK REPAIR TABLE jobs_clean;

SELECT 'jobs_clean row count' AS check_name, COUNT(*) AS value FROM jobs_clean;

SELECT
  COUNT(*)                                                AS rows_total,
  SUM(CASE WHEN salary_mid IS NOT NULL THEN 1 ELSE 0 END) AS rows_with_salary,
  ROUND(100.0 * SUM(CASE WHEN salary_mid IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 1)
                                                          AS pct_with_salary,
  SUM(CASE WHEN size(skills) > 0 THEN 1 ELSE 0 END)       AS rows_with_skills,
  ROUND(AVG(skill_count), 2)                              AS avg_skills_per_posting,
  COUNT(DISTINCT city)                                    AS distinct_cities
FROM jobs_clean;

ANALYZE TABLE jobs_clean COMPUTE STATISTICS;
