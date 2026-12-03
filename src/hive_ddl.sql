-- ===========================================================================
-- D3 / D5 — Hive schema for the job market project
--
-- D3: create the database and an EXTERNAL table over the raw CSV in HDFS,
--     then verify the row count against the source file.
-- D5: once Pragna's Spark job has written cleaned Parquet, create the clean
--     table over it. This is the table every D6-D8 query reads.
--
-- Run it:
--     hive -f src/hive_ddl.sql
-- or inside Beeline:
--     beeline -u jdbc:hive2://localhost:10000 -f src/hive_ddl.sql
--
-- Both tables are EXTERNAL on purpose: dropping the table leaves the data in
-- HDFS, so a mistake here never destroys Pragna's ingestion work.
-- ===========================================================================

CREATE DATABASE IF NOT EXISTS jobmarket
  COMMENT 'Job Market & Skill Demand Analytics'
  LOCATION '/user/hive/warehouse/jobmarket.db';

USE jobmarket;

-- ---------------------------------------------------------------------------
-- D3 — Raw layer. Every column is STRING: the raw CSV has "Not Disclosed" in
-- the salary column and "5 - 10 yrs" in experience, so typing them here would
-- silently NULL out most of the file. Parsing happens in the Spark job.
--
-- OpenCSVSerde handles the quoted commas inside job titles and skill lists.
-- Change the column list to match your dataset's header order if it differs.
-- ---------------------------------------------------------------------------

DROP TABLE IF EXISTS jobs_raw;

CREATE EXTERNAL TABLE jobs_raw (
  uniq_id                 STRING,
  crawl_timestamp         STRING,
  job_title               STRING,
  job_salary              STRING,
  job_experience_required STRING,
  key_skills              STRING,
  role_category           STRING,
  location                STRING,
  functional_area         STRING,
  industry                STRING,
  company_name            STRING,
  role                    STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
  'separatorChar' = ',',
  'quoteChar'     = '"',
  'escapeChar'    = '\\'
)
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/jobs_raw'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- D3 done-when check. The first number must equal (wc -l of the CSV) - 1.
SELECT 'jobs_raw row count' AS check_name, COUNT(*) AS value FROM jobs_raw;

-- A second check worth keeping: no column should be entirely null, which is
-- what you see when the SERDE separator or the column order is wrong.
SELECT
  COUNT(*)                                             AS total_rows,
  SUM(CASE WHEN job_title  IS NULL OR job_title  = '' THEN 1 ELSE 0 END) AS blank_title,
  SUM(CASE WHEN key_skills IS NULL OR key_skills = '' THEN 1 ELSE 0 END) AS blank_skills,
  SUM(CASE WHEN job_salary IS NULL OR job_salary = '' THEN 1 ELSE 0 END) AS blank_salary
FROM jobs_raw;


-- ---------------------------------------------------------------------------
-- D5 — Clean layer. Written by src/clean_jobs_spark.py as Parquet.
--
-- skills is ARRAY<STRING> of canonical names, which is what lets the D6 query
-- use LATERAL VIEW explode instead of string splitting. salary_* and exp_* are
-- real numbers and are NULL where the posting did not disclose them.
-- ---------------------------------------------------------------------------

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

-- Parquet written outside Hive needs the metadata refreshed before the first read.
MSCK REPAIR TABLE jobs_clean;

-- D5 done-when checks.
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

-- Optional but useful before the heavy D6-D8 queries: column statistics make
-- Hive pick better join and group-by plans.
ANALYZE TABLE jobs_clean COMPUTE STATISTICS;
