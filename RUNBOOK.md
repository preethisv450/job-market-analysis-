# Preethi's runbook — D1 to D20

Every day of your timeline, with the exact commands to run and the check that
says you are done. Work top to bottom. Each day assumes the previous one
finished.

Two things to know before you start.

**Everything runs locally first.** Each day's commands come in a local form
(works on your laptop, no cluster) and a cluster form (HDFS, Hive, YARN). Do
the local one first, always: it is faster, the errors are readable, and if the
cluster breaks the day before the demo you still have working output.

**`out/` is regenerated, `data/docs/` is committed.** Anything under `out/` can
be rebuilt by re-running a script. The documents under `data/docs/` and
`report/` are your graded deliverables, so they go into git.

Run this once, now, before D1:

```bash
cd job-market-analysis
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
git init && git add -A && git commit -m "Project scaffold"
```

If `pip` refuses because the machine manages its Python:

```bash
pip install --break-system-packages -r requirements.txt
```

---

# Week 1 — Foundations

## D1 — Dataset study and data dictionary

You are producing a document that says what every column means. Do this before
writing any query, because every later decision depends on knowing which
column holds what.

```bash
# 1. Put the dataset in place (download it from Kaggle first)
mkdir -p data/raw
cp ~/Downloads/<your-dataset>.csv data/raw/jobs.csv

# No dataset yet? Generate a realistic stand-in and keep moving:
python3 src/make_sample_data.py --rows 5000

# 2. Check the code recognises your columns. Do this FIRST.
python3 src/config.py

# 3. Build the data dictionary
python3 src/make_data_dictionary.py

# 4. Read it, then fill in any column marked TODO
cat data/docs/data-dictionary.md

# 5. Commit
git add data/docs/data-dictionary.md src/config.py
git commit -m "D1: data dictionary"
```

Step 2 is the one that saves you days. It prints how each header in your CSV
maps to the canonical names the code uses. If a column you need says
`(not found)`, open `src/config.py` and add the real header to
`COLUMN_ALIASES`. Nothing else in the project needs to change.

**Done when:** `data/docs/data-dictionary.md` is committed, every column has a
meaning written (no TODO left), and the readiness check at the bottom says all
required columns are present.

## D2 — Data profiling

You are producing counts: what is missing, what is duplicated, and every
format the salary and experience columns use. The format tables are what tell
you which parsing rules D4 has to handle.

```bash
# Whole file (default). Use --rows 50000 if the file is huge and slow.
python3 src/profile_data.py

cat data/docs/data-quality-notes.md

git add data/docs/data-quality-notes.md
git commit -m "D2: data quality notes"
```

Three numbers to write down somewhere you will see them again, because they
shape the rest of the project:

- what percentage of postings disclose a salary
- how many duplicate re-posts there are
- how many distinct salary format patterns exist

**Done when:** the quality notes are committed and you can state the
salary-disclosure percentage from memory. If it is under about 40%, say so to
Pragna and Nishanth today, not in week 3 — it limits what the model and the
dashboard can claim.

## D3 — Hive external table over HDFS

```bash
# --- Local alternative, if the cluster is not ready ---
# Skip to D4. You can do D6-D8 through Spark SQL and come back to Hive later.

# --- Cluster ---
# 1. Services up
start-dfs.sh
start-yarn.sh
jps          # expect NameNode, DataNode, ResourceManager, NodeManager

# 2. Land the raw file in HDFS
hdfs dfs -mkdir -p /user/hive/warehouse/jobs_raw
hdfs dfs -put -f data/raw/jobs.csv /user/hive/warehouse/jobs_raw/
hdfs dfs -ls -h /user/hive/warehouse/jobs_raw

# 3. Create the database and the external table
hive -f src/hive_ddl.sql

# 4. The check that matters: Hive's count must match the file
wc -l data/raw/jobs.csv                 # subtract 1 for the header
hive -e "USE jobmarket; SELECT COUNT(*) FROM jobs_raw;"
```

If the two numbers disagree, it is almost always one of three things: the
header is being counted (check `skip.header.line.count` in the DDL), the HDFS
directory has an extra file in it from an earlier attempt (`hdfs dfs -ls` and
remove it), or the SERDE separator is wrong for your file.

If the column order in `src/hive_ddl.sql` does not match your CSV's header,
edit the column list in the `jobs_raw` block to match. The order must be the
positional order in the file.

```bash
git add src/hive_ddl.sql && git commit -m "D3: Hive external table over HDFS"
```

**Done when:** `SELECT COUNT(*) FROM jobs_raw` equals your line count minus
one, and the blank-column check in the DDL output shows no column that is
entirely empty.

## D4 — Salary and experience parsing rules

This is the day that decides whether every number in the project is
trustworthy. The rules are already written; your job is to confirm they handle
*your* dataset's formats and then hand them to Pragna.

```bash
# 1. The rules against their test suite
python3 src/test_parse_rules.py
# expect: 37 passed, 0 failed

# 2. See them work on examples
python3 src/parse_rules.py

# 3. Now the real check: your own dataset's formats.
#    D2 already listed them. Compare against what the rules produce.
grep -A20 "How the D4 rules handle them" data/docs/data-quality-notes.md
```

Look at the `unparseable` row. If it is more than a percent or two, there is a
format in your data the rules do not cover. Find examples and add a rule:

```bash
# Find what is failing
python3 - <<'PY'
import pandas as pd, sys
sys.path.insert(0, "src")
from config import raw_csv_path, resolve_columns, C
from parse_rules import parse_salary
df = pd.read_csv(raw_csv_path(), low_memory=False)
col = resolve_columns(df.columns)[C.SALARY_RAW]
bad = df[df[col].map(lambda v: parse_salary(v).salary_flag) == "unparseable"][col]
print(f"{len(bad):,} unparseable values. Most common:")
print(bad.value_counts().head(20))
PY

# Add the pattern to parse_rules.py, add a test for it, re-run
python3 src/test_parse_rules.py
```

Then tell Pragna the rules are ready. The four things she needs to know:

1. undisclosed pay becomes NULL, never 0
2. everything is normalised to annual rupees (monthly × 12, lakh × 100000)
3. a range gives min, max and midpoint; the midpoint is what analysis uses
4. parsed values outside ₹50,000 to ₹10 crore a year are flagged and excluded

```bash
git add src/parse_rules.py src/test_parse_rules.py
git commit -m "D4: salary and experience parsing rules, tested"
```

**Done when:** tests pass, `unparseable` is near zero on your data, and Pragna
has the rules.

## D5 — Skills dictionary, cleaning job, Hive table repointed

Milestone day. Two deliverables plus the hand-off.

```bash
# 1. Export the dictionary and sanity-check extraction
python3 src/skills.py --export-dictionary
python3 src/skills.py --demo
```

The demo output is worth reading closely. `Java Script, java, Node JS` must
come out as three separate skills (`Java`, `JavaScript`, `Node.js`), not one
collapsed mess. That is the whole point of the dictionary.

```bash
# 2. Check your dataset's skills against the dictionary
grep -A6 "Skills column" data/docs/data-quality-notes.md
```

If "rows where the dictionary matched nothing" is high and your postings are
technical, you are missing skills. Find them:

```bash
python3 - <<'PY'
import sys, collections, re
sys.path.insert(0, "src")
import pandas as pd
from config import raw_csv_path, resolve_columns, C
from skills import extract_skills, _norm, CELL_SPLIT
df = pd.read_csv(raw_csv_path(), low_memory=False)
col = resolve_columns(df.columns)[C.SKILLS_RAW]
unmatched = collections.Counter()
for cell in df[col].dropna().head(20000):
    if not extract_skills(cell):
        for tok in CELL_SPLIT.split(_norm(cell)):
            tok = tok.strip()
            if 2 < len(tok) < 30:
                unmatched[tok] += 1
print("Most common unrecognised skill tokens:")
for tok, n in unmatched.most_common(40):
    print(f"  {n:>6}  {tok}")
PY
```

Add the real ones to `SKILL_DICTIONARY` in `src/skills.py`, re-export, repeat
until the unmatched list is only non-technical noise.

```bash
# 3. Run the cleaning job. LOCAL FIRST.
python3 src/clean_jobs_spark.py \
    --input data/raw/jobs.csv \
    --output out/jobs_clean \
    --local
```

Read the summary it prints. Rows written should be close to rows read minus
the duplicates it reports. If "with at least one skill" is low, go back to the
dictionary before continuing.

```bash
# 4. Same job on the cluster
spark-submit --master yarn --deploy-mode client \
    --num-executors 4 --executor-memory 2G \
    --py-files src/config.py,src/parse_rules.py,src/skills.py \
    src/clean_jobs_spark.py \
    --input hdfs:///user/hive/warehouse/jobs_raw \
    --output hdfs:///user/hive/warehouse/jobs_clean
```

`--py-files` is mandatory here. Without it the executors cannot import
`parse_rules` and the job dies on its first task with `ModuleNotFoundError`.

```bash
# 5. Repoint Hive at the cleaned Parquet
hive -e "USE jobmarket; MSCK REPAIR TABLE jobs_clean; SELECT COUNT(*) FROM jobs_clean;"

# 6. Verify the clean table looks right
hive -e "USE jobmarket;
  SELECT COUNT(*) AS rows,
         SUM(CASE WHEN salary_mid IS NOT NULL THEN 1 ELSE 0 END) AS with_salary,
         ROUND(AVG(skill_count),2) AS avg_skills,
         COUNT(DISTINCT city) AS cities
  FROM jobs_clean;"

git add src/skills.py data/docs/skills-dictionary.csv src/clean_jobs_spark.py
git commit -m "D5: skills dictionary and cleaning job"
```

**D5 milestone done when:** data is in HDFS and cleaned, `jobs_clean` returns
rows in Hive, the skills dictionary is committed, and Pragna has both the
parsing rules and the dictionary.

---

# Week 2 — Core loop

## D6 — Hive query: most demanded skills

```bash
# Local first: runs the same SQL from src/hive_queries.sql through Spark SQL
python3 src/run_queries_local.py

# Look at the top skills
column -s, -t out/results/res_top_skills.csv | head -25
```

```bash
# On the cluster, the real Hive run
hive -f src/hive_queries.sql

# Or just this query while you iterate
hive -e "USE jobmarket;
  SELECT skill, COUNT(*) AS postings
  FROM jobs_clean LATERAL VIEW explode(skills) s AS skill
  WHERE skill IS NOT NULL
  GROUP BY skill ORDER BY postings DESC LIMIT 25;"
```

The `LATERAL VIEW explode` is the thing to be able to explain: `skills` is an
`ARRAY<STRING>`, so explode gives one row per posting-skill pair and the
grouping is a plain count. If D5 had stored a delimited string instead you
would be splitting and trimming inside the query.

**Done when:** you have a top-skills table and the ranking is plausible. If
something absurd is at the top (a stopword, an empty string), fix the
dictionary and re-run D5 — do not patch it in the query.

## D7 — Postings by location, average salary by role

```bash
python3 src/run_queries_local.py        # already produces both

column -s, -t out/results/res_city_demand.csv
column -s, -t out/results/res_salary_by_role.csv | head -20
```

```bash
# Cluster
hive -e "USE jobmarket; SELECT * FROM res_city_demand ORDER BY posting_count DESC LIMIT 15;"
hive -e "USE jobmarket; SELECT * FROM res_salary_by_role ORDER BY avg_salary DESC LIMIT 20;"
```

Two things to be ready to defend. The role query groups on `job_title_norm`,
not the raw title, because the raw column holds `SR. DATA ENGINEER` and
`Senior Data Engineer` as different strings. And it has
`HAVING COUNT(*) >= 20`, because a title with three postings produces a
meaningless average that would otherwise top the ranking.

**Done when:** both result tables exist and you can explain why the role query
normalises titles and filters small groups.

## D8 — Experience versus salary

```bash
python3 src/run_queries_local.py
column -s, -t out/results/res_exp_vs_salary.csv
column -s, -t out/results/res_salary_by_exp_year.csv
```

```bash
hive -e "USE jobmarket; SELECT * FROM res_exp_vs_salary;"
```

The bands come from `experience_band()` in `src/parse_rules.py`, and the SQL
orders by the same names. That is deliberate: one definition, used by the
Python and the SQL, so the report cannot quote two different sets of
boundaries.

Look at `p25_salary` and `p75_salary` across bands. The spread widening with
seniority is a real finding and it is worth a sentence in the report: it means
experience explains less about pay as careers progress, and it predicts that
the week-3 model will be weaker on senior roles.

**Done when:** the experience table exists and you have noted whether the
spread widens.

## D9 — Reconcile with Pragna's MapReduce counts

```bash
# 1. Get her output
hdfs dfs -ls /user/hive/warehouse/mr_skill_counts
hdfs dfs -getmerge /user/hive/warehouse/mr_skill_counts out/mr_skill_counts.tsv
head out/mr_skill_counts.tsv

# 2. Compare
python3 src/reconcile_counts.py \
    --hive out/results/res_top_skills.csv \
    --mapreduce out/mr_skill_counts.tsv

# Allow a small tolerance if you agree one with her
python3 src/reconcile_counts.py \
    --hive out/results/res_top_skills.csv \
    --mapreduce out/mr_skill_counts.tsv \
    --tolerance 1.0
```

```bash
# Or entirely in Hive
hive -e "USE jobmarket; SELECT status, COUNT(*) FROM res_reconciliation GROUP BY status;"
hive -e "USE jobmarket; SELECT * FROM res_reconciliation WHERE status <> 'match' LIMIT 40;"
```

The script suggests a likely cause for each mismatch. The usual three:

- **skill only in MapReduce** — her mapper is not canonicalising, so `JS` and
  `JavaScript` are separate for her and merged for you. Expected; explain it.
- **her count higher** — she is counting the duplicate re-posts your cleaning
  drops. Also expected.
- **your count higher** — usually a posting listing the same skill twice,
  which the cleaned array de-duplicates. Check one example by hand.

The deliverable is agreement or an explanation, not identical numbers. Write
the explanation down today; it goes straight into the report's limitations.

```bash
git add data/docs/d9-reconciliation.csv
git commit -m "D9: Hive vs MapReduce reconciliation"
```

**Done when:** every non-matching skill has a cause you and Pragna both accept.

## D10 — First findings in plain language

```bash
python3 src/generate_findings.py
cat data/docs/findings-d10.md
```

Now edit it. The script fills in every number and writes a first pass at the
interpretation; what it cannot do is decide what matters. Go through and:

- cut any finding you would not defend out loud
- add the one thing you noticed that the script did not
- check each claim against the CSV it came from

Then send it to Nishanth. The last section of the note lists the five charts
he needs, which is the hand-off.

```bash
git add data/docs/findings-d10.md
git commit -m "D10: first findings"
```

**D10 milestone done when:** batch analytics are complete, the findings note
is shared, and Nishanth has three charts live on real data.

---

# Week 3 — Salary prediction and skill graph

## D11 — Linear Regression baseline

```bash
# Baseline only, untuned. This is D11's deliverable: first scores.
python3 src/train_salary.py --input out/jobs_clean --local --models lr
```

Read three numbers: RMSE in lakhs, R², and how many rows it trained on. If
training rows look far too low, the salary column is not parsing — go back to
D4 before tuning anything.

```bash
# Cluster
spark-submit --master yarn --deploy-mode client \
    --num-executors 4 --executor-memory 4G \
    --py-files src/config.py,src/parse_rules.py,src/skills.py \
    src/train_salary.py --input hdfs:///user/hive/warehouse/jobs_clean --models lr
```

If Pragna's full feature set is not ready, this still runs: the script builds
its own features from the cleaned Parquet. That is the "start on a small
feature sample" fallback in your timeline, and it means D11 is never blocked.

**Done when:** you have a baseline RMSE and R² written down. Expect modest
numbers; a linear model on advertised salary usually lands around R² 0.3-0.5
on real data. That is the point of a baseline.

## D12 — Random Forest and GBT, tuned

```bash
# All three, with cross-validated grids. This takes a while; start it and
# write the D17 interpretation notes while it runs.
python3 src/train_salary.py --input out/jobs_clean --local --models lr,rf,gbt --tune

# Faster, if you are short on time
python3 src/train_salary.py --input out/jobs_clean --local --models rf,gbt --tune --folds 3
```

```bash
# Cluster, with more memory for the grids
spark-submit --master yarn --deploy-mode client \
    --num-executors 6 --executor-memory 4G --driver-memory 4G \
    --py-files src/config.py,src/parse_rules.py,src/skills.py \
    src/train_salary.py --input hdfs:///user/hive/warehouse/jobs_clean \
    --models lr,rf,gbt --tune
```

The script prints the selected hyperparameters for each model. Copy them into
your notes; the report should state what was tuned and what won.

**Done when:** all three models have trained and `out/results/model_metrics.json`
holds their metrics.

## D13 — Compare, choose, save

The comparison is printed by the same run; this day is about interrogating it.

```bash
cat out/results/model_metrics.json | python3 -m json.tool | head -40
column -s, -t out/results/feature_importance.csv | head -20
```

Four checks before you accept the winner:

```bash
# 1. Is the gain over the baseline real, or noise? Re-run with a different
#    split and see whether the ranking holds.
python3 src/train_salary.py --input out/jobs_clean --local --models lr,rf,gbt --seed 7

# 2. Does the model depend on skills at all? Compare with them removed.
python3 src/train_salary.py --input out/jobs_clean --local --models gbt --no-skills

# 3. Was the log transform worth it?
python3 src/train_salary.py --input out/jobs_clean --local --models gbt --no-log-target

# 4. Sanity: is any single feature suspiciously dominant?
head -10 out/results/feature_importance.csv
```

Check 1 is the one that protects you in a viva: if the winner changes with the
seed, the difference between the models is not real and you should say the
two are equivalent rather than claiming one is better.

Check 4 matters too. If one feature carries almost all the importance, look at
whether it leaks the answer. A feature derived from salary would, and reporting
R² from a leak is the one mistake that sinks a project.

If your R² comes out above about 0.95 on real data, be suspicious rather than
pleased — on the synthetic sample data that is expected, because its salaries
follow a formula.

```bash
git add out/results/model_metrics.json out/results/feature_importance.csv
git commit -m "D13: model comparison, GBT selected"
```

Tell Pragna which model won and that it is saved at `out/models/best_model`.

**Done when:** you have a comparison table, a chosen model with a reason, and
the stability check done.

## D14 — GraphX skill network: degree and PageRank

```bash
# PySpark version: builds the graph, PageRank, clusters, insights
python3 src/skill_graph.py --input out/jobs_clean --local

column -s, -t out/results/skill_nodes.csv | head -20
```

```bash
# The GraphX (Scala) version, which is what your timeline names.
# spark-shell needs the call appended, because Scala has no top-level statements.
{ cat src/scala/SkillGraphX.scala;
  echo 'SkillGraphX.main(Array("out/jobs_clean","out/results/graphx_pagerank","5"))';
} > /tmp/run_graphx.scala

spark-shell --master "local[*]" -i /tmp/run_graphx.scala
```

```bash
# On the cluster
{ cat src/scala/SkillGraphX.scala;
  echo 'SkillGraphX.main(Array("hdfs:///user/hive/warehouse/jobs_clean","hdfs:///user/jobmarket/graphx_out","5"))';
} > /tmp/run_graphx.scala

spark-shell --master yarn -i /tmp/run_graphx.scala
```

Run both and compare the top ten. They will be close but not identical,
because GraphX's built-in PageRank ignores edge weights while the PySpark
version weights by co-occurrence count. Saying that in the report — two
implementations, same skills at the top, small ordering difference, here is
why — is worth more than presenting one number.

**Done when:** you have a ranked list of central skills, from both
implementations.

## D15 — Interpret the skill combinations

```bash
cat out/results/skill_graph_insights.md
column -s, -t out/results/skill_clusters.csv
```

Then edit the insights file in your own words. The three things to get right:

**Central is not the same as common.** PageRank ranks skills that appear
alongside many other skills across many postings. A skill can be frequent and
peripheral, or less frequent and central. That distinction is the finding.

**Pairs are ranked by lift, not frequency.** Frequency would just re-list the
popular skills, because common skills pair with everything. Lift asks whether
two skills appear together more than their individual popularity predicts. Be
ready to explain lift in one sentence: observed co-occurrence divided by what
you would expect if the two were independent.

**The clusters emerged, they were not assigned.** Nobody told the algorithm
about job titles; it grouped skills by which ones employers request together,
and the groups came out looking like career tracks. That is a genuine result
and it is also a validation of the method.

```bash
git add out/results/skill_graph_insights.md out/results/skill_clusters.csv
git commit -m "D15: skill network insights"
```

**D15 milestone done when:** analytics, the salary model and the skill network
are all on the dashboard. Push the results so Nishanth can load them:

```bash
python3 src/load_results.py
# no MongoDB? The dashboard reads out/results/*.csv directly.
streamlit run src/dashboard/app.py
```

---

# Week 4 — Harden and launch

## D16 — Kafka refresh (optional, and genuinely optional)

Your timeline says skip this if core work is unfinished. Take that seriously:
D17 to D20 are graded, this is not. Check first:

```bash
# Honest check: is everything above actually done?
bash package_submission.sh
```

If that reports anything missing, fix it and skip D16 entirely. Say in the
report that streaming was scoped out, which is a defensible engineering
decision, not a gap.

If D1-D15 are genuinely complete:

```bash
# 1. Start Kafka
$KAFKA_HOME/bin/zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties
$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

$KAFKA_HOME/bin/kafka-topics.sh --create --topic jobs-raw \
    --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
$KAFKA_HOME/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# 2. Consumer in one terminal. Match the package version to your Spark.
spark-submit --master "local[*]" \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    src/stream_jobs_kafka.py consume \
    --topic jobs-raw --output out/jobs_stream --checkpoint out/_ckpt --trigger 10

# 3. Producer in another
python3 src/stream_jobs_kafka.py produce --topic jobs-raw --rate 20 --limit 2000
```

`spark-submit --version` tells you which `spark-sql-kafka` version to use; a
mismatch fails immediately with `ClassNotFoundException`.

**Done when:** either a live skill count visibly updating in the consumer
terminal, or a line in the report saying streaming was out of scope and why.

## D17 — Finalise interpretation, insights and limitations

No new analysis today. You are deciding what the project found.

```bash
# Pull every number into one place to work from
python3 src/generate_findings.py
cat data/docs/findings-d10.md
cat out/results/skill_graph_insights.md
python3 -m json.tool out/results/model_metrics.json | head -40
```

Write answers to these, in prose, in your own words. They become sections 9
and 10 of the report:

1. The single most useful finding, and who it is useful to.
2. Where demand and pay disagree, and what that implies for a student.
3. Is the model accurate enough to be useful? For what, and for what not?
4. What surprised you, or where the data contradicted your expectation.
5. The five limitations: postings are not vacancies; salary results describe
   only the disclosing subset; skill counts depend on your dictionary;
   association is not causation; it is one snapshot in time.

Point 5 is where marks are won. A report that states its own limits clearly
reads as more competent than one that claims more than it showed.

**Done when:** you have written answers to all five, agreed with the team.

## D18 — Report: introduction, objectives, dataset, methodology

```bash
# Builds the report with every real number already in place
python3 src/generate_report.py

# Find the sections that need your writing
grep -n "WRITE THIS" report/final-report.md
```

Write sections 1 to 5 today. The numbers are already filled in from the
results, so you are writing argument, not hunting figures. For each
`WRITE THIS` marker, write the prose and delete the marker.

Section 4.1 lists the seven cleaning decisions. Read them and make sure you
can defend each one, because this is the likeliest viva question: *why did you
treat undisclosed salary as NULL instead of zero?*

```bash
git add report/final-report.md && git commit -m "D18: report first half"
```

**Done when:** sections 1 to 5 have no `WRITE THIS` markers left.

## D19 — Report: results, conclusion, references

```bash
# Regenerate so the numbers match your latest model run
python3 src/generate_report.py
grep -n "WRITE THIS" report/final-report.md
```

Write sections 6 to 13. Then verify every number, which is the part people
skip and lose marks for:

```bash
# Does the report's RMSE match the actual model run?
grep -i "rmse" report/final-report.md
python3 -m json.tool out/results/model_metrics.json | grep -A3 rmse

# Do the top skills in the report match the result table?
head -5 out/results/res_top_skills.csv
grep -A8 "Most demanded skills" report/final-report.md
```

Then export:

```bash
pandoc report/final-report.md -o report/final-report.docx
pandoc report/final-report.md -o report/final-report.pdf

# No pandoc? Install it, or open the .md in VS Code and print to PDF
sudo apt install pandoc texlive-xetex

git add report/ && git commit -m "D19: complete report draft"
```

**Done when:** no `WRITE THIS` markers anywhere, every quoted number traced
back to a result file, and the .docx or .pdf exists.

## D20 — Package and rehearse

```bash
# 1. Full pipeline from scratch, to prove it reproduces
rm -rf out/
python3 src/clean_jobs_spark.py --input data/raw/jobs.csv --output out/jobs_clean --local
python3 src/run_queries_local.py
python3 src/train_salary.py --input out/jobs_clean --local --models lr,rf,gbt
python3 src/skill_graph.py --input out/jobs_clean --local
python3 src/generate_findings.py
python3 src/generate_report.py

# 2. Package. It refuses to build if a deliverable is missing.
bash package_submission.sh

# 3. Push
git add -A
git commit -m "Final submission: Job Market & Skill Demand Analytics"
git push origin main
```

Then rehearse, with everything started cold:

```bash
python3 src/load_results.py
streamlit run src/dashboard/app.py
```

Walk the five tabs in order and say one sentence per tab. Have these four
answers ready, because they are what you will actually be asked:

- **Why Hive and not just Spark SQL?** Hive gives a persistent schema over
  HDFS that other tools and teammates query without writing Spark code; the
  external table also means dropping it never destroys the data.
- **Why is undisclosed salary NULL and not 0?** Zero is a claim that the job
  pays nothing. It would pull every average down and teach the model a value
  that does not exist in reality.
- **Why log-transform the salary?** Advertised pay is right-skewed, so on the
  rupee scale a few senior roles dominate the squared error and the model
  underfits the majority of postings.
- **Why lift instead of frequency for skill pairs?** Common skills pair with
  everything, so a frequency ranking just re-lists the popular skills. Lift
  measures whether two skills co-occur more than their individual popularity
  predicts.

Have a fallback: if Hive or MongoDB fails mid-demo, `run_queries_local.py`
reproduces every result through Spark SQL, and the dashboard reads the CSVs
directly. Know this before you need it.

**D20 milestone done when:** the zip exists, the repo is pushed, the dashboard
runs from a cold start, and you have rehearsed the four answers.

---

# If something breaks

| Symptom | Fix |
|---------|-----|
| `ModuleNotFoundError: No module named 'parse_rules'` | Add `--py-files src/config.py,src/parse_rules.py,src/skills.py` to `spark-submit`. |
| `OutOfMemoryError` during PageRank | The code calls `localCheckpoint()` every iteration to truncate the plan. If you removed it, put it back; caching is not a substitute. |
| Hive row count does not match the file | Header being counted, a stray file in the HDFS directory, or the wrong SERDE separator. |
| `jobs_clean` is empty in Hive | Parquet was written outside Hive: run `MSCK REPAIR TABLE jobs_clean;`. |
| Every salary is NULL | The salary column was not recognised. Run `python3 src/config.py` and check the mapping. |
| Model trains on very few rows | Same cause: salary parsing is failing. Fix D4 before touching the model. |
| R² above 0.95 on real data | Suspect leakage or that you are still on the synthetic sample. Check `feature_importance.csv` for a dominant feature. |
| Hive is down the day of the demo | `python3 src/run_queries_local.py` — same SQL, Spark SQL, no cluster. |
| MongoDB is down | Nothing to do. The dashboard falls back to `out/results/*.csv`. |
| Dashboard says "No results found" | Run the cleaning job and `run_queries_local.py` first. |

# What to commit and when

```bash
# End of every day
git add -A && git commit -m "D<n>: <what you finished>" && git push

# Never commit
#   data/raw/*.csv      the dataset, too large
#   out/models/         model binaries, regenerable
#   .venv/
```

Add a `.gitignore` if you have not:

```bash
cat > .gitignore <<'EOF'
.venv/
__pycache__/
*.pyc
data/raw/*.csv
out/
dist/
.ipynb_checkpoints/
spark-warehouse/
metastore_db/
derby.log
EOF

git add .gitignore && git commit -m "Add gitignore"
```
