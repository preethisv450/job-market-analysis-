# Career fit view (match score, skill-gap roadmap, resume improver)

A fifth view in the dashboard, added after D20. It turns the market data we
already have into advice for one person: how well their resume fits a job,
what to learn next, and how to fix the resume itself.

## No new dataset, no API key needed

Everything comes from what the pipeline already produced:

| Part | Uses |
|---|---|
| Reading skills from a resume or posting | the 139-skill dictionary in `src/skills.py` |
| Role profiles ("what does a Data Analyst need?") | `role_skill_counts` if loaded, else job titles + skills in `salary_predictions` |
| Demand and pay of each missing skill | `top_skills`, `skill_premium` |
| "You know X, which goes with Y" | `skill_edges` (lift from D14-D15) |
| Free courses | `data/career/free_courses.csv` (hand-checked), plus YouTube and freeCodeCamp search links for every other skill |

A downloaded dataset (for example a Kaggle "skills per job" file) would use
different skill names and a different market, so its numbers would not match
the rest of the dashboard. The API key is optional and only adds
natural-language rewrites of weak bullets; the rules already find them and
suggest a fix.

## How the match score works

Each core skill of the target counts by how often the target's postings ask
for it. For a role, core skills are those asked by at least 10% of its
postings (top 15, at least 5); for a pasted posting, every skill it names
counts equally. The score is the share of that weight the resume covers. A
missing skill's "points if added" is its weight, so the roadmap is just the
missing skills in order of points, with the score after each step.

## Resume improver

Rule-based: a bullet is weak if it opens with "responsible for", "worked on",
"helped" and similar, lacks an action verb, has no number, uses I/my/we, or is
too long or too short. The suggested rewrite swaps the opener for a verb and
adds placeholders such as `[add a result: by X%]`; it never invents a number.
The ATS check scores readable text, contact details, standard section
headings, length, tables, pictures, unusual symbols, and (35 of 100 points)
how many of the target's keywords appear.

Optional Claude rewrite: `pip install anthropic`, set `ANTHROPIC_API_KEY`
(and optionally `CAREER_LLM_MODEL`, default `claude-haiku-5-5`). The button
only appears with the key set, and only sends the weak bullets after the
user ticks the consent box.

## Jobs that fit you

Once role profiles are available, the view scores your skills against every
job title with 20+ postings and lists the 10 best fits (match %, core skills
you have, what to learn next). The best fit is preselected as the target, so
the Match, Roadmap and Resume tabs open on it; pick any other role to switch.

## Role profiles on the full data (for Pragna)

The 2,000-row sample has at most 15 postings per title, so "Jobs that fit
you" and "A role from the data" need the full data. Easiest: on the machine
with MongoDB and the D13 `salary_predictions`, run

```bash
python3 src/dashboard/build_role_skills.py
```

It writes `data/docs/results/role_skill_counts.csv`. Commit that file and
every laptop gets the list, MongoDB or not. Or build the same table in Hive:

```sql
-- Hive, same style as hive_queries.sql (reads jobmarket.jobs_clean)
DROP TABLE IF EXISTS res_role_skill_counts;
CREATE TABLE res_role_skill_counts AS
WITH roles AS (
    SELECT job_title_norm AS role, COUNT(*) AS role_postings
    FROM jobs_clean
    WHERE job_title_norm IS NOT NULL
    GROUP BY job_title_norm
    HAVING COUNT(*) >= 20
)
SELECT r.role, s.skill, COUNT(*) AS postings, r.role_postings
FROM jobs_clean j
LATERAL VIEW explode(j.skills) s AS skill
JOIN roles r ON r.role = j.job_title_norm
WHERE s.skill IS NOT NULL AND s.skill <> ''
GROUP BY r.role, s.skill, r.role_postings;
```

Columns: `role, skill, postings, role_postings`. Export it as
`data/docs/results/role_skill_counts.csv` (or load it into MongoDB as
`role_skill_counts`). The view picks it up on its own.

## Tests

`python src/dashboard/test_dashboard.py` opens the view and runs 8 career
checks (scoring, role weighting, the "jobs that fit you" ranking, courses, resume rules, DOCX/PDF reading,
offline by default, and the view end to end). The other four views and their
checks are unchanged.
