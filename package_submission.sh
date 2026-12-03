#!/usr/bin/env bash
#
# D20 — Assemble the final submission package.
#
#   bash package_submission.sh
#   bash package_submission.sh --name JobMarketAnalytics_Preethi
#
# Checks that every graded deliverable exists before zipping, and refuses to
# build a package with a missing piece rather than letting you discover it
# after submission. Raw data and model binaries are excluded: they are large
# and regenerable, and most submission portals cap upload size.

set -uo pipefail

NAME="JobMarket_SkillDemand_Analytics"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --name) NAME="$2"; shift 2 ;;
    *) echo "Unknown option: $1"; exit 1 ;;
  esac
done

cd "$(dirname "$0")" || exit 1
STAMP="$(date +%Y%m%d)"
PKG="${NAME}_${STAMP}"
STAGE="dist/${PKG}"

echo "========================================================"
echo "D20 submission package: ${PKG}"
echo "========================================================"

# ---------------------------------------------------------------------------
# Pre-flight. Every graded deliverable, with the command that produces it.
# ---------------------------------------------------------------------------
MISSING=0

check() {
  local path="$1" label="$2" fix="$3"
  if [[ -e "$path" ]]; then
    printf '  [ok]      %-42s\n' "$label"
  else
    printf '  [MISSING] %-42s -> %s\n' "$label" "$fix"
    MISSING=$((MISSING + 1))
  fi
}

echo
echo "Checking deliverables:"
check "data/docs/data-dictionary.md"        "D1  data dictionary"        "python3 src/make_data_dictionary.py"
check "data/docs/data-quality-notes.md"     "D2  data quality notes"     "python3 src/profile_data.py"
check "src/hive_ddl.sql"                    "D3  Hive DDL"               "already in the repo"
check "src/parse_rules.py"                  "D4  parsing rules"          "already in the repo"
check "data/docs/skills-dictionary.csv"     "D5  skills dictionary"      "python3 src/skills.py --export-dictionary"
check "src/hive_queries.sql"                "D6-D8 Hive queries"         "already in the repo"
check "out/results/res_top_skills.csv"      "D6  top skills result"      "python3 src/run_queries_local.py"
check "out/results/res_city_demand.csv"     "D7  city result"            "python3 src/run_queries_local.py"
check "out/results/res_exp_vs_salary.csv"   "D8  experience result"      "python3 src/run_queries_local.py"
check "data/docs/findings-d10.md"           "D10 findings note"          "python3 src/generate_findings.py"
check "out/results/model_metrics.json"      "D11-D13 model metrics"      "python3 src/train_salary.py --local"
check "out/results/skill_nodes.csv"         "D14 graph ranking"          "python3 src/skill_graph.py --local"
check "out/results/skill_graph_insights.md" "D15 network insights"       "python3 src/skill_graph.py --local"
check "report/final-report.md"              "D18-D19 report"             "python3 src/generate_report.py"

if [[ $MISSING -gt 0 ]]; then
  echo
  echo "${MISSING} deliverable(s) missing. Run the commands above, then try again."
  echo "Package NOT created."
  exit 1
fi

# Warn about unwritten report sections without blocking the build.
if [[ -f report/final-report.md ]]; then
  TODO=$(grep -c "WRITE THIS" report/final-report.md 2>/dev/null || echo 0)
  if [[ "$TODO" -gt 0 ]]; then
    echo
    echo "  WARNING: report/final-report.md still has ${TODO} 'WRITE THIS' sections."
    echo "           Fill them in before you submit. Packaging anyway."
  fi
fi

# ---------------------------------------------------------------------------
# Stage the files.
# ---------------------------------------------------------------------------
echo
echo "Staging files..."
rm -rf "dist/${PKG}" "dist/${PKG}.zip"
mkdir -p "${STAGE}"/{src,docs,results,report}

cp -r src/* "${STAGE}/src/" 2>/dev/null
rm -rf "${STAGE}/src/__pycache__" "${STAGE}/src/dashboard/__pycache__"

cp data/docs/*.md data/docs/*.csv "${STAGE}/docs/" 2>/dev/null
cp out/results/*.csv out/results/*.json out/results/*.md "${STAGE}/results/" 2>/dev/null
cp report/final-report.* "${STAGE}/report/" 2>/dev/null
cp README.md requirements.txt package_submission.sh "${STAGE}/" 2>/dev/null

# A small sample of the data so a reviewer can run the pipeline, without
# shipping the whole dataset.
if [[ -f data/raw/jobs.csv ]]; then
  mkdir -p "${STAGE}/data/raw"
  head -501 data/raw/jobs.csv > "${STAGE}/data/raw/jobs_sample_500.csv"
  echo "  included a 500-row data sample"
fi

# ---------------------------------------------------------------------------
# Manifest, so the examiner can see what is in the package.
# ---------------------------------------------------------------------------
{
  echo "# Submission manifest"
  echo
  echo "Project: Job Market & Skill Demand Analytics"
  echo "Packaged: $(date '+%Y-%m-%d %H:%M')"
  echo
  echo "## Contents"
  echo
  echo "- src/      all pipeline code, including the Scala GraphX job"
  echo "- docs/     data dictionary, quality notes, skills dictionary, findings"
  echo "- results/  query outputs, model metrics, graph ranking, insights"
  echo "- report/   the final report"
  echo "- data/raw/ 500-row sample of the dataset"
  echo
  echo "## How to reproduce"
  echo
  echo '```bash'
  echo "pip install -r requirements.txt"
  echo "python3 src/clean_jobs_spark.py --input data/raw/jobs_sample_500.csv --output out/jobs_clean --local"
  echo "python3 src/run_queries_local.py"
  echo "python3 src/train_salary.py --input out/jobs_clean --local"
  echo "python3 src/skill_graph.py --input out/jobs_clean --local"
  echo "streamlit run src/dashboard/app.py"
  echo '```'
  echo
  echo "## File inventory"
  echo
  find "${STAGE}" -type f | sed "s|${STAGE}/||" | sort | sed 's/^/- /'
} > "${STAGE}/MANIFEST.md"

# ---------------------------------------------------------------------------
# Zip it.
# ---------------------------------------------------------------------------
echo
if command -v zip >/dev/null 2>&1; then
  (cd dist && zip -qr "${PKG}.zip" "${PKG}")
  SIZE=$(du -h "dist/${PKG}.zip" | cut -f1)
  echo "========================================================"
  echo "Created dist/${PKG}.zip  (${SIZE})"
  echo "========================================================"
else
  tar -czf "dist/${PKG}.tar.gz" -C dist "${PKG}"
  echo "zip not found, created dist/${PKG}.tar.gz instead"
fi

FILES=$(find "${STAGE}" -type f | wc -l)
echo
echo "${FILES} files packaged. Staged copy left in ${STAGE} so you can inspect it."
echo
echo "Before you submit:"
echo "  1. Open the report and confirm no 'WRITE THIS' markers remain."
echo "  2. Confirm the numbers in the report match results/model_metrics.json."
echo "  3. Push the repo:  git add -A && git commit -m 'Final submission' && git push"
echo "  4. Do the demo rehearsal with the dashboard running from a clean start."
