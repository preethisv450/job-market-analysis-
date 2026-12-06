#!/usr/bin/env bash
# D10 — Run the whole batch pipeline: raw CSV -> HDFS -> Spark/MapReduce on YARN -> MongoDB.
#
#     bash run_pipeline.sh            # everything, with every check
#     bash run_pipeline.sh --quick    # faster demo run: skip the audits and raw-row jobs
#     bash run_pipeline.sh --from d6  # resume at a step
#     bash run_pipeline.sh --list     # list the steps
#
# Each run's report: out/pipeline/run_<time>/pipeline.md. The D10 run: data/docs/d10-pipeline.md

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source cluster/env.sh
exec python3 src/run_pipeline.py "$@"
