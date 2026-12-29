#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export C360_WORK="${C360_WORK:-$PWD/work}"
export C360_TARGET="${C360_TARGET:-local}"
export DBT_SEND_ANONYMOUS_USAGE_STATS=false
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---master local[4] --driver-memory 2g pyspark-shell}"
bin="${C360_BIN:-$PWD/.venv/bin}"
case "${1:-all}" in
  transform)
    if [[ "$C360_TARGET" == redshift ]]; then
      "$bin/python" pipeline/emr.py
    elif [[ "$C360_TARGET" == local ]]; then
      "${SPARK_PYTHON:-$bin/python}" pipeline/spark_job.py
    else exit 2; fi ;;
  load) "$bin/python" pipeline/load.py ;;
  model) "$bin/dbt" build --profiles-dir warehouse --project-dir warehouse --target "$C360_TARGET" ;;
  report) "$bin/python" pipeline/report.py ;;
  all) for step in transform load model report; do bash run.sh "$step"; done ;;
  *) exit 2 ;;
esac
