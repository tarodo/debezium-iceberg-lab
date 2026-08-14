#!/usr/bin/env bash
# The scheduler. In this transport freshness is bounded by nothing except how
# often the pipeline runs, so the interval is the knob that corresponds to
# lab 1's MaxBatchSizeWait=30000 ms — 30s, so measurement 1 compares like with
# like. This container is a component and is counted as one in measurement 5.
set -uo pipefail

MODE="${DLT_MODE:-repl}"
INTERVAL="${DLT_INTERVAL_SECONDS:-30}"
SCRIPT="/app/scripts/pipeline_${MODE}.py"

echo "[dlt] mode=${MODE} interval=${INTERVAL}s script=${SCRIPT} data_dir=${DLT_DATA_DIR:-unset}"

while true; do
  start=$(date +%s%3N)
  python "${SCRIPT}"
  rc=$?
  end=$(date +%s%3N)
  # duration of a single load, printed on its own line so the note can build a
  # distribution from it. This is the input; freshness is the output.
  echo "[dlt] run_finished rc=${rc} duration_ms=$((end - start))"
  sleep "${INTERVAL}"
done
