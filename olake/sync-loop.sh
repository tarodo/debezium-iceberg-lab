#!/usr/bin/env bash
# OLake on a schedule: a drain every N seconds, for M minutes.
#
# Measurement 2 exists because OLake is not a stream but a scheduled drain, and
# the honest question is not "does the slot advance" but "for how long does it
# not". The cadence is the knob, so it is a parameter and every run says which
# one it was.
#
#   olake/sync-loop.sh 60   35 cadence-1m
#   olake/sync-loop.sh 300  35 cadence-5m
#   olake/sync-loop.sh 1800 95 cadence-30m
set -uo pipefail

EVERY_SEC="${1:?cadence in seconds}"
FOR_MIN="${2:?how long to keep it up, minutes}"
TAG="${3:?tag}"
OUT_DIR="${OUT_DIR:-docs/notes/data/2026-08-20-olake}"
mkdir -p "${OUT_DIR}"

DEADLINE=$(( $(date +%s) + FOR_MIN * 60 ))
echo "$(date -u +%FT%TZ) loop start: every ${EVERY_SEC}s for ${FOR_MIN}min, tag ${TAG}" \
  | tee -a "${OUT_DIR}/${TAG}.events"

while [ "$(date +%s)" -lt "${DEADLINE}" ]; do
  START=$(date +%s)
  OUT_DIR="${OUT_DIR}" ./olake/run-sync.sh "${TAG}" >/dev/null 2>&1
  echo "$(date -u +%FT%TZ) run rc=$? seconds=$(( $(date +%s) - START ))" \
    | tee -a "${OUT_DIR}/${TAG}.events"
  SLEEP=$(( EVERY_SEC - ($(date +%s) - START) ))
  [ "${SLEEP}" -gt 0 ] && sleep "${SLEEP}"
done
echo "$(date -u +%FT%TZ) loop end" | tee -a "${OUT_DIR}/${TAG}.events"
