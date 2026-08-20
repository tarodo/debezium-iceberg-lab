#!/usr/bin/env bash
# One lake-outage cell for the OLake transport.
#
# Same shape as flink-cdc/outage-cell.sh so the rows are directly comparable:
# watch, stop one lake service, leave it down for N minutes, start it, keep
# watching. One difference, and it is the tool's shape rather than a deviation:
# OLake is a drain that ends, so the cell starts a sync inside the outage
# window instead of assuming a stream is already running. What that sync does
# while the lake is gone is the measurement.
#
# The sync is launched with NO_DEPS=1 (see olake/run-sync.sh): without it,
# `docker compose run --rm olake sync` re-resolves the whole `olake`
# depends_on chain on every call and silently restarts a stopped lakekeeper
# or minio before OLake's own code runs, which defeats the outage this cell
# exists to hold open. --no-deps skips that resolution so a stopped service
# stays stopped.
#
#   olake/outage-cell.sh lakekeeper 10 4 docs/notes/data/2026-08-20-olake/m1-catalog-down-10
#   olake/outage-cell.sh minio       1 4 docs/notes/data/2026-08-20-olake/m1-minio-down-1
#
# Writes <prefix>.jsonl, <prefix>.txt and <prefix>.events.
set -uo pipefail

SERVICE="${1:?service to stop: lakekeeper or minio}"
DOWN_MIN="${2:-10}"
AFTER_MIN="${3:-4}"
PREFIX="${4:?output prefix}"
BEFORE_SEC="${BEFORE_SEC:-60}"
INTERVAL="${INTERVAL:-5}"
DSN="${OLAKE_DSN:-postgresql://postgres:postgres@postgres-source:5432/postgres}"

OUT_DIR="$(cd "$(dirname "${PREFIX}")" && pwd)"
NAME="$(basename "${PREFIX}")"
TOTAL_MIN="$(python3 -c "print(${BEFORE_SEC}/60 + ${DOWN_MIN} + ${AFTER_MIN} + 0.25)")"

ev() { echo "$(date -u +%FT%TZ) $*" | tee -a "${OUT_DIR}/${NAME}.events"; }

ev "cell start: stop ${SERVICE} for ${DOWN_MIN} min after ${BEFORE_SEC}s, watch ${AFTER_MIN} min after"
docker compose run --rm --no-deps -T -v "${OUT_DIR}:/out" olake-verify \
  python olake_watch.py --dsn "${DSN}" \
  watch --minutes "${TOTAL_MIN}" --interval "${INTERVAL}" \
  --state /mnt/config/state.json --out "/out/${NAME}.jsonl" \
  2>&1 | grep --line-buffered -v "orphan containers" > "${OUT_DIR}/${NAME}.txt" &
WATCHER=$!

sleep "${BEFORE_SEC}"
ev "stopping ${SERVICE}"
docker compose --profile olake stop "${SERVICE}" >/dev/null 2>&1
ev "${SERVICE} down"

ev "starting a sync into the outage"
NO_DEPS=1 OUT_DIR="${OUT_DIR}" ./olake/run-sync.sh "${NAME}" >/dev/null 2>&1 &
SYNC=$!

sleep "$((DOWN_MIN * 60))"
ev "starting ${SERVICE}"
docker compose --profile olake start "${SERVICE}" >/dev/null 2>&1
ev "${SERVICE} back"

wait "${SYNC}" 2>/dev/null; ev "sync exited rc=$?"
wait "${WATCHER}"
ev "cell end"
