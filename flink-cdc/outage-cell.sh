#!/usr/bin/env bash
# One lake-outage cell for the source-survival note, Flink CDC transport.
#
# Same shape as the RisingWave cell so the two are directly comparable: watch,
# stop one lake service with `docker compose stop`, leave it down for N minutes,
# `docker compose start` it, keep watching for M more minutes. The watcher is
# dq/cdc_watch.py, which samples the Postgres slots and the Flink checkpoints in
# the same tick, so the two curves are on one clock by construction.
#
#   flink-cdc/outage-cell.sh lakekeeper 10 4 docs/notes/data/<dir>/m2-catalog-down
#   flink-cdc/outage-cell.sh minio      10 4 docs/notes/data/<dir>/m3-minio-down
#
# Writes <prefix>.jsonl (the time series), <prefix>.txt (the watcher's lines)
# and <prefix>.events (the stop/start timestamps).
set -euo pipefail

SERVICE="${1:?service to stop: lakekeeper or minio}"
DOWN_MIN="${2:-10}"
AFTER_MIN="${3:-4}"
PREFIX="${4:?output prefix, e.g. docs/notes/data/2026-08-19-flinkcdc/m2-catalog-down}"
BEFORE_SEC="${BEFORE_SEC:-60}"
INTERVAL="${INTERVAL:-10}"
DSN="${SURVIVAL_DSN:-postgresql://postgres:postgres@postgres-survival:5432/postgres}"
FLINK="${FLINK_REST:-http://flink-jobmanager:8081}"

OUT_DIR="$(cd "$(dirname "${PREFIX}")" && pwd)"
NAME="$(basename "${PREFIX}")"
TOTAL_MIN="$(python3 -c "print(${BEFORE_SEC}/60 + ${DOWN_MIN} + ${AFTER_MIN} + 0.25)")"

ev() { echo "$(date -u +%FT%TZ) $*" | tee -a "${OUT_DIR}/${NAME}.events"; }

ev "cell start: stop ${SERVICE} for ${DOWN_MIN} min after ${BEFORE_SEC}s, watch ${AFTER_MIN} min after, interval ${INTERVAL}s"
docker compose run --rm --no-deps -T -v "${OUT_DIR}:/out" verify \
  python cdc_watch.py --dsn "${DSN}" --flink "${FLINK}" \
  watch --minutes "${TOTAL_MIN}" --interval "${INTERVAL}" --out "/out/${NAME}.jsonl" \
  2>&1 | grep --line-buffered -v "orphan containers" > "${OUT_DIR}/${NAME}.txt" &
WATCHER=$!

sleep "${BEFORE_SEC}"
ev "stopping ${SERVICE}"
docker compose --profile core stop "${SERVICE}" >/dev/null 2>&1
ev "${SERVICE} down"

sleep "$((DOWN_MIN * 60))"
ev "starting ${SERVICE}"
docker compose --profile core start "${SERVICE}" >/dev/null 2>&1
ev "${SERVICE} back"

wait "${WATCHER}"
ev "cell end"
