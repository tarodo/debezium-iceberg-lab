#!/usr/bin/env bash
# One ingestr process is the whole transport.
#
# Freshness is bounded by INGESTR_INTERVAL_SECONDS, the loop below -- not by
# --flush-interval. That flag belongs to --stream, --stream requires a CDC
# source, and a CDC source is refused by the Iceberg destination, so continuous
# streaming into a lake is unreachable here. The stream branch is kept only so
# the refusal reproduces in one command.
set -uo pipefail

# postgres+cdc is refused by this destination. ingestr gates managed CDC on the
# destination implementing CDCStateReader, CDCStateFenceReader, CDCStatePruner
# and TruncateCapable (pkg/pipeline/pipeline.go:3007); the twelve destinations
# that do are all databases and warehouses, and Iceberg is not one of them:
#
#   Error: destination scheme "iceberg" cannot safely run managed CDC:
#          destination-managed state with fencing, pruning, and truncation is
#          not supported
#
# INGESTR_SOURCE_MODE=cdc keeps the refusal reproducible; `sql` is the shape
# that actually runs against a lake.
if [ "${INGESTR_SOURCE_MODE:-sql}" = "cdc" ]; then
  SRC="postgres+cdc://${SOURCE_PG_USER:-postgres}:${SOURCE_PG_PASSWORD:-postgres}@postgres-source:5432/postgres"
  SRC="${SRC}?publication=${INGESTR_PUB:-ingestr_pub}&slot=${INGESTR_SLOT:-ingestr_slot}"
else
  SRC="postgresql://${SOURCE_PG_USER:-postgres}:${SOURCE_PG_PASSWORD:-postgres}@postgres-source:5432/postgres"
fi

DEST="iceberg+rest://lakekeeper:8181/catalog"
DEST="${DEST}?warehouse=${ICEBERG_WAREHOUSE:-lakehouse}"
DEST="${DEST}&s3.endpoint=${S3_ENDPOINT:-http://minio:9000}"
DEST="${DEST}&s3.access-key-id=${S3_KEY:-minio}"
DEST="${DEST}&s3.secret-access-key=${S3_SECRET:-minio12345}"
DEST="${DEST}&s3.region=${S3_REGION:-local-01}"
DEST="${DEST}&s3.path-style-access=true"

MODE="${INGESTR_MODE:-loop}"
FLUSH="${INGESTR_FLUSH_INTERVAL:-30s}"
# one invocation moves one table, so the four tables of the lab are four
# invocations per tick. products_on_hand is the one whose key is not `id`.
TABLES="${INGESTR_TABLES:-customers:id products:id orders:id products_on_hand:product_id}"
NS="${INGESTR_NAMESPACE:-ingestr}"

# --incremental-key changes what a run reads. Without it every run reads the
# whole source table and the merge masks the previous copy with equality
# deletes, so the destination grows as rows x runs regardless of how much
# actually changed. With it, only rows past the last watermark are read -- at
# the cost of never seeing an update to an older row.
INC_KEY="${INGESTR_INCREMENTAL_KEY:-}"

run_one() {  # $1 = table, $2 = primary key
  ingestr ingest \
    --source-uri "$SRC" \
    --dest-uri "$DEST" \
    --source-table "inventory.$1" \
    --dest-table "${NS}.$1" \
    --primary-key "$2" \
    ${INC_KEY:+--incremental-key "$INC_KEY"} \
    --incremental-strategy "${INGESTR_STRATEGY:-merge}" \
    --pipelines-dir /app/state \
    --progress log \
    --yes
}

echo "[ingestr] source_mode=${INGESTR_SOURCE_MODE:-sql} mode=${MODE} tables=[${TABLES}] ns=${NS} strategy=${INGESTR_STRATEGY:-merge}"

if [ "$MODE" = "stream" ]; then
  set -- $TABLES; first="$1"
  exec ingestr ingest --source-uri "$SRC" --dest-uri "$DEST" \
       --source-table "inventory.${first%%:*}" --dest-table "${NS}.${first%%:*}" \
       --primary-key "${first##*:}" --incremental-strategy "${INGESTR_STRATEGY:-merge}" \
       --pipelines-dir /app/state --progress log --yes \
       --stream --flush-interval "$FLUSH" \
       ${INGESTR_METRICS_ADDR:+--metrics-addr "$INGESTR_METRICS_ADDR"}
fi

# Every flag is also env-backed ($INGESTR_FLUSH_INTERVAL, $INGESTR_METRICS_ADDR,
# ...), so a variable set for streaming leaks into a one-shot run and the binary
# refuses with "--flush-interval and --flush-records are only valid together
# with --stream". They are cleared here rather than in compose, so both modes
# can share one service definition.
unset INGESTR_FLUSH_INTERVAL INGESTR_FLUSH_RECORDS INGESTR_METRICS_ADDR

# one-shot mode: catch up to the current WAL position, exit, sleep, repeat.
# This is the shape the exactly-once claim is made about ("at table
# boundaries"), so it gets its own loop rather than being folded into --stream.
while true; do
  cycle_start=$(date +%s%3N)
  worst=0
  for entry in $TABLES; do
    t="${entry%%:*}"; pk="${entry##*:}"
    start=$(date +%s%3N)
    run_one "$t" "$pk"
    rc=$?
    end=$(date +%s%3N)
    [ "$rc" -ne 0 ] && worst=$rc
    echo "[ingestr] table=${t} rc=${rc} duration_ms=$((end - start))"
  done
  cycle_end=$(date +%s%3N)
  echo "[ingestr] run_finished rc=${worst} duration_ms=$((cycle_end - cycle_start))"
  sleep "${INGESTR_INTERVAL_SECONDS:-30}"
done
