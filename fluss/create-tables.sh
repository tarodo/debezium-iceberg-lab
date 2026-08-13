#!/usr/bin/env bash
# Creates the Fluss database and the four tables the Debezium sink writes into.
#
# Why the tables are not left to the sink: `debezium.sink.fluss.table.auto.create`
# creates them without table properties, and `table.datalake.enabled` is a table
# property. A table without it never tiers into Iceberg, so an auto-created
# table would produce a stand where every Iceberg measurement reads an empty
# namespace and nothing says why.
set -euo pipefail

JM="${FLINK_JOBMANAGER:-flink-jobmanager:8081}"
SQL_IN=/opt/fluss-sql/create-tables.sql
SQL_OUT=/tmp/create-tables.sql

log() { echo "[tables] $*"; }

until curl -sf "http://${JM}/overview" >/dev/null 2>&1; do
  log "waiting for the flink jobmanager at ${JM}"
  sleep 3
done

sed \
  -e "s|@BOOTSTRAP@|${FLUSS_BOOTSTRAP_SERVERS:-fluss-coordinator:9123}|g" \
  -e "s|@DATABASE@|${FLUSS_DATABASE:-fluss}|g" \
  -e "s|@FRESHNESS@|${FLUSS_DATALAKE_FRESHNESS:-30s}|g" \
  -e "s|@AUTOCOMPACTION@|${FLUSS_AUTO_COMPACTION:-true}|g" \
  "$SQL_IN" > "$SQL_OUT"

log "applying DDL (database=${FLUSS_DATABASE:-fluss}, freshness=${FLUSS_DATALAKE_FRESHNESS:-30s}, auto-compaction=${FLUSS_AUTO_COMPACTION:-true})"
/opt/flink/bin/sql-client.sh -f "$SQL_OUT"
log "done"
