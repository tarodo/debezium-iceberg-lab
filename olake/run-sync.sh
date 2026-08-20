#!/usr/bin/env bash
# One OLake sync, timestamped, with its log kept.
#
# OLake drains the WAL to the position it captured at start and exits, so a
# "run" has a beginning and an end and both are data: measurement 2 is
# denominated in these boundaries. The exit code is kept too — measurement 3
# asks for it verbatim.
#
#   olake/run-sync.sh first          # tag the run
#   SOURCE=source-survival.json DEST=destination-survival.json olake/run-sync.sh m3
#   NO_DEPS=1 olake/run-sync.sh outage   # skip Compose dependency resolution
#
# NO_DEPS defaults off, so every other caller's behaviour is unchanged.
# `docker compose run` normally re-resolves `olake`'s whole depends_on chain
# (postgres-source healthy, lakekeeper-init-warehouse completed-successfully,
# which transitively needs lakekeeper healthy) on *every* invocation — which
# means a deliberately-stopped lakekeeper or minio gets silently restarted by
# Compose itself the moment a sync is launched against it, before OLake's own
# code runs at all. NO_DEPS=1 passes `--no-deps`, which skips that resolution
# entirely, so a stopped dependency stays stopped for the sync to actually
# meet. This was found and is used by olake/outage-cell.sh; see
# docs/notes/2026-08-20-olake.md for the mechanism.
#
# Writes docs/notes/data/2026-08-20-olake/sync-<tag>-<n>.log and appends one
# line per run to sync-runs.tsv: tag, started, ended, seconds, exit code.
set -uo pipefail

TAG="${1:-manual}"
OUT_DIR="${OUT_DIR:-docs/notes/data/2026-08-20-olake}"
SOURCE="${SOURCE:-source.json}"
DEST="${DEST:-destination.json}"
STATE="${STATE:-state.json}"
# measurement 3 runs the same streams against postgres-survival into its own
# lake database, so the streams file is a parameter from the start
STREAMS="${STREAMS:-streams.json}"
mkdir -p "${OUT_DIR}"

N=$(( $(ls "${OUT_DIR}"/sync-"${TAG}"-*.log 2>/dev/null | wc -l | tr -d ' ') + 1 ))
LOG="${OUT_DIR}/sync-${TAG}-${N}.log"

STATE_ARG=()
[ -f "olake/${STATE}" ] && STATE_ARG=(--state "/mnt/config/${STATE}")

NO_DEPS_ARG=()
[ "${NO_DEPS:-0}" = "1" ] && NO_DEPS_ARG=(--no-deps)

STARTED="$(date -u +%FT%TZ)"
START_S=$(date +%s)
docker compose run --rm "${NO_DEPS_ARG[@]+"${NO_DEPS_ARG[@]}"}" olake sync \
  --config "/mnt/config/${SOURCE}" \
  --streams "/mnt/config/${STREAMS}" \
  --destination "/mnt/config/${DEST}" \
  "${STATE_ARG[@]+"${STATE_ARG[@]}"}" > "${LOG}" 2>&1
RC=$?
END_S=$(date +%s)
ENDED="$(date -u +%FT%TZ)"

printf '%s\t%s\t%s\t%s\t%s\n' "${TAG}" "${STARTED}" "${ENDED}" "$((END_S - START_S))" "${RC}" \
  | tee -a "${OUT_DIR}/sync-runs.tsv"
echo "log: ${LOG}  exit: ${RC}"
exit "${RC}"
