#!/usr/bin/env bash
# Submits the Iceberg TableMaintenance job to the Flink cluster and supervises it.
#
# TableMaintenance builds a continuous streaming graph: it does not run once and
# exit, it waits on a trigger predicate (interval, commit count, equality-delete
# file count) and fires a task when the predicate is met. So this is a
# long-running job, and measurement 6's "service or job?" is answered by that
# fact rather than by an opinion.
set -euo pipefail

JM="${FLINK_JOBMANAGER:-flink-jobmanager:8081}"
JAR="${MAINT_JAR:-/opt/jobs/maintenance.jar}"
JOB_NAME="${MAINT_JOB_NAME:-maintenance-${MAINT_NAMESPACE:-?}.${MAINT_TABLE:-?}}"

log() { echo "[maintenance] $*"; }

until curl -sf "http://${JM}/overview" >/dev/null 2>&1; do
  log "waiting for the flink jobmanager at ${JM}"
  sleep 3
done
log "jobmanager is up"

# /jobs reports the field as "status"; only /jobs/overview calls it "state".
# Grepping for the wrong one makes this look like "no job is running" forever
# and the supervisor below then resubmits on every pass. Learned on the Fluss
# branch, kept here because the trap is identical.
running_jobs() {
  curl -sf "http://${JM}/jobs" 2>/dev/null | tr '{},' '\n' | grep -c '"status":"RUNNING"' || true
}

if [ "$(running_jobs)" -gt 0 ] && [ "${MAINT_ALLOW_CONCURRENT:-false}" != "true" ]; then
  log "a job is already RUNNING on this cluster, not submitting another"
  log "set MAINT_ALLOW_CONCURRENT=true to override (measurement 1 does not want this)"
else
  log "submitting ${JOB_NAME}"
  log "  table    : ${MAINT_NAMESPACE:-?}.${MAINT_TABLE:-?}"
  log "  rewrite  : ${MAINT_REWRITE_ENABLED:-true}"
  log "  expire   : ${MAINT_EXPIRE_ENABLED:-false}"
  log "  orphans  : ${MAINT_ORPHANS_ENABLED:-false}"
  log "  schedule : interval=${MAINT_SCHEDULE_INTERVAL_SECONDS:-120}s"\
" eq-delete-files=${MAINT_SCHEDULE_EQ_DELETE_FILES:-0}"\
" commits=${MAINT_SCHEDULE_COMMIT_COUNT:-0}"
  /opt/flink/bin/flink run -d -m "${JM}" -c lab.MaintenanceJob "${JAR}"
fi

if [ "${MAINT_SUBMIT_ONLY:-false}" = "true" ]; then
  log "submit-only, exiting"
  exit 0
fi

# Supervise: exit non-zero the moment maintenance stops, so the restart policy
# resubmits instead of the stand quietly running without a maintenance job —
# which in this branch would look exactly like "the rewrite never fires".
while true; do
  sleep 15
  if [ "$(running_jobs)" -eq 0 ]; then
    log "no RUNNING job left on the cluster; backing off 30s, then restarting"
    sleep 30
    exit 1
  fi
done
