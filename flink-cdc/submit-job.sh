#!/usr/bin/env bash
# Submits job.sql through the SQL client, then supervises it.
#
# Measurement 2 turns on what this script does after a kill, so what it does is
# deliberate rather than incidental:
#
#   - A TaskManager kill is absorbed by the running JobManager; Flink restarts
#     the tasks from the last checkpoint and this script never notices.
#   - A JobManager kill takes the job with it. Flink 1.20 offers ZooKeeper and
#     Kubernetes HA and nothing filesystem-only, and this series has already
#     spent a branch removing ZooKeeper. So instead of pretending the job
#     survives, this resubmits it from the latest retained checkpoint.
#
# That asymmetry is the answer to "what actually recovered the job", and it is
# reported as measured rather than engineered around.
set -euo pipefail

JM="${FLINK_JOBMANAGER:-flink-jobmanager:8081}"
SQL="${JOB_SQL:-/opt/jobs/job.sql}"
CHECKPOINT_DIR="${CHECKPOINT_DIR:-/flink-checkpoints}"

# A custom entrypoint bypasses the image's docker-entrypoint.sh, which is the
# thing that turns FLINK_PROPERTIES into conf/config.yaml. So this container's
# config still says `rest.address: 0.0.0.0` and the SQL client dials localhost:
#
#   [ERROR] Could not execute SQL statement. Reason:
#   java.net.ConnectException: Connection refused
#
# which looks like the JobManager being down and is the client talking to the
# wrong host. `flink run -m <host>` takes the address on the command line, so
# the maintenance branch's submitter never hit this; sql-client has no -m and
# reads it from configuration, so it gets passed explicitly here.
JM_HOST="${JM%%:*}"
JM_PORT="${JM##*:}"
SQL_CLIENT_OPTS=(-Drest.address="${JM_HOST}" -Drest.port="${JM_PORT}")

log() { echo "[flinkcdc] $*"; }

until curl -sf "http://${JM}/overview" >/dev/null 2>&1; do
  log "waiting for the flink jobmanager at ${JM}"
  sleep 3
done
log "jobmanager is up"

# /jobs reports the field as "status"; only /jobs/overview calls it "state".
running_jobs() {
  curl -sf "http://${JM}/jobs" 2>/dev/null | tr '{},' '\n' | grep -c '"status":"RUNNING"' || true
}

# Anything not yet terminal. The submit guard must use this rather than
# running_jobs: a job in RESTARTING or INITIALIZING is not RUNNING, so a guard
# that only counts RUNNING happily submits a second copy of the same job while
# the first is still coming up. Two jobs writing the same Iceberg tables makes
# every delete-file count in this note meaningless, and it is not obvious from
# the outside — both report RUNNING a minute later.
live_jobs() {
  curl -sf "http://${JM}/jobs" 2>/dev/null | tr '{},' '\n' \
    | grep -cE '"status":"(RUNNING|CREATED|INITIALIZING|RESTARTING|SUSPENDED|RECONCILING)"' || true
}

# Newest checkpoint metadata on disk, if any. Used to resume after a JobManager
# kill — without it the job would restart from the replication slot and the
# measurement would be about Postgres rather than about 2PC.
latest_checkpoint() {
  find "${CHECKPOINT_DIR}" -name '_metadata' -type f 2>/dev/null \
    | xargs -r ls -1t 2>/dev/null | head -1 | xargs -r dirname
}

if [ "$(live_jobs)" -gt 0 ]; then
  log "a job is already live (RUNNING/RESTARTING/INITIALIZING), not submitting another"
else
  RESUME=""
  if [ "${RESUME_FROM_CHECKPOINT:-true}" = "true" ]; then
    CP="$(latest_checkpoint || true)"
    if [ -n "${CP}" ]; then
      log "resuming from checkpoint ${CP}"
      RESUME="SET 'execution.savepoint.path' = '${CP}';"
    else
      log "no retained checkpoint found; starting from a fresh snapshot"
    fi
  fi

  if [ -n "${RESUME}" ]; then
    # prepend the resume hint; the SQL client has no CLI flag for it
    { echo "${RESUME}"; cat "${SQL}"; } > /tmp/job-resume.sql
    /opt/flink/bin/sql-client.sh "${SQL_CLIENT_OPTS[@]}" -f /tmp/job-resume.sql
  else
    /opt/flink/bin/sql-client.sh "${SQL_CLIENT_OPTS[@]}" -f "${SQL}"
  fi
fi

if [ "${SUBMIT_ONLY:-false}" = "true" ]; then
  log "submit-only, exiting"
  exit 0
fi

# Supervise. Exit non-zero when nothing is RUNNING so the restart policy brings
# it back — which is exactly what makes the JobManager-kill recovery measurable.
while true; do
  sleep 15
  if [ "$(running_jobs)" -eq 0 ]; then
    log "no RUNNING job left; backing off 30s, then restarting"
    sleep 30
    exit 1
  fi
done
