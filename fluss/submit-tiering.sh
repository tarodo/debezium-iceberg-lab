#!/usr/bin/env bash
# Submits the Fluss -> Iceberg tiering job to the Flink cluster and then
# supervises it. Tiering ships only as a Flink job in Fluss 0.9.1; there is no
# standalone runner, which is why Flink is part of this stand at all.
set -euo pipefail

JM="${FLINK_JOBMANAGER:-flink-jobmanager:8081}"
BOOTSTRAP="${FLUSS_BOOTSTRAP_SERVERS:-fluss-coordinator:9123}"

log() { echo "[tiering] $*"; }

until curl -sf "http://${JM}/overview" >/dev/null 2>&1; do
  log "waiting for the flink jobmanager at ${JM}"
  sleep 3
done
log "jobmanager is up"

# /jobs reports the field as "status"; only /jobs/overview calls it "state".
# Grepping for the wrong one makes this look like "no job is running" forever,
# and the supervisor below then resubmits on every pass.
running_jobs() {
  curl -sf "http://${JM}/jobs" 2>/dev/null | tr '{},' '\n' | grep -c '"status":"RUNNING"' || true
}

JAR=""
for candidate in \
    /opt/flink/opt/fluss-flink-tiering-*.jar \
    /opt/flink/lib/fluss-flink-tiering-*.jar \
    /opt/flink/usrlib/fluss-flink-tiering-*.jar \
    /opt/fluss/lib/fluss-flink-tiering-*.jar; do
  # shellcheck disable=SC2086
  match=$(ls $candidate 2>/dev/null | head -1 || true)
  if [ -n "$match" ]; then JAR="$match"; break; fi
done

if [ -z "$JAR" ]; then
  log "fluss-flink-tiering jar not found in the image. Searched /opt; found:"
  find /opt -name 'fluss*tiering*.jar' 2>/dev/null || true
  exit 1
fi
log "using $JAR"

# Never submit a second job: two tiering jobs writing the same Iceberg tables
# would make every commit-conflict observation meaningless.
if [ "$(running_jobs)" -gt 0 ]; then
  log "a job is already RUNNING on this cluster, not submitting another"
else
  log "submitting the tiering job"
  /opt/flink/bin/flink run -d -m "${JM}" "$JAR" \
    --fluss.bootstrap.servers "${BOOTSTRAP}" \
    --datalake.format iceberg \
    --datalake.iceberg.type rest \
    --datalake.iceberg.uri "${ICEBERG_URI:-http://lakekeeper:8181/catalog}" \
    --datalake.iceberg.warehouse "${ICEBERG_WAREHOUSE:-lakehouse}" \
    --datalake.iceberg.io-impl org.apache.iceberg.aws.s3.S3FileIO \
    --datalake.iceberg.s3.endpoint "${S3_ENDPOINT:-http://minio:9000}" \
    --datalake.iceberg.s3.path-style-access true \
    --datalake.iceberg.s3.access-key-id "${S3_KEY:-minio}" \
    --datalake.iceberg.s3.secret-access-key "${S3_SECRET:-minio12345}" \
    --datalake.iceberg.client.region "${S3_REGION:-local-01}"
fi

# Supervise: exit non-zero the moment tiering stops, so the restart policy
# resubmits instead of the stand quietly running without a tiering job — which
# would look exactly like "Fluss never tiers" in every measurement.
while true; do
  sleep 15
  if [ "$(running_jobs)" -eq 0 ]; then
    # pause before handing back to the restart policy: a job that dies in six
    # seconds would otherwise be resubmitted four times a minute and bury the
    # real cause under a hundred identical failures in the job history
    log "no RUNNING job left on the cluster; backing off 30s, then restarting"
    sleep 30
    exit 1
  fi
done
