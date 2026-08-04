"""OpenLineage events for dq cycles -> Marquez."""
import os
from datetime import datetime, timezone

from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import (
    InputDataset,
    Job,
    OutputDataset,
    Run,
    RunEvent,
    RunState,
)
from openlineage.client.uuid import generate_new_uuid

PRODUCER = "debezium_stream/dq-runner"
JOB_NAMESPACE = "cdc-stand"
PG_NAMESPACE = "postgres://postgres-source:5432"
ICEBERG_NAMESPACE = "iceberg://lakehouse"


class LineageEmitter:
    def __init__(self):
        url = os.environ.get("OPENLINEAGE_URL")
        self.client = None
        if not url:
            return
        try:
            self.client = OpenLineageClient(
                config={"transport": {"type": "http", "url": url}}
            )
        except Exception as exc:  # noqa: BLE001 - a bad URL must not kill the dq loop
            # OpenLineageClient raises ValueError on a malformed URL; with
            # restart: unless-stopped an uncaught one becomes a crash loop that
            # serves no metrics at all
            print(f"lineage disabled ({exc})", flush=True)

    def emit_cycle(self, pg_tables, iceberg_tables, ok: bool) -> None:
        if self.client is None:
            return
        try:
            job = Job(namespace=JOB_NAMESPACE, name="dq_check")
            run = Run(runId=str(generate_new_uuid()))
            now = datetime.now(timezone.utc).isoformat()
            inputs = [InputDataset(namespace=PG_NAMESPACE, name=t) for t in pg_tables]
            outputs = [
                OutputDataset(namespace=ICEBERG_NAMESPACE, name=t)
                for t in iceberg_tables
            ]
            self.client.emit(
                RunEvent(
                    eventType=RunState.START,
                    eventTime=now,
                    run=run,
                    job=job,
                    producer=PRODUCER,
                )
            )
            self.client.emit(
                RunEvent(
                    eventType=RunState.COMPLETE if ok else RunState.FAIL,
                    eventTime=now,
                    run=run,
                    job=job,
                    producer=PRODUCER,
                    inputs=inputs,
                    outputs=outputs,
                )
            )
        except Exception as exc:  # noqa: BLE001 - lineage must never break dq loop
            print(f"lineage emit failed: {exc}", flush=True)
