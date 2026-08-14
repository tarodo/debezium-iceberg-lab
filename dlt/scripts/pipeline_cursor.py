"""dlt, cursor mode: polling the tables over an incremental column.

This is the other half of the task and the reason dlt goes first in the series:
one library, two answers. No replication slot is held here — the source is read
with ordinary SELECTs, and the cursor is the primary key, because the inventory
schema has no updated_at column.

That choice is the measurement, not a shortcut. A cursor that only ever moves
forward on insert cannot see an update or a delete, and the note reports what
the destination table actually contains afterwards rather than asserting it.
"""
import os
import sys

import dlt
from dlt.sources.sql_database import sql_table
from lake import PRIMARY_KEYS, SOURCE_TABLES, write_catalog_config

DSN = os.environ["SOURCE_PG_DSN"]
DATASET = os.environ.get("DLT_DATASET_CURSOR", "dlt_cursor")
SCHEMA = "inventory"


def main() -> int:
    write_catalog_config()

    pipeline = dlt.pipeline(
        pipeline_name="dlt_cursor",
        destination="filesystem",
        dataset_name=DATASET,
    )

    resources = []
    for table in SOURCE_TABLES:
        key = PRIMARY_KEYS.get(table, "id")
        resource = sql_table(
            credentials=DSN,
            schema=SCHEMA,
            table=table,
            incremental=dlt.sources.incremental(key),
        )
        resource.apply_hints(
            primary_key=key,
            table_format="iceberg",
            write_disposition={"disposition": "merge", "strategy": "upsert"},
        )
        resources.append(resource)

    info = pipeline.run(resources)
    print(f"[cursor] {info}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
