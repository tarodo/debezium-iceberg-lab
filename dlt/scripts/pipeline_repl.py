"""dlt, logical replication mode: Postgres WAL -> Iceberg.

`init_replication` creates the slot and the publication itself; `publish`
defaults to "insert, update, delete", which is what makes this CDC rather than
a copy. It lives in pg_replication.helpers, not in the package root — the
package root exports only replication_resource, advance_slot and get_max_lsn.

Run once per scheduler tick. Each run drains whatever the slot has accumulated
since the last one, so freshness is bounded by the tick, not by a batch knob.
"""
import os
import sys

import dlt
import psycopg2
from lake import SOURCE_TABLES, write_catalog_config
from pg_replication import replication_resource
from pg_replication.helpers import init_replication

DSN = os.environ["SOURCE_PG_DSN"]
SLOT = os.environ.get("DLT_SLOT", "dlt_slot")
PUB = os.environ.get("DLT_PUB", "dlt_pub")
DATASET = os.environ.get("DLT_DATASET_REPL", "dlt_repl")
SCHEMA = "inventory"
# The initial snapshot creates the table from the source columns only, while
# the change stream carries two more (lsn, deleted_ts). pyiceberg's upsert
# demands an exact field-name match and dlt's union_by_name evolution does not
# rescue it, so with a snapshot every change load dies on
# "Target schema's field names are not matching the table's field names".
# Off by default: the table is then created by the change stream itself and
# has the CDC columns from its first commit. The cost is that rows which never
# change after the slot is created are never loaded, and that is a deviation.
PERSIST_SNAPSHOTS = os.environ.get("DLT_PERSIST_SNAPSHOTS", "0") == "1"


def slot_exists() -> bool:
    with psycopg2.connect(DSN) as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (SLOT,))
        return cur.fetchone() is not None


def main() -> int:
    write_catalog_config()

    pipeline = dlt.pipeline(
        pipeline_name="dlt_repl",
        destination="filesystem",
        dataset_name=DATASET,
    )

    # init_replication is not idempotent: with persist_snapshots=True it raises
    # "Cannot create snapshots because slot <name> is already created" from the
    # second call onward. A scheduler that calls it every tick therefore fails
    # every tick but the first, so the caller has to know whether the slot
    # exists — the library will not tell it.
    snapshots = None
    if not slot_exists():
        snapshots = init_replication(
            slot_name=SLOT,
            pub_name=PUB,
            schema_name=SCHEMA,
            table_names=SOURCE_TABLES,
            credentials=DSN,
            persist_snapshots=PERSIST_SNAPSHOTS,
            reset=False,
        )
    if snapshots:
        # the source has already set the destination table name, the merge
        # disposition and the primary key — it reads the key straight off the
        # source table (helpers.py, "Retrieve_primary_key_columns"). Setting a
        # primary key here is not just redundant, it is wrong: it puts `id` on
        # products_on_hand, whose key is product_id, and the load dies with
        # NormalizeJobFailed ... with message: 'id'.
        for resource in snapshots if isinstance(snapshots, list) else [snapshots]:
            resource.apply_hints(
                table_format="iceberg",
                write_disposition={"disposition": "merge", "strategy": "upsert"},
            )
        info = pipeline.run(snapshots)
        print(f"[repl] initial snapshot: {info}", flush=True)

    changes = replication_resource(slot_name=SLOT, pub_name=PUB, credentials=DSN)
    info = pipeline.run(
        changes,
        table_format="iceberg",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
    )
    print(f"[repl] changes: {info}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
