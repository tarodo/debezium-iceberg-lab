"""Source rows, lake rows, lake distinct keys, and the last Iceberg commit — per table.

The recovery measurement of the Flink CDC cell asks two things this answers:
whether the backlog drained after the lake came back (the last commit time of
each table moves past the outage), and whether the resumed checkpoints produced
duplicate live rows by key (lake rows minus distinct keys, which the flink-cdc
branch measured at 0 after both kills).

Reads go through DuckDB, as everywhere on this branch: PyIceberg cannot read the
equality deletes the upsert sink writes. PyIceberg is still used for the
metadata side, which it can read.

    docker compose run --rm verify python cdc_rows.py \\
        --dsn postgresql://postgres:postgres@postgres-survival:5432/postgres --db flinkcdc_survival
"""
import argparse
import os
import time

import psycopg
from pyiceberg.catalog import load_catalog

import iceberg_reader

TABLES = {  # lake table -> (source table, key column)
    "customers": ("inventory.customers", "id"),
    "products": ("inventory.products", "id"),
    "products_on_hand": ("inventory.products_on_hand", "product_id"),
    "orders": ("inventory.orders", "id"),
}


def _catalog():
    return load_catalog(
        "lake",
        **{
            "type": "rest",
            "uri": os.environ["DQ_ICEBERG_URI"],
            "warehouse": os.environ["DQ_ICEBERG_WAREHOUSE"],
            "s3.endpoint": os.environ["DQ_S3_ENDPOINT"],
            "s3.access-key-id": os.environ["DQ_S3_KEY"],
            "s3.secret-access-key": os.environ["DQ_S3_SECRET"],
            "s3.region": os.environ.get("DQ_S3_REGION", "local-01"),
        },
    )


def _live_predicate(deleted_column: str) -> str:
    """SQL fragment selecting rows this table's own convention calls live.

    Two soft-delete conventions exist on this branch, and they are not
    interchangeable: the Debezium/Flink-CDC upsert sink stamps a boolean
    `__deleted` on every tombstone row it keeps (see
    `iceberg_reader.live_count`, which hardcodes exactly this column and would
    raise `duckdb.BinderException` on a table without it). OLake's sink has no
    `__deleted` column at all -- its own tombstone rows carry `_op_type='d'`
    instead (confirmed empirically: `docs/notes/data/2026-08-20-olake/m4-schema.txt`
    lists no `__deleted`, and a live probe found `_op_type` taking values
    `r`/`c`/`u`/`d`, with `d` rows still present in a plain scan). Empty
    (the default, `deleted_column=""`) is `1=1` -- every kept row version,
    deleted included -- which is cdc_rows.py's original, unfiltered behaviour
    and is left exactly as it was for every existing (flink-cdc/survival)
    caller."""
    if not deleted_column:
        return "1=1"
    if deleted_column == "__deleted":
        return f"COALESCE(CAST({deleted_column} AS VARCHAR), 'false') <> 'true'"
    # OLake convention: `_op_type='d'` marks the delete tombstone; anything
    # else (including NULL, seen on rows from a pre-_op_type backfill) is live
    return f"COALESCE({deleted_column}, '') <> 'd'"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dsn", default=os.environ.get("SURVIVAL_PG_DSN") or os.environ.get("DQ_PG_DSN"))
    ap.add_argument("--db", default="flinkcdc_survival")
    ap.add_argument(
        "--deleted-column", default="",
        help="soft-delete flag column ('__deleted' or '_op_type'); empty "
             "(default) counts every kept row version unfiltered, matching "
             "this script's original behaviour",
    )
    args = ap.parse_args()

    cat = _catalog()
    live_pred = _live_predicate(args.deleted_column)
    print(f"at {time.strftime('%H:%M:%SZ', time.gmtime())}")
    if args.deleted_column:
        print(f"live-rows filter: {args.deleted_column} -> {live_pred}")
    print(f"{'table':<18} {'source':>8} {'lake':>8} {'distinct':>9} {'dup':>5}  snapshots  last commit (UTC)")
    with psycopg.connect(args.dsn) as conn:
        for lake_t, (src_t, key) in TABLES.items():
            with conn.cursor() as cur:
                cur.execute(f"SELECT count(*) FROM {src_t}")
                src_n = cur.fetchone()[0]
            ident = f"{args.db}.{lake_t}"
            lake_n = iceberg_reader.count_where(ident, live_pred)
            dist_n = iceberg_reader._one_value(
                f"SELECT count(DISTINCT {key}) FROM lake.{ident} WHERE {live_pred}"
            )
            tbl = cat.load_table(ident)
            snaps = list(tbl.snapshots())
            cur_s = tbl.current_snapshot()
            last = time.strftime("%H:%M:%S", time.gmtime(cur_s.timestamp_ms / 1000)) if cur_s else "-"
            print(f"{lake_t:<18} {src_n:>8} {lake_n:>8} {dist_n:>9} {lake_n - dist_n:>5}  {len(snaps):>9}  {last}")
        conn.commit()


if __name__ == "__main__":
    main()
