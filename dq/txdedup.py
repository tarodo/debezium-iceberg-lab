"""Delete semantics: is the delete path reachable, and who wins a delete+insert.

Two subcommands, and the order matters.

`delete-path` runs first, always. On the Fluss chain `ExtractNewRecordState`
flattened the envelope, `isEnvelopeSchema` returned false, every record was
forced to CREATE, and `writer.delete(...)` was unreachable — so that run
measured *ordering* and reported it as a delete result. A plain DELETE that
never reaches the sink makes every number from `txdedup` meaningless, so it is
checked with output before the experiment runs.

`txdedup` is lab 1's E1b unchanged: DELETE then INSERT of the same key inside
one transaction, repeated over N keys, generator stopped. Five answers exist in
this series already — lab 1 delete wins 50/50, Fluss insert wins 50/50,
RisingWave insert wins 50/50, dlt replication dies, ingestr never sees the
delete.

Reads go through DuckDB rather than PyIceberg: on a table carrying equality
deletes PyIceberg raises, and that is exactly the kind of table under test.

    docker compose run --rm verify python txdedup.py delete-path --table flinkcdc.customers
    docker compose run --rm verify python txdedup.py txdedup --table flinkcdc.customers --keys 50
"""
import argparse
import os
import time
import uuid

import psycopg

import iceberg_reader

PG_DSN = os.environ["DQ_PG_DSN"]


def _live_predicate(ident: str) -> str:
    """Lab 1's sink keeps soft-deleted rows with __deleted='true'; the Flink and
    RisingWave sinks remove the row outright and have no such column. Probing
    for it keeps one script honest against both shapes."""
    try:
        iceberg_reader.count_where(ident, "__deleted IS NOT NULL")
        return "COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'"
    except Exception:
        return "1=1"


def _pick_keys(n: int):
    """Keys safe to delete: not referenced by orders.purchaser."""
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM inventory.customers WHERE id > 1004 "
                "AND id NOT IN (SELECT purchaser FROM inventory.orders) "
                "ORDER BY id LIMIT %s",
                (n,),
            )
            ids = [r[0] for r in cur.fetchall()]
        conn.commit()
    return ids


def _wait_for(ident, predicate, want, timeout, poll=3):
    """Poll until the lake agrees, or give up and report what it said."""
    deadline = time.time() + timeout
    seen = None
    while time.time() < deadline:
        try:
            seen = iceberg_reader.count_where(ident, predicate)
            if seen == want:
                return True, seen, time.time()
        except Exception as exc:
            seen = f"{type(exc).__name__}: {str(exc)[:80]}"
        time.sleep(poll)
    return False, seen, time.time()


def cmd_delete_path(args):
    """Is a plain DELETE observable in the lake at all?

    Insert a uniquely tagged row, wait for it, delete it, wait for it to go. If
    the row never disappears, the delete path is unreachable in this
    configuration and every ordering result below is an ordering result, not a
    delete result — which is what must then be written in the note."""
    ident = args.table
    live = _live_predicate(ident)
    tag = f"delpath-{uuid.uuid4().hex[:8]}"
    email = f"{tag}@delete.invalid"

    with psycopg.connect(PG_DSN, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO inventory.customers (first_name, last_name, email) "
            "VALUES ('Del', 'Path', %s) RETURNING id",
            (email,),
        )
        row_id = cur.fetchone()[0]
    print(f"inserted id={row_id} email={email}")

    ok, seen, _ = _wait_for(ident, f"id = {row_id} AND {live}", 1, args.timeout)
    print(f"  visible in lake after insert: {ok} (count={seen})")
    if not ok:
        print("  INSERT never landed; the delete check below is meaningless")
        return 2

    with psycopg.connect(PG_DSN, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM inventory.customers WHERE id = %s", (row_id,))
    t0 = time.time()
    gone, seen, t1 = _wait_for(ident, f"id = {row_id} AND {live}", 0, args.timeout)

    print(f"  deleted in postgres, waiting up to {args.timeout:.0f}s")
    if gone:
        print(f"  DELETE PATH REACHABLE — row gone from the lake after {t1 - t0:.1f}s")
        return 0
    print(f"  DELETE PATH NOT REACHABLE — row still present (count={seen})")
    print("  every ordering result on this stand must be labelled as such")
    return 1


def cmd_txdedup(args):
    """DELETE then INSERT of the same key, one transaction per key."""
    ident = args.table
    live = _live_predicate(ident)
    run = uuid.uuid4().hex[:6]
    ids = _pick_keys(args.keys)
    if len(ids) < args.keys:
        print(f"only {len(ids)} usable keys found; continuing with those")
    id_list = ",".join(str(i) for i in ids)
    print(f"run tag: {run}, keys: {len(ids)}")

    before = iceberg_reader.count_where(ident, f"id IN ({id_list}) AND {live}")
    print(f"live in lake before: {before}")

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            for cid in ids:
                cur.execute("DELETE FROM inventory.customers WHERE id = %s", (cid,))
                cur.execute(
                    "INSERT INTO inventory.customers (id, first_name, last_name, email) "
                    "VALUES (%s, 'Tx', 'Redo', %s)",
                    (cid, f"{run}-e1b-{cid}-reinsert@example.com"),
                )
                conn.commit()  # one transaction per key: delete then re-insert
    print(f"applied delete+insert for {len(ids)} keys, waiting {args.wait}s")
    time.sleep(args.wait)

    with psycopg.connect(PG_DSN, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM inventory.customers WHERE id IN ({id_list})")
        in_source = cur.fetchone()[0]

    live_rows = iceberg_reader.count_where(ident, f"id IN ({id_list}) AND {live}")
    all_rows = iceberg_reader.count_where(ident, f"id IN ({id_list})")
    reinserted = iceberg_reader.count_where(
        ident, f"id IN ({id_list}) AND {live} AND email LIKE '{run}-e1b-%'"
    )

    print()
    print(f"keys touched            : {len(ids)}")
    print(f"live in postgres        : {in_source}")
    print(f"live in lake            : {live_rows}")
    print(f"rows in lake (any)      : {all_rows}")
    print(f"carrying the new email  : {reinserted}")
    print()
    if live_rows == len(ids) and reinserted == len(ids):
        print(f"INSERT WINS: {reinserted} of {len(ids)}")
    elif live_rows == 0:
        print(f"DELETE WINS: 0 of {len(ids)} survive")
    else:
        print(f"MIXED: {live_rows} live, {reinserted} of them re-inserted")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--table", default="flinkcdc.customers")
    sub = ap.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("delete-path", help="is a plain DELETE observable at all")
    d.add_argument("--timeout", type=float, default=180)
    d.set_defaults(func=cmd_delete_path)

    t = sub.add_parser("txdedup", help="delete+insert of one key in one transaction")
    t.add_argument("--keys", type=int, default=50)
    t.add_argument("--wait", type=int, default=120)
    t.set_defaults(func=cmd_txdedup)

    args = ap.parse_args()
    raise SystemExit(args.func(args) or 0)


if __name__ == "__main__":
    main()
