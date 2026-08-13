"""Measurements for the Fluss chain (lab 2).

Run inside the `verify` service, which already carries the catalog and Postgres
credentials:

    docker compose run --rm -e DQ_ICEBERG_NAMESPACE=fluss verify \\
        python fluss_measure.py freshness --minutes 10

Every subcommand prints raw samples as well as the summary, so the note can
quote the distribution rather than one lucky reading.
"""
import argparse
import os
import statistics
import time
import uuid

import psycopg
from pyiceberg.catalog import load_catalog

NAMESPACE = os.environ.get("DQ_ICEBERG_NAMESPACE", "fluss")
PG_DSN = os.environ["DQ_PG_DSN"]
DEFAULT_TABLE = "dbz_inventory_customers"


def catalog():
    return load_catalog(
        "lakekeeper",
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


def load(cat, table):
    return cat.load_table((NAMESPACE, table))


def describe(name, values, unit="s"):
    if not values:
        print(f"{name}: no samples")
        return
    ordered = sorted(values)

    def pct(p):
        return ordered[min(len(ordered) - 1, int(len(ordered) * p))]

    print(
        f"{name}: n={len(values)} min={min(values):.1f}{unit} "
        f"p50={statistics.median(values):.1f}{unit} p90={pct(0.9):.1f}{unit} "
        f"max={max(values):.1f}{unit} mean={statistics.mean(values):.1f}{unit}"
    )


def cmd_freshness(args):
    """Freshness by the DQ runner's definition (age of the latest snapshot),
    sampled over time, plus the interval between consecutive commits.

    Freshness is the output. The commit interval is what produces it, and the
    two are reported separately on purpose."""
    cat = catalog()
    deadline = time.time() + args.minutes * 60
    ages, commit_times = [], []
    seen = set()
    print(f"sampling {NAMESPACE}.{args.table} every {args.interval}s for {args.minutes} min")
    while time.time() < deadline:
        table = load(cat, args.table)
        snap = table.current_snapshot()
        if snap:
            age = time.time() - snap.timestamp_ms / 1000
            ages.append(age)
            if snap.snapshot_id not in seen:
                seen.add(snap.snapshot_id)
                commit_times.append(snap.timestamp_ms / 1000)
                print(
                    f"  {time.strftime('%H:%M:%S')} new snapshot {snap.snapshot_id} "
                    f"age_at_discovery={age:.1f}s "
                    f"total-records={snap.summary.additional_properties.get('total-records')}"
                )
        time.sleep(args.interval)
    print()
    describe("freshness_seconds", ages)
    gaps = [b - a for a, b in zip(commit_times, commit_times[1:])]
    describe("commit_interval_seconds", gaps)
    print(f"snapshots observed: {len(seen)}")


def cmd_snapshots(args):
    """Every snapshot with its delete-file counters.

    This is the measurement-4 evidence: whether tiering writes equality
    deletes, position deletes, or neither."""
    table = load(catalog(), args.table)
    for snap in table.snapshots():
        p = snap.summary.additional_properties
        print(
            f"{time.strftime('%H:%M:%S', time.gmtime(snap.timestamp_ms / 1000))} "
            f"{str(snap.summary.operation):18s} "
            f"records={p.get('total-records', '-'):>8} "
            f"data-files={p.get('total-data-files', '-'):>4} "
            f"eq-del={p.get('total-equality-deletes', '-'):>4} "
            f"pos-del={p.get('total-position-deletes', '-'):>4} "
            f"del-files={p.get('total-delete-files', '-'):>4}"
        )


def cmd_txdedup(args):
    """Lab 1's E1b, unchanged: DELETE then INSERT of one key inside one
    transaction, repeated over N keys.

    On lab 1 the delete won for 50 of 50 keys, because the sink's in-batch
    dedup breaks ties by operation priority. Fluss decides this its own way."""
    run = uuid.uuid4().hex[:6]
    print(f"run tag: {run}, keys: {args.keys}")
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM inventory.customers WHERE id > 1004 "
                "AND id NOT IN (SELECT purchaser FROM inventory.orders) "
                "ORDER BY id LIMIT %s",
                (args.keys,),
            )
            ids = [r[0] for r in cur.fetchall()]
        conn.commit()
    if len(ids) < args.keys:
        print(f"only {len(ids)} usable keys found; continuing with those")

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
    print(f"applied delete+insert for {len(ids)} keys, waiting {args.wait}s for tiering")
    time.sleep(args.wait)

    # read through DuckDB, not PyIceberg: once tiering has written its first
    # equality deletes, PyIceberg raises on this table (see measurement 4)
    import duckdb

    import iceberg_reader

    arrow = iceberg_reader.scan_table(f"{NAMESPACE}.{args.table}")
    con = duckdb.connect()
    con.register("t", arrow)
    id_list = ",".join(str(i) for i in ids)
    live = con.execute(
        f"SELECT count(*) FROM t WHERE id IN ({id_list}) "
        "AND COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'"
    ).fetchone()[0]
    rows = con.execute(f"SELECT count(*) FROM t WHERE id IN ({id_list})").fetchone()[0]
    ops = con.execute(
        f"SELECT __op, __deleted, count(*) FROM t WHERE id IN ({id_list}) "
        "GROUP BY 1, 2 ORDER BY 3 DESC"
    ).fetchall()
    with psycopg.connect(PG_DSN, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM inventory.customers WHERE id IN ({id_list})")
        in_source = cur.fetchone()[0]

    print(f"keys touched          : {len(ids)}")
    print(f"live in postgres      : {in_source}")
    print(f"live in iceberg       : {live}")
    print(f"rows in iceberg       : {rows}  (duplicate rows: {rows - len(ids)})")
    print("(op, deleted) -> count:")
    for op, deleted, n in ops:
        print(f"    {op!r}/{deleted!r}: {n}")


def cmd_dupes(args):
    """Duplicate live rows per primary key in the tiered table.

    Lab 1's answer to an unclean stop was a **second live copy** of the
    re-delivered key, because a winning `c` event carries no equality delete.
    This is the same question asked of the Fluss chain."""
    import duckdb

    import iceberg_reader

    pk = args.pk
    arrow = iceberg_reader.scan_table(f"{NAMESPACE}.{args.table}")
    con = duckdb.connect()
    con.register("t", arrow)
    live = "COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'"
    rows = con.execute(f"SELECT count(*) FROM t WHERE {live}").fetchone()[0]
    keys = con.execute(f"SELECT count(DISTINCT {pk}) FROM t WHERE {live}").fetchone()[0]
    dup = con.execute(
        f"SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT count(*) AS c FROM t "
        f"WHERE {live} GROUP BY {pk} HAVING count(*) > 1)"
    ).fetchone()[0]
    with psycopg.connect(PG_DSN, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM inventory.{args.table.replace('dbz_inventory_', '')}")
        source = cur.fetchone()[0]
    print(f"source rows       : {source}")
    print(f"live rows in lake : {rows}")
    print(f"distinct live keys: {keys}")
    print(f"duplicate live rows: {int(dup or 0)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--table", default=DEFAULT_TABLE)
    sub = ap.add_subparsers(dest="cmd", required=True)

    f = sub.add_parser("freshness", help="freshness and commit-interval distributions")
    f.add_argument("--minutes", type=float, default=10)
    f.add_argument("--interval", type=float, default=5)
    f.set_defaults(func=cmd_freshness)

    s = sub.add_parser("snapshots", help="per-snapshot delete-file counters")
    s.set_defaults(func=cmd_snapshots)

    t = sub.add_parser("txdedup", help="delete+insert of one key in one transaction")
    t.add_argument("--keys", type=int, default=50)
    t.add_argument("--wait", type=int, default=120)
    t.set_defaults(func=cmd_txdedup)

    d = sub.add_parser("dupes", help="duplicate live rows per primary key")
    d.add_argument("--pk", default="id")
    d.set_defaults(func=cmd_dupes)

    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
