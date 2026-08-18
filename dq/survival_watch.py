"""Source-side time series for the lake-outage experiments.

`dq/source_metrics.py` collects the right quantities and is the wrong shape for
this task, in three ways the brief names:

  * it takes **point samples** into Prometheus gauges. Here the *shape* over an
    outage is the result, so this writes a JSONL time series to a file.
  * `age(datfrozenxid)` per database is the **wrong grain**. What a stalled slot
    pins is vacuum on *catalog* tables, so this adds `age(relfrozenxid)` per
    relation for pg_class, pg_attribute, pg_type and pg_index.
  * it has **no vacuum visibility**, so "vacuum was blocked" can only be
    inferred. This adds pg_stat_progress_vacuum and the autovacuum counters, so
    it is an observation.

Three slot quantities are kept separate throughout and never collapsed into
"slot lag": `restart_lsn` is the disk risk, `confirmed_flush_lsn` is what the
transport has acknowledged, and `catalog_xmin` is the vacuum and wraparound
risk. Egor Kuts' argument is about the third one, and collapsing them loses the
distinction the whole task exists to measure.

    docker compose run --rm verify python survival_watch.py sample --dsn ...
    docker compose run --rm verify python survival_watch.py watch --minutes 20 --interval 10 --out f.jsonl
"""
import argparse
import json
import os
import sys
import time

import psycopg

CATALOG_RELS = ("pg_class", "pg_attribute", "pg_type", "pg_index")

SLOTS_SQL = """
SELECT slot_name, plugin, active,
       CASE WHEN restart_lsn IS NULL THEN NULL
            ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) END AS restart_lag_bytes,
       CASE WHEN confirmed_flush_lsn IS NULL THEN NULL
            ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) END AS flush_lag_bytes,
       CASE WHEN catalog_xmin IS NULL THEN NULL ELSE age(catalog_xmin) END AS catalog_xmin_age,
       wal_status, safe_wal_size, conflicting, invalidation_reason,
       EXTRACT(EPOCH FROM (now() - inactive_since))::bigint AS inactive_seconds
FROM pg_replication_slots ORDER BY slot_name
"""

# age(relfrozenxid) on the catalog tables a pinned catalog_xmin actually blocks.
RELFROZEN_SQL = """
SELECT relname, age(relfrozenxid) AS age
FROM pg_class
WHERE relname = ANY(%s) AND relkind IN ('r','t','m')
ORDER BY relname
"""

AUTOVAC_SQL = """
SELECT relname,
       COALESCE(autovacuum_count, 0) AS autovacuum_count,
       EXTRACT(EPOCH FROM (now() - last_autovacuum))::bigint AS last_autovacuum_seconds_ago
FROM pg_stat_all_tables
WHERE relname = ANY(%s)
ORDER BY relname
"""

VAC_PROGRESS_SQL = """
SELECT p.pid, c.relname, p.phase, p.heap_blks_total, p.heap_blks_scanned
FROM pg_stat_progress_vacuum p LEFT JOIN pg_class c ON c.oid = p.relid
"""

WAL_SQL = "SELECT COALESCE(sum(size), 0) FROM pg_ls_waldir()"
FROZEN_DB_SQL = "SELECT datname, age(datfrozenxid) FROM pg_database WHERE datallowconn ORDER BY datname"
WALSENDER_SQL = "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender'"
TXID_SQL = "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint"


def sample(conn) -> dict:
    """One point of the time series. Raises nothing on empty results."""
    out = {"at": time.time()}
    with conn.cursor() as cur:
        cur.execute(SLOTS_SQL)
        cols = [d.name for d in cur.description]
        out["slots"] = [dict(zip(cols, r)) for r in cur.fetchall()]

        cur.execute(WAL_SQL)
        out["pg_wal_bytes"] = cur.fetchone()[0]

        cur.execute(FROZEN_DB_SQL)
        out["datfrozenxid_age"] = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute(RELFROZEN_SQL, (list(CATALOG_RELS),))
        out["relfrozenxid_age"] = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute(AUTOVAC_SQL, (list(CATALOG_RELS),))
        out["autovacuum"] = {r[0]: {"count": r[1], "last_seconds_ago": r[2]} for r in cur.fetchall()}

        cur.execute(VAC_PROGRESS_SQL)
        vcols = [d.name for d in cur.description]
        out["vacuum_in_progress"] = [dict(zip(vcols, r)) for r in cur.fetchall()]

        cur.execute(WALSENDER_SQL)
        out["walsenders"] = cur.fetchone()[0]

        cur.execute(TXID_SQL)
        out["xmin"] = cur.fetchone()[0]
    conn.commit()
    return out


def max_catalog_relfrozen_age(point: dict):
    """The number that matters: the oldest catalog relation's freeze age.

    Per-database `age(datfrozenxid)` is the aggregate and moves later; this is
    the grain a pinned `catalog_xmin` actually blocks."""
    ages = [v for v in (point.get("relfrozenxid_age") or {}).values() if v is not None]
    return max(ages) if ages else None


def worst_slot(point: dict):
    """The slot pinning `catalog_xmin` hardest, or None when no slot exists."""
    slots = [s for s in point.get("slots") or [] if s.get("catalog_xmin_age") is not None]
    return max(slots, key=lambda s: s["catalog_xmin_age"]) if slots else None


def format_point(point: dict) -> str:
    w = worst_slot(point)
    rel = max_catalog_relfrozen_age(point)
    wal_mb = (point.get("pg_wal_bytes") or 0) / 1024 / 1024
    if w is None:
        slot_part = "slots=0"
    else:
        slot_part = (f"{w['slot_name']} active={'t' if w['active'] else 'f'} "
                     f"restart={(w['restart_lag_bytes'] or 0)/1024/1024:.1f}MB "
                     f"flush={(w['flush_lag_bytes'] or 0)/1024/1024:.1f}MB "
                     f"xmin_age={w['catalog_xmin_age']} "
                     f"wal_status={w['wal_status']}")
    vac = len(point.get("vacuum_in_progress") or [])
    return (f"{time.strftime('%H:%M:%S', time.localtime(point['at']))}  "
            f"{slot_part}  pg_wal={wal_mb:.0f}MB  catalog_relfrozen={rel}  vac_running={vac}")


def cmd_sample(args):
    with psycopg.connect(args.dsn) as conn:
        p = sample(conn)
    print(json.dumps(p, indent=2, default=str) if args.json else format_point(p))


def cmd_watch(args):
    deadline = time.time() + args.minutes * 60
    fh = open(args.out, "a") if args.out else None
    try:
        while True:
            try:
                with psycopg.connect(args.dsn, connect_timeout=5) as conn:
                    p = sample(conn)
                line = format_point(p)
            except Exception as exc:
                # A source that refuses connections is itself the measurement.
                p = {"at": time.time(), "error": f"{type(exc).__name__}: {exc}"}
                line = f"{time.strftime('%H:%M:%S')}  UNREACHABLE  {type(exc).__name__}: {str(exc)[:120]}"
            print(line, flush=True)
            if fh:
                fh.write(json.dumps(p, default=str) + "\n")
                fh.flush()
            if time.time() >= deadline:
                break
            time.sleep(args.interval)
    finally:
        if fh:
            fh.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dsn", default=os.environ.get("SURVIVAL_PG_DSN") or os.environ["DQ_PG_DSN"])
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("sample", help="one point")
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_sample)

    w = sub.add_parser("watch", help="time series to stdout and optionally a JSONL file")
    w.add_argument("--minutes", type=float, default=20)
    w.add_argument("--interval", type=float, default=10)
    w.add_argument("--out")
    w.set_defaults(func=cmd_watch)

    args = ap.parse_args()
    sys.exit(args.func(args) or 0)


if __name__ == "__main__":
    main()
