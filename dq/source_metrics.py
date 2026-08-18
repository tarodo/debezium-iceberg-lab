"""Source-side Postgres health.

Every existing check in this repository counts rows, duplicates, keys, nulls or
freshness, and every one of them looks at the lake. None looks back at the
source, so a number taken while the source was already degrading reads exactly
like a number taken while it was healthy.

These are raw gauges with no pass/fail on purpose. What counts as "too much slot
lag" is the subject of the operational phase; a threshold invented here would be
a claim no run produced. They also stay out of the `dq_` namespace: the
"Failed DQ checks" panel sums `dq_check_ok`, and source state is not a check.

Requires a role that can read pg_ls_waldir() — superuser or pg_monitor.
"""
import time
import traceback

import psycopg
from prometheus_client import Gauge

G_SCRAPE_OK = Gauge("src_pg_scrape_ok", "1 if the source scrape completed")
G_SLOT_ACTIVE = Gauge("src_pg_slot_active", "1 if the replication slot is active", ["slot"])
G_SLOT_RESTART_LAG = Gauge(
    "src_pg_slot_restart_lsn_lag_bytes",
    "WAL bytes the server must keep for this slot (current LSN - restart_lsn)",
    ["slot"],
)
G_SLOT_FLUSH_LAG = Gauge(
    "src_pg_slot_confirmed_flush_lag_bytes",
    "WAL bytes between the current LSN and the slot's confirmed_flush_lsn",
    ["slot"],
)
G_SLOT_XMIN_AGE = Gauge(
    "src_pg_slot_catalog_xmin_age",
    "transactions since the slot's catalog_xmin; this is what pins autovacuum",
    ["slot"],
)
G_WAL_BYTES = Gauge("src_pg_wal_bytes", "total size of pg_wal")
G_FROZEN_AGE = Gauge(
    "src_pg_datfrozenxid_age", "age(datfrozenxid) per database", ["datname"]
)
G_WALSENDERS = Gauge("src_pg_walsender_count", "walsender backends in pg_stat_activity")
G_CATALOG_FROZEN_AGE = Gauge(
    "src_pg_catalog_relfrozenxid_age",
    "age(relfrozenxid) of the oldest catalog relation; what a pinned catalog_xmin blocks",
)
G_XMIN_AGE_RATE = Gauge(
    "src_pg_slot_catalog_xmin_age_rate",
    "growth of a slot's catalog_xmin age per second; >0 sustained means the slot is not advancing",
    ["slot"],
)

# Catalog relations whose freeze horizon a stalled logical slot actually pins.
# age(datfrozenxid) per database is the aggregate and moves later.
CATALOG_RELS = ("pg_class", "pg_attribute", "pg_type", "pg_index")

CATALOG_FROZEN_SQL = """
SELECT COALESCE(max(age(relfrozenxid)), 0) FROM pg_class
WHERE relname = ANY(%s) AND relkind IN ('r','t','m')
"""

# Previous (timestamp, catalog_xmin age) per slot, for the rate below.
_last_xmin: dict = {}


def xmin_age_rate(slot: str, age: int, now: float, history: dict) -> float | None:
    """Growth of a slot's catalog_xmin age, per second.

    This is the metric that would have caught the outage earliest, and the
    reason is that it has no reason to move when everything is healthy: a
    transport that keeps confirming its LSN holds catalog_xmin near the current
    transaction, so the age stays flat no matter how much load runs. A rate at
    or near 1.0 means the horizon is standing still while the database moves --
    which is exactly the state a dead sink puts the source in, and it shows up
    long before WAL size or slot lag look alarming.

    Returns None on the first observation, when there is no previous point."""
    prev = history.get(slot)
    history[slot] = (now, age)
    if prev is None:
        return None
    prev_t, prev_age = prev
    dt = now - prev_t
    if dt <= 0:
        return None
    return (age - prev_age) / dt

SLOTS_SQL = """
SELECT slot_name,
       active::int,
       CASE WHEN restart_lsn IS NULL THEN NULL
            ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) END,
       CASE WHEN confirmed_flush_lsn IS NULL THEN NULL
            ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) END,
       CASE WHEN catalog_xmin IS NULL THEN NULL ELSE age(catalog_xmin) END
FROM pg_replication_slots
"""
WAL_SQL = "SELECT COALESCE(sum(size), 0) FROM pg_ls_waldir()"
FROZEN_SQL = "SELECT datname, age(datfrozenxid) FROM pg_database WHERE datallowconn"
WALSENDER_SQL = "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender'"


def _clear():
    """Drop the labelled series instead of leaving the last good reading.

    A stale gauge is how this stand once reported perfect health with the
    catalog down (docs/notes/2026-08-04-catalog-outage.md). Absence is honest;
    src_pg_scrape_ok says whether the absence is a scrape failure."""
    G_SLOT_ACTIVE.clear()
    G_SLOT_RESTART_LAG.clear()
    G_SLOT_FLUSH_LAG.clear()
    G_SLOT_XMIN_AGE.clear()
    G_XMIN_AGE_RATE.clear()
    G_FROZEN_AGE.clear()


def collect(pg_conn) -> None:
    """Read source-side health into the gauges. Raises on failure."""
    _clear()
    with pg_conn.cursor() as cur:
        cur.execute(SLOTS_SQL)
        for name, active, restart_lag, flush_lag, xmin_age in cur.fetchall():
            G_SLOT_ACTIVE.labels(name).set(active)
            if restart_lag is not None:
                G_SLOT_RESTART_LAG.labels(name).set(restart_lag)
            if flush_lag is not None:
                G_SLOT_FLUSH_LAG.labels(name).set(flush_lag)
            if xmin_age is not None:
                G_SLOT_XMIN_AGE.labels(name).set(xmin_age)
                rate = xmin_age_rate(name, xmin_age, time.time(), _last_xmin)
                if rate is not None:
                    G_XMIN_AGE_RATE.labels(name).set(rate)

        cur.execute(WAL_SQL)
        G_WAL_BYTES.set(cur.fetchone()[0])

        cur.execute(FROZEN_SQL)
        for datname, age in cur.fetchall():
            G_FROZEN_AGE.labels(datname).set(age)

        cur.execute(WALSENDER_SQL)
        G_WALSENDERS.set(cur.fetchone()[0])

        cur.execute(CATALOG_FROZEN_SQL, (list(CATALOG_RELS),))
        G_CATALOG_FROZEN_AGE.set(cur.fetchone()[0])
    pg_conn.commit()


def collect_safe(dsn: str, connect_timeout: int = 10) -> bool:
    """collect() on its own connection, reporting failure instead of raising it.

    Its own connection on purpose: source health has to survive a dead lake, and
    the lake-facing part of the cycle builds the catalog first. Sharing that
    path would mean an unreachable catalog silently takes the source metrics
    with it — which is the one scenario they exist for."""
    try:
        with psycopg.connect(dsn, connect_timeout=connect_timeout) as pg_conn:
            collect(pg_conn)
        G_SCRAPE_OK.set(1)
        return True
    except Exception:
        _clear()
        G_SCRAPE_OK.set(0)
        traceback.print_exc()
        return False
