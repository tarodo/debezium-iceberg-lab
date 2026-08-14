"""DQ loop: postgres vs iceberg checks -> prometheus gauges."""
import os
import time
import traceback

import psycopg
from prometheus_client import Counter, Gauge, start_http_server
from psycopg import sql
from pyiceberg.catalog import load_catalog

import checks
import iceberg_reader
import source_metrics
from lineage import LineageEmitter

PG_DSN = os.environ["DQ_PG_DSN"]
TABLES = [t.strip() for t in os.environ["DQ_TABLES"].split(",") if t.strip()]
NAMESPACE = os.environ.get("DQ_ICEBERG_NAMESPACE", "cdc")
TOPIC_PREFIX = os.environ.get("DQ_TOPIC_PREFIX", "dbz")
INTERVAL = float(os.environ.get("DQ_INTERVAL_SECONDS", "30"))
TOLERANCE = int(os.environ.get("DQ_ROWCOUNT_TOLERANCE", "25"))
FRESHNESS_MAX = float(os.environ.get("DQ_FRESHNESS_MAX_SECONDS", "120"))
CONNECT_TIMEOUT = int(os.environ.get("DQ_PG_CONNECT_TIMEOUT", "10"))
NULL_CHECKS = dict(
    item.split(":") for item in os.environ.get("DQ_NULL_CHECKS", "").split(",") if item
)
# tables whose primary key is not `id`; overridable so a new table in DQ_TABLES
# doesn't silently break the duplicates and keys checks
PK_OVERRIDES = dict(
    item.split(":")
    for item in os.environ.get(
        "DQ_PK_OVERRIDES", "inventory.products_on_hand:product_id"
    ).split(",")
    if item
)
IDENT_TEMPLATE = os.environ.get("DQ_IDENT_TEMPLATE", "{ns}.{prefix}_{schema}_{table}")
CHECK_NAMES = ("rowcount", "freshness", "duplicates", "keys")
NO_SNAPSHOT = -1.0  # freshness sentinel: +Inf would pin every max() panel forever

G_OK = Gauge("dq_check_ok", "1 if check passed", ["table", "check"])
G_SRC = Gauge("dq_rowcount_source", "rows in source table", ["table"])
G_DST = Gauge("dq_rowcount_iceberg", "live rows in iceberg table", ["table"])
G_DIFF = Gauge("dq_rowcount_diff", "abs(source - iceberg live)", ["table"])
G_FRESH = Gauge(
    "dq_freshness_seconds", f"age of last iceberg snapshot ({NO_SNAPSHOT} = none yet)", ["table"]
)
G_DUP = Gauge("dq_duplicate_pk_rows", "extra rows sharing a pk", ["table"])
G_MISSING = Gauge("dq_missing_keys", "keys live in source but absent from iceberg", ["table"])
G_EXTRA = Gauge("dq_extra_keys", "keys live in iceberg but absent from source", ["table"])
G_NULL = Gauge("dq_null_rate", "fraction of NULLs in column", ["table", "column"])
C_CYCLES = Counter("dq_cycles_total", "completed dq cycles")
C_ERRORS = Counter("dq_cycle_errors_total", "errors during dq cycles")


def iceberg_ident(pg_table: str) -> str:
    """Source table name -> Iceberg identifier.

    Templated because every transport names its tables differently: Debezium
    prefixes with the topic prefix and the schema, dlt names the table after the
    resource. Keeping the checks and the tests on one template means a new tool
    needs an env var, not a code change."""
    schema, table = pg_table.split(".", 1)
    return IDENT_TEMPLATE.format(
        ns=NAMESPACE, prefix=TOPIC_PREFIX, schema=schema, table=table
    )


def checks_for(pg_table: str):
    """Checks this table actually runs — resetting a check it never runs would
    leave a gauge stuck at 0 with nothing to set it back."""
    return CHECK_NAMES + (("nulls",) if NULL_CHECKS.get(pg_table) else ())


def make_catalog():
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


def check_table(catalog, pg_conn, pg_table: str) -> bool:
    ok_all = True
    pk = PK_OVERRIDES.get(pg_table, "id")
    column = NULL_CHECKS.get(pg_table)
    schema, table = pg_table.split(".", 1)
    with pg_conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT {pk} FROM {tbl}").format(
                pk=sql.Identifier(pk), tbl=sql.Identifier(schema, table)
            )
        )
        source_keys = [row[0] for row in cur.fetchall()]
    pg_conn.commit()
    src = len(source_keys)

    # narrow scan: the table keeps every soft-deleted version, and the checks
    # below only need the key, the delete flag and the null-checked column
    wanted = ["__deleted", pk] + ([column] if column else [])
    live = checks.live_rows(
        iceberg_reader.scan_table(iceberg_ident(pg_table), columns=dict.fromkeys(wanted))
    )

    res = checks.rowcount_check(src, live.num_rows, TOLERANCE)
    G_SRC.labels(pg_table).set(res.source)
    G_DST.labels(pg_table).set(res.target)
    G_DIFF.labels(pg_table).set(res.diff)
    G_OK.labels(pg_table, "rowcount").set(int(res.ok))
    ok_all = ok_all and res.ok

    snap = catalog.load_table(iceberg_ident(pg_table)).current_snapshot()
    fresh = (
        checks.freshness_seconds(snap.timestamp_ms, time.time() * 1000)
        if snap
        else NO_SNAPSHOT
    )
    G_FRESH.labels(pg_table).set(fresh)
    fresh_ok = 0 <= fresh <= FRESHNESS_MAX
    G_OK.labels(pg_table, "freshness").set(int(fresh_ok))
    ok_all = ok_all and fresh_ok

    dup = checks.duplicate_pk_rows(live, pk=pk)
    G_DUP.labels(pg_table).set(dup)
    G_OK.labels(pg_table, "duplicates").set(int(dup == 0))
    ok_all = ok_all and dup == 0

    keys = checks.key_diff(source_keys, live, pk=pk)
    G_MISSING.labels(pg_table).set(keys.missing)
    G_EXTRA.labels(pg_table).set(keys.extra)
    G_OK.labels(pg_table, "keys").set(int(keys.ok))
    ok_all = ok_all and keys.ok

    if column:
        rate = checks.null_rate(live, column)
        G_NULL.labels(pg_table, column).set(rate)
        G_OK.labels(pg_table, "nulls").set(int(rate == 0))
        ok_all = ok_all and rate == 0
    return ok_all


def main():
    start_http_server(8000)
    # never raises: a bad OPENLINEAGE_URL disables lineage instead of killing the
    # process before a single metric is served (see LineageEmitter.__init__)
    lineage = LineageEmitter()
    while True:
        cycle_ok = True
        # before the lake, and independently of it: an unreachable catalog must
        # not take the source metrics down with it
        source_metrics.collect_safe(PG_DSN, CONNECT_TIMEOUT)
        try:
            catalog = make_catalog()
            with psycopg.connect(PG_DSN, connect_timeout=CONNECT_TIMEOUT) as pg_conn:
                for pg_table in TABLES:
                    try:
                        cycle_ok = check_table(catalog, pg_conn, pg_table) and cycle_ok
                    except Exception:
                        C_ERRORS.inc()
                        cycle_ok = False
                        # every check for this table is now unknown, not just the
                        # one that raised — leaving the others green is how a
                        # fully unreadable table showed up as "1 failed check"
                        for name in checks_for(pg_table):
                            G_OK.labels(pg_table, name).set(0)
                        traceback.print_exc()
        except Exception:
            C_ERRORS.inc()
            cycle_ok = False
            # the catalog or Postgres itself is unreachable, so nothing was
            # checked this cycle: without this every dq_check_ok keeps its last
            # green value and the stand reports perfect health with the catalog
            # down (observed while stopping lakekeeper)
            for pg_table in TABLES:
                for name in checks_for(pg_table):
                    G_OK.labels(pg_table, name).set(0)
            traceback.print_exc()
        C_CYCLES.inc()
        lineage.emit_cycle(
            TABLES, [iceberg_ident(t) for t in TABLES], cycle_ok
        )
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
