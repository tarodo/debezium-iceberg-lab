"""DQ loop: postgres vs iceberg checks -> prometheus gauges."""
import os
import time
import traceback

import psycopg
from prometheus_client import Counter, Gauge, start_http_server
from pyiceberg.catalog import load_catalog

import checks
import iceberg_reader
from lineage import LineageEmitter

PG_DSN = os.environ["DQ_PG_DSN"]
TABLES = [t.strip() for t in os.environ["DQ_TABLES"].split(",") if t.strip()]
NAMESPACE = os.environ.get("DQ_ICEBERG_NAMESPACE", "cdc")
TOPIC_PREFIX = os.environ.get("DQ_TOPIC_PREFIX", "dbz")
INTERVAL = float(os.environ.get("DQ_INTERVAL_SECONDS", "30"))
TOLERANCE = int(os.environ.get("DQ_ROWCOUNT_TOLERANCE", "25"))
FRESHNESS_MAX = float(os.environ.get("DQ_FRESHNESS_MAX_SECONDS", "120"))
NULL_CHECKS = dict(
    item.split(":") for item in os.environ.get("DQ_NULL_CHECKS", "").split(",") if item
)
PK_OVERRIDES = {"inventory.products_on_hand": "product_id"}

G_OK = Gauge("dq_check_ok", "1 if check passed", ["table", "check"])
G_SRC = Gauge("dq_rowcount_source", "rows in source table", ["table"])
G_DST = Gauge("dq_rowcount_iceberg", "live rows in iceberg table", ["table"])
G_DIFF = Gauge("dq_rowcount_diff", "abs(source - iceberg live)", ["table"])
G_FRESH = Gauge("dq_freshness_seconds", "age of last iceberg snapshot", ["table"])
G_DUP = Gauge("dq_duplicate_pk_rows", "extra rows sharing a pk", ["table"])
G_NULL = Gauge("dq_null_rate", "fraction of NULLs in column", ["table", "column"])
C_CYCLES = Counter("dq_cycles_total", "completed dq cycles")
C_ERRORS = Counter("dq_cycle_errors_total", "errors during dq cycles")


def iceberg_ident(pg_table: str) -> str:
    return f"{NAMESPACE}.{TOPIC_PREFIX}_{pg_table.replace('.', '_')}"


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
    with pg_conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {pg_table}")
        src = cur.fetchone()[0]
    pg_conn.commit()

    live = checks.live_rows(iceberg_reader.scan_table(iceberg_ident(pg_table)))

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
        else float("inf")
    )
    G_FRESH.labels(pg_table).set(fresh)
    fresh_ok = fresh <= FRESHNESS_MAX
    G_OK.labels(pg_table, "freshness").set(int(fresh_ok))
    ok_all = ok_all and fresh_ok

    dup = checks.duplicate_pk_rows(live, pk=PK_OVERRIDES.get(pg_table, "id"))
    G_DUP.labels(pg_table).set(dup)
    G_OK.labels(pg_table, "duplicates").set(int(dup == 0))
    ok_all = ok_all and dup == 0

    column = NULL_CHECKS.get(pg_table)
    if column:
        rate = checks.null_rate(live, column)
        G_NULL.labels(pg_table, column).set(rate)
        G_OK.labels(pg_table, "nulls").set(int(rate == 0))
        ok_all = ok_all and rate == 0
    return ok_all


def main():
    start_http_server(8000)
    lineage = LineageEmitter()
    while True:
        cycle_ok = True
        try:
            catalog = make_catalog()
            with psycopg.connect(PG_DSN) as pg_conn:
                for pg_table in TABLES:
                    try:
                        cycle_ok = check_table(catalog, pg_conn, pg_table) and cycle_ok
                    except Exception:
                        C_ERRORS.inc()
                        cycle_ok = False
                        G_OK.labels(pg_table, "rowcount").set(0)
                        traceback.print_exc()
        except Exception:
            C_ERRORS.inc()
            cycle_ok = False
            traceback.print_exc()
        C_CYCLES.inc()
        lineage.emit_cycle(
            TABLES, [iceberg_ident(t) for t in TABLES], cycle_ok
        )
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
