"""DQ loop: postgres vs scd layer checks (via Trino) -> prometheus gauges."""
import os
import time
import traceback

import psycopg
from prometheus_client import Counter, Gauge, start_http_server
from pyiceberg.catalog import load_catalog

import checks
import scd_trino
import scd_watermark
from lineage import LineageEmitter

PG_DSN = os.environ["DQ_PG_DSN"]
TABLES = [t.strip() for t in os.environ["DQ_TABLES"].split(",") if t.strip()]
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
G_MULTI_ACTIVE = Gauge("dq_scd2_multi_active", "keys with active count != 1", ["table"])
G_OVERLAPS = Gauge("dq_scd2_overlaps", "overlapping interval pairs", ["table"])
G_STAGING_LAG = Gauge("dq_staging_lag_events", "staging max lsn - scd1 watermark", ["table"])
C_CYCLES = Counter("dq_cycles_total", "completed dq cycles")
C_ERRORS = Counter("dq_cycle_errors_total", "errors during dq cycles")


def iceberg_ident(pg_table: str) -> str:
    # reconciliation target is now the scd1 mirror
    return f"{os.environ.get('SCD1_NS', 'scd1')}.{TOPIC_PREFIX}_{pg_table.replace('.', '_')}"


def scd2_ident(pg_table: str) -> str:
    return f"{os.environ.get('SCD2_NS', 'scd2')}.{TOPIC_PREFIX}_{pg_table.replace('.', '_')}"


def staging_ident(pg_table: str) -> str:
    return f"{os.environ.get('SCD_STAGING_NS', 'staging')}.{TOPIC_PREFIX}_{pg_table.replace('.', '_')}"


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

    live_cnt = scd_trino.fetch(
        f"SELECT count(*) FROM {iceberg_ident(pg_table)} WHERE deleted_flg = 0"
    )[0][0]
    res = checks.rowcount_check(src, int(live_cnt), TOLERANCE)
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

    dup = int(
        scd_trino.fetch(
            f"SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT count(*) c "
            f"FROM {iceberg_ident(pg_table)} WHERE deleted_flg = 0 "
            f"GROUP BY {PK_OVERRIDES.get(pg_table, 'id')} HAVING count(*) > 1)"
        )[0][0]
    )
    G_DUP.labels(pg_table).set(dup)
    G_OK.labels(pg_table, "duplicates").set(int(dup == 0))
    ok_all = ok_all and dup == 0

    column = NULL_CHECKS.get(pg_table)
    if column:
        rate = float(
            scd_trino.fetch(
                f"SELECT count(*) FILTER (WHERE {column} IS NULL) * 1.0 "
                f"/ GREATEST(count(*), 1) FROM {iceberg_ident(pg_table)} "
                f"WHERE deleted_flg = 0"
            )[0][0]
        )
        G_NULL.labels(pg_table, column).set(rate)
        G_OK.labels(pg_table, "nulls").set(int(rate == 0))
        ok_all = ok_all and rate == 0

    multi = scd_trino.fetch(
        f"SELECT count(*) FROM (SELECT 1 FROM {scd2_ident(pg_table)} "
        f"WHERE is_active_flg = 1 GROUP BY {PK_OVERRIDES.get(pg_table, 'id')} "
        f"HAVING count(*) <> 1)"
    )[0][0]
    G_MULTI_ACTIVE.labels(pg_table).set(int(multi))
    G_OK.labels(pg_table, "scd2_active").set(int(multi == 0))
    ok_all = ok_all and multi == 0

    overlaps = scd_trino.fetch(
        f"SELECT count(*) FROM (SELECT effective_from_dttm, "
        f"LAG(effective_to_dttm) OVER (PARTITION BY {PK_OVERRIDES.get(pg_table, 'id')} "
        f"ORDER BY effective_from_lsn) prev_to FROM {scd2_ident(pg_table)}) "
        f"WHERE prev_to > effective_from_dttm"
    )[0][0]
    G_OVERLAPS.labels(pg_table).set(int(overlaps))
    G_OK.labels(pg_table, "scd2_overlap").set(int(overlaps == 0))
    ok_all = ok_all and overlaps == 0

    max_lsn = scd_trino.fetch(
        f"SELECT COALESCE(MAX(__lsn), -1) FROM {staging_ident(pg_table)}"
    )[0][0]
    wm = scd_watermark.fallback(iceberg_ident(pg_table), "src_lsn")
    G_STAGING_LAG.labels(pg_table).set(max(0, int(max_lsn) - wm))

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
