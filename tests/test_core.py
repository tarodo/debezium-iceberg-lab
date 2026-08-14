import os
import uuid

import pytest
from conftest import http_get, wait_until

import iceberg_reader

TOL = int(os.environ.get("DQ_ROWCOUNT_TOLERANCE", "25"))
NS = os.environ.get("DQ_ICEBERG_NAMESPACE", "cdc")
PREFIX = os.environ.get("DQ_TOPIC_PREFIX", "dbz")
# same template the DQ runner uses, so a transport that names its tables
# differently needs an env var here too and not an edit
IDENT_TEMPLATE = os.environ.get("DQ_IDENT_TEMPLATE", "{ns}.{prefix}_{schema}_{table}")
SOURCE_TABLES = ["customers", "products", "orders", "products_on_hand"]
EXPECTED = {
    IDENT_TEMPLATE.format(ns=NS, prefix=PREFIX, schema="inventory", table=t).split(
        ".", 1
    )[1]
    for t in SOURCE_TABLES
}
# the Iceberg offset table is a memiiso feature; transports that keep their
# state elsewhere skip that check
OFFSETS_IN_ICEBERG = os.environ.get("DQ_OFFSETS_IN_ICEBERG", "1") == "1"


def test_lakekeeper_warehouse_configured():
    resp = http_get(
        "http://lakekeeper:8181/catalog/v1/config",
        params={"warehouse": os.environ["DQ_ICEBERG_WAREHOUSE"]},
    )
    assert resp.status_code == 200


def test_iceberg_tables_created(catalog):
    wait_until(
        lambda: EXPECTED <= {t[-1] for t in catalog.list_tables(NS)},
        timeout=300,
        desc="debezium creates iceberg tables",
    )


@pytest.mark.skipif(
    not OFFSETS_IN_ICEBERG,
    reason="this transport does not keep its offsets in an Iceberg table",
)
def test_offsets_stored_in_iceberg(catalog):
    wait_until(
        lambda: any("offset" in t[-1] for t in catalog.list_tables(NS)),
        timeout=120,
        desc="debezium offset table in iceberg",
    )


def test_rowcounts_reconcile(pg):
    tables = ["customers", "products", "orders", "products_on_hand"]

    def close_enough():
        for name in tables:
            with pg.cursor() as cur:
                cur.execute(f"SELECT count(*) FROM inventory.{name}")
                src = cur.fetchone()[0]
            pg.commit()
            live = iceberg_reader.live_count(f"{NS}.dbz_inventory_{name}")
            if abs(src - live) > TOL:
                return False
        return True

    wait_until(close_enough, timeout=180, desc="rowcounts reconcile within tolerance")


def test_insert_propagates(pg):
    email = f"verify-{uuid.uuid4().hex[:8]}@example.com"
    with pg.cursor() as cur:
        cur.execute(
            "INSERT INTO inventory.customers (first_name, last_name, email) "
            "VALUES ('Ver', 'Ify', %s)",
            (email,),
        )
    pg.commit()

    def appeared():
        return (
            iceberg_reader.count_where(
                f"{NS}.dbz_inventory_customers", f"email = '{email}'"
            )
            > 0
        )

    try:
        wait_until(appeared, timeout=120, desc="insert visible in iceberg")
    finally:
        # every `make verify` used to leave one more verify-* customer behind
        with pg.cursor() as cur:
            cur.execute("DELETE FROM inventory.customers WHERE email = %s", (email,))
        pg.commit()
