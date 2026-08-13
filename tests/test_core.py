import os
import uuid

import pytest
from conftest import http_get, wait_until

import iceberg_reader

EXPECTED = {
    "dbz_inventory_customers",
    "dbz_inventory_products",
    "dbz_inventory_orders",
    "dbz_inventory_products_on_hand",
}
TOL = int(os.environ.get("DQ_ROWCOUNT_TOLERANCE", "25"))
NS = os.environ.get("DQ_ICEBERG_NAMESPACE", "cdc")
# which sink chain is up: `core` (memiiso) or `fluss`. The table names and the
# reconciliation are identical either way; only where Debezium keeps its offsets
# differs, and that is a property of the sink, not of the data.
CHAIN = os.environ.get("DQ_CHAIN", "core")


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
    CHAIN != "core",
    reason="IcebergOffsetBackingStore is a memiiso class; the upstream server "
    "image used by the fluss chain keeps offsets in a file instead",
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
