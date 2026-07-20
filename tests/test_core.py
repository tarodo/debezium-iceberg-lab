import os
import uuid

import requests
from conftest import wait_until

EXPECTED = {
    "dbz_inventory_customers",
    "dbz_inventory_products",
    "dbz_inventory_orders",
    "dbz_inventory_products_on_hand",
}
TOL = int(os.environ.get("DQ_ROWCOUNT_TOLERANCE", "25"))
NS = os.environ.get("DQ_ICEBERG_NAMESPACE", "cdc")


def _live_count(tbl):
    import checks

    tbl.refresh()
    return checks.live_rows(tbl.scan().to_arrow()).num_rows


def test_lakekeeper_warehouse_configured():
    resp = requests.get(
        "http://lakekeeper:8181/catalog/v1/config",
        params={"warehouse": os.environ["DQ_ICEBERG_WAREHOUSE"]},
        timeout=5,
    )
    assert resp.status_code == 200


def test_iceberg_tables_created(catalog):
    wait_until(
        lambda: EXPECTED <= {t[-1] for t in catalog.list_tables(NS)},
        timeout=300,
        desc="debezium creates iceberg tables",
    )


def test_offsets_stored_in_iceberg(catalog):
    wait_until(
        lambda: any("offset" in t[-1] for t in catalog.list_tables(NS)),
        timeout=120,
        desc="debezium offset table in iceberg",
    )


def test_rowcounts_reconcile(catalog, pg):
    tables = ["customers", "products", "orders", "products_on_hand"]

    def close_enough():
        for name in tables:
            with pg.cursor() as cur:
                cur.execute(f"SELECT count(*) FROM inventory.{name}")
                src = cur.fetchone()[0]
            pg.commit()
            tbl = catalog.load_table(f"{NS}.dbz_inventory_{name}")
            if abs(src - _live_count(tbl)) > TOL:
                return False
        return True

    wait_until(close_enough, timeout=180, desc="rowcounts reconcile within tolerance")


def test_insert_propagates(catalog, pg):
    email = f"verify-{uuid.uuid4().hex[:8]}@example.com"
    with pg.cursor() as cur:
        cur.execute(
            "INSERT INTO inventory.customers (first_name, last_name, email) "
            "VALUES ('Ver', 'Ify', %s)",
            (email,),
        )
    pg.commit()
    tbl = catalog.load_table(f"{NS}.dbz_inventory_customers")

    def appeared():
        tbl.refresh()
        return tbl.scan(row_filter=f"email == '{email}'").to_arrow().num_rows > 0

    wait_until(appeared, timeout=120, desc="insert visible in iceberg")
