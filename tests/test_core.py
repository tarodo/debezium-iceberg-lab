import os
import uuid

import requests
from conftest import wait_until

import iceberg_reader

EXPECTED = {
    "dbz_inventory_customers",
    "dbz_inventory_products",
    "dbz_inventory_orders",
    "dbz_inventory_products_on_hand",
}
NS = os.environ.get("SCD_STAGING_NS", "staging")


def test_lakekeeper_warehouse_configured():
    resp = requests.get(
        "http://lakekeeper:8181/catalog/v1/config",
        params={"warehouse": os.environ["DQ_ICEBERG_WAREHOUSE"]},
        timeout=5,
    )
    assert resp.status_code == 200


def test_staging_tables_created(catalog):
    wait_until(
        lambda: EXPECTED <= {t[-1] for t in catalog.list_tables(NS)},
        timeout=300,
        desc="debezium creates staging tables",
    )


def test_offsets_stored_in_iceberg(catalog):
    wait_until(
        lambda: any("offset" in t[-1] for t in catalog.list_tables(NS)),
        timeout=120,
        desc="debezium offset table in iceberg",
    )


def test_staging_has_lsn_and_grows(catalog, pg):
    def lsn_present():
        cols = iceberg_reader.scan_table(f"{NS}.dbz_inventory_customers").column_names
        return "__lsn" in cols and "__op" in cols

    wait_until(lsn_present, timeout=300, desc="staging has __lsn column")

    first = iceberg_reader.count_where(f"{NS}.dbz_inventory_customers", "1 = 1")

    def grew():
        return (
            iceberg_reader.count_where(f"{NS}.dbz_inventory_customers", "1 = 1")
            > first
        )

    wait_until(grew, timeout=120, desc="append log grows")


def test_insert_propagates(catalog, pg):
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

    wait_until(appeared, timeout=120, desc="insert visible in staging log")
