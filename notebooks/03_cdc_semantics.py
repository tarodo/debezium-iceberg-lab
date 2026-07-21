# %% [markdown]
# # 03 — Семантика CDC: insert/update/delete и эволюция схемы
# Делаем изменение в Postgres и смотрим, как оно доезжает до Iceberg.
# Датаген работает параллельно — все проверки привязаны к нашим уникальным строкам.

# %%
import time
import uuid

import duckdb
import psycopg
from pyiceberg.catalog import load_catalog

CATALOG_PROPS = {
    "type": "rest",
    "uri": "http://lakekeeper:8181/catalog",
    "warehouse": "lakehouse",
    "s3.endpoint": "http://minio:9000",
    "s3.access-key-id": "minio",
    "s3.secret-access-key": "minio12345",
    "s3.region": "local-01",
}
catalog = load_catalog("lakekeeper", **CATALOG_PROPS)  # только метаданные/схема
pg = psycopg.connect(
    "postgresql://postgres:postgres@postgres-source:5432/postgres", autocommit=True
)


def read_customers(predicate):
    """Данные читаем DuckDB-ом: PyIceberg не умеет equality deletes (upsert-sink).
    Свежее подключение на каждый вызов — чтобы видеть новые снапшоты."""
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
    con.execute(
        """
        CREATE OR REPLACE SECRET minio_secret (
            TYPE s3, PROVIDER config, KEY_ID 'minio', SECRET 'minio12345',
            REGION 'local-01', ENDPOINT 'minio:9000', URL_STYLE 'path', USE_SSL false
        );
        """
    )
    con.execute(
        """
        ATTACH 'lakehouse' AS lake (
            TYPE iceberg, ENDPOINT 'http://lakekeeper:8181/catalog',
            AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none'
        );
        """
    )
    rows = (
        con.execute(
            f"SELECT * FROM lake.cdc.dbz_inventory_customers WHERE {predicate}"
        )
        .arrow()
        .read_all()
        .to_pylist()
    )
    con.close()
    return rows


def wait_rows(predicate, retries=40, delay=2):
    for _ in range(retries):
        rows = read_customers(predicate)
        if rows:
            return rows
        time.sleep(delay)
    raise TimeoutError(f"no rows for: {predicate}")


# %% [markdown]
# ## INSERT → событие `__op = 'c'` (или 'r' для снапшота)

# %%
email = f"nb3-{uuid.uuid4().hex[:8]}@example.com"
pg.execute(
    "INSERT INTO inventory.customers (first_name, last_name, email) "
    "VALUES ('Nb', 'Three', %s)",
    (email,),
)
row = wait_rows(f"email = '{email}'")[0]
cid = row["id"]
# заказ «прикалывает» строку: datagen не удаляет customers, на которых ссылаются orders
pg.execute(
    "INSERT INTO inventory.orders (order_date, purchaser, quantity, product_id) "
    "VALUES (CURRENT_DATE, %s, 1, 101)",
    (cid,),
)
print({k: row[k] for k in ["id", "email", "__op", "__deleted", "__source_ts_ms"]})

# %% [markdown]
# ## UPDATE → та же строка перезаписана upsert'ом, `__op = 'u'`

# %%
new_email = f"upd-{uuid.uuid4().hex[:8]}@example.com"
pg.execute("UPDATE inventory.customers SET email = %s WHERE id = %s", (new_email, cid))
row = wait_rows(f"id = {cid} AND email = '{new_email}'")[0]
print({k: row[k] for k in ["id", "email", "__op", "__deleted"]})

# %% [markdown]
# ## DELETE → строка не исчезает, а помечается (`upsert-keep-deletes=true`)

# %%
# сперва снимаем «прикалывающий» заказ, иначе DELETE customer нарушит FK
pg.execute("DELETE FROM inventory.orders WHERE purchaser = %s", (cid,))
pg.execute("DELETE FROM inventory.customers WHERE id = %s", (cid,))
deleted = wait_rows(f"id = {cid} AND CAST(__deleted AS VARCHAR) = 'true'")[0]
print({k: deleted[k] for k in ["id", "email", "__op", "__deleted"]})

# %% [markdown]
# ## Эволюция схемы: ALTER TABLE на источнике

# %%
print("schema BEFORE:")
print(catalog.load_table("cdc.dbz_inventory_customers").schema())
pg.execute(
    "ALTER TABLE inventory.customers "
    "ADD COLUMN IF NOT EXISTS loyalty_tier varchar(16) DEFAULT 'basic'"
)
email2 = f"nb3-schema-{uuid.uuid4().hex[:8]}@example.com"
pg.execute(
    "INSERT INTO inventory.customers (first_name, last_name, email, loyalty_tier) "
    "VALUES ('Schema', 'Evo', %s, 'gold')",
    (email2,),
)
wait_rows(f"email = '{email2}'")
print("schema AFTER:")
print(catalog.load_table("cdc.dbz_inventory_customers").schema())

# %% [markdown]
# ## Откат эксперимента (чтобы ноутбук был воспроизводим)
# Колонка в Iceberg останется — это нормально: Iceberg-схема эволюционирует только вперёд.

# %%
pg.execute("ALTER TABLE inventory.customers DROP COLUMN loyalty_tier")
print("source schema reverted")
