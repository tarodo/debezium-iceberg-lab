# %% [markdown]
# # 02 — Читаем Iceberg-таблицы DuckDB-ом и сверяем с источником
# DuckDB подключает REST-каталог напрямую (ATTACH ... TYPE iceberg).

# %%
import duckdb
import psycopg

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
con.execute(
    """
    CREATE OR REPLACE SECRET minio_secret (
        TYPE s3, PROVIDER config,
        KEY_ID 'minio', SECRET 'minio12345',
        REGION 'local-01', ENDPOINT 'minio:9000',
        URL_STYLE 'path', USE_SSL false
    );
    """
)
con.execute(
    """
    ATTACH 'lakehouse' AS lake (
        TYPE iceberg,
        ENDPOINT 'http://lakekeeper:8181/catalog',
        AUTHORIZATION_TYPE 'none',
        ACCESS_DELEGATION_MODE 'none'
    );
    """
)
con.sql("SHOW ALL TABLES").show()

# %% [markdown]
# ## Распределение CDC-операций (служебное поле `__op`)

# %%
con.sql(
    "SELECT __op, count(*) AS events "
    "FROM lake.cdc.dbz_inventory_customers GROUP BY 1 ORDER BY 2 DESC"
).show()

# %% [markdown]
# ## Сверка row-count: Postgres vs Iceberg (живые строки, без soft-delete)

# %%
pg = psycopg.connect("postgresql://postgres:postgres@postgres-source:5432/postgres")
for name in ["customers", "products", "orders", "products_on_hand"]:
    with pg.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM inventory.{name}")
        src = cur.fetchone()[0]
    pg.commit()
    dst = con.execute(
        f"SELECT count(*) FROM lake.cdc.dbz_inventory_{name} "
        "WHERE COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'"
    ).fetchone()[0]
    print(f"{name:18} pg={src:6} iceberg_live={dst:6} diff={src - dst}")

# %% [markdown]
# ## Soft-deleted строки (upsert-keep-deletes=true)

# %%
con.sql(
    "SELECT id, email, __op, __deleted "
    "FROM lake.cdc.dbz_inventory_customers "
    "WHERE CAST(__deleted AS VARCHAR) = 'true' LIMIT 10"
).show()

# %% [markdown]
# ## Time travel: таблица 5 минут назад vs сейчас

# %%
try:
    past = con.execute(
        "SELECT count(*) FROM lake.cdc.dbz_inventory_customers "
        "AT (TIMESTAMP => now() - INTERVAL 5 MINUTE)"
    ).fetchone()[0]
    now = con.execute(
        "SELECT count(*) FROM lake.cdc.dbz_inventory_customers"
    ).fetchone()[0]
    print(f"5 min ago: {past}, now: {now}, delta: {now - past}")
except Exception as exc:
    print("time travel требует ≥5 минут истории снапшотов:", exc)
