# %% [markdown]
# # 01 — Куда Debezium и Iceberg складывают метаданные
#
# Проходим всю цепочку меты руками:
# указатель каталога → metadata.json → manifest-list → manifest → data file.
# Плюс смотрим состояние самого Debezium (offset'ы), которое тоже лежит в Iceberg.

# %%
import json

import fastavro
import s3fs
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
fs = s3fs.S3FileSystem(
    key="minio", secret="minio12345",
    client_kwargs={"endpoint_url": "http://minio:9000"},
)
catalog = load_catalog("lakekeeper", **CATALOG_PROPS)
print("tables in namespace cdc:")
for ident in catalog.list_tables("cdc"):
    print("  ", ".".join(ident))

# %% [markdown]
# ## Дерево объектов в бакете `warehouse`
# Данные (`data/*.parquet`) и мета (`metadata/*`) лежат рядом, под префиксом warehouse'а.

# %%
for path in sorted(fs.find("warehouse"))[:40]:
    print(path)

# %% [markdown]
# ## Слой 1: указатель каталога — какой metadata.json актуален
# Это единственное, что хранит Lakekeeper (в Postgres). Всё остальное — файлы в MinIO.

# %%
tbl = catalog.load_table("cdc.dbz_inventory_customers")
print("metadata_location:", tbl.metadata_location)

# %% [markdown]
# ## Слой 2: metadata.json — снапшоты, схемы, история

# %%
# metadata.json может быть gzip-сжат (спека Iceberg: суффикс .gz.metadata.json) —
# у активно обновляемых CDC-таблиц это обычное дело, поэтому читаем бинарно
# и расжимаем по мере необходимости, а не полагаемся на текстовый режим.
import gzip

meta_path = tbl.metadata_location.replace("s3://", "")
with fs.open(meta_path, "rb") as f:
    raw = f.read()
if meta_path.endswith(".gz.metadata.json") or raw[:2] == b"\x1f\x8b":
    raw = gzip.decompress(raw)
meta = json.loads(raw)
print("format-version:    ", meta["format-version"])
print("current-snapshot-id:", meta["current-snapshot-id"])
print("snapshots:          ", len(meta["snapshots"]))
print("schemas:            ", len(meta["schemas"]))

# %% [markdown]
# ## Слой 3: manifest-list текущего снапшота (avro)

# %%
current = next(
    s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"]
)
print("manifest-list:", current["manifest-list"])
with fs.open(current["manifest-list"].replace("s3://", ""), "rb") as f:
    manifests = list(fastavro.reader(f))
for m in manifests[:5]:
    print("  manifest:", m.get("manifest_path"))

# %% [markdown]
# ## Слой 4: manifest → конкретные parquet-файлы

# %%
with fs.open(manifests[0]["manifest_path"].replace("s3://", ""), "rb") as f:
    entries = list(fastavro.reader(f))
for e in entries[:5]:
    print("  data file:", e["data_file"]["file_path"])

# %% [markdown]
# ## То же самое через inspect API (без ручного парсинга)

# %%
# print(...) вместо голого выражения: в ноутбуке IPython и так покажет repr
# через display-hook, а вот `python 01_explore_metadata.py` без print() не
# выведет ничего — display-hook есть только в интерактивном ядре.
print(tbl.inspect.snapshots().to_pandas().tail())

# %%
print(tbl.inspect.files().to_pandas()[["file_path", "record_count", "file_size_in_bytes"]].head())

# %% [markdown]
# ## Состояние Debezium: offset'ы репликации — тоже Iceberg-таблица

# %%
offset_tables = [t for t in catalog.list_tables("cdc") if "offset" in t[-1]]
print("offset tables:", offset_tables)
print(catalog.load_table(offset_tables[0]).scan().to_arrow().to_pandas())
