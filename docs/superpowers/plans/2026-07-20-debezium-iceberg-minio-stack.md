# Kafka-less CDC Stand (Postgres → Debezium → Iceberg/MinIO) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Docker-compose стенд Postgres → Debezium Server (iceberg sink) → MinIO + Lakekeeper, с Jupyter-ноутбуками для изучения меты, Prometheus/Grafana-метриками, DQ-runner'ом и lineage в Marquez.

**Architecture:** Один compose с профилями `core` / `analysis` / `observability` + always-on `postgres-meta`. CDC-события пишутся upsert'ами в Iceberg-таблицы namespace `cdc` через REST-каталог Lakekeeper; вся мета (данные, metadata.json, offset'ы Debezium) — в бакете MinIO. DQ-проверки — Python-цикл, экспорт в Prometheus, OpenLineage-события в Marquez.

**Tech Stack:** Docker Compose, Debezium Server + memiiso iceberg sink, Lakekeeper, MinIO, PyIceberg, DuckDB, Jupyter (jupytext percent-скрипты), Prometheus, Grafana, Marquez, openlineage-python, pytest.

**Spec:** `docs/superpowers/specs/2026-07-20-debezium-iceberg-minio-stack-design.md`

## Global Constraints

- **Образы (пины обязательны):**
  - `ghcr.io/memiiso/debezium-server-iceberg:1.0.0.Final` — НЕ менять на `1.1.0.Final`/`latest`: их манифесты в ghcr.io сейчас битые (пул падает с "no matching manifest"). Образ amd64-only → сервису обязателен `platform: linux/amd64`.
  - `quay.io/lakekeeper/catalog:v0.13.1`, `minio/minio:RELEASE.2025-07-23T15-54-02Z`, `postgres:16-alpine`, `quay.io/debezium/example-postgres:3.6`, `curlimages/curl:latest`, `prom/prometheus:v3.5.0`, `grafana/grafana:12.0.2`, `marquezproject/marquez:0.51.1`, `marquezproject/marquez-web:0.51.1`, база `python:3.12-slim`, `quay.io/jupyter/minimal-notebook:latest`. Если какой-то пин не пуллится — взять ближайший существующий тег той же мажорной версии и зафиксировать его в компоузе.
- **Python-пакеты:** `pyiceberg[pyarrow,s3fs]==0.11.*`, `duckdb==1.5.*`, `psycopg[binary]==3.2.*`, `prometheus-client==0.22.*`, `openlineage-python==1.51.*`, `pytest==8.*`, `requests==2.32.*`, `fastavro`, `jupytext` (только jupyter).
- **Согласованные значения** (используются в нескольких файлах, менять только синхронно):
  - MinIO: user `minio`, password `minio12345`, бакет `warehouse`, регион `local-01`. Захардкожены в `lakekeeper/create-warehouse.json` и `debezium/application.properties`; в compose — через `.env` с теми же дефолтами.
  - Lakekeeper: warehouse `lakehouse`, REST endpoint `http://lakekeeper:8181/catalog`.
  - Iceberg: namespace `cdc`, `topic.prefix=dbz` → таблицы `cdc.dbz_inventory_<table>`; offset-таблица `cdc.debezium_offsets`.
  - postgres-meta: user/pass/db `lakekeeper`; вторая БД `marquez` (user/pass/db `marquez` — захардкожено в образе Marquez).
  - Хост-порты: MinIO 9000/9001, Lakekeeper 8181, Debezium 8080, postgres-source 5433, Jupyter 8888, Prometheus 9090, Grafana 3000, Marquez API 5002 (хост-маппинг; внутри сети — `marquez:5000`, хостовой 5000 на macOS занят AirPlay Receiver), Marquez web 3001, dq-runner 8000.
- **Коммиты:** Conventional Commits, subject ≤50 символов, императив, без тела если "почему" очевидно. НИКОГДА не добавлять `Co-Authored-By: Claude` / "Generated with Claude Code" / любую AI-атрибуцию.
- **Read-path правило (выяснено при реализации, одобрено пользователем):** PyIceberg ≤0.11 НЕ читает таблицы с equality-delete файлами (их пишет upsert-sink при каждом update/delete) — `tbl.scan()` падает с `ValueError`. Данные Iceberg-таблиц читаем ТОЛЬКО через DuckDB (модуль `dq/iceberg_reader.py` в сервисах и тестах; inline ATTACH в ноутбуках). PyIceberg используется для каталога/метаданных (`list_tables`, `current_snapshot`, `inspect`, `metadata_location`) и для offset-таблицы (append-only, deletes нет — проверено).
- **Makefile** использует табы (не пробелы) в рецептах.
- Все команды выполняются из корня репо `/Users/volojaninroman/Projects/KB/debezium_stream`.
- Одноразовые init-контейнеры (`minio-init`, `lakekeeper-migrate`, `lakekeeper-bootstrap`, `lakekeeper-init-warehouse`) имеют `restart: "no"` — поэтому НЕ использовать `docker compose up --wait` (он ломается на exited-сервисах).

---

### Task 1: Скаффолдинг репо

**Files:**
- Create: `.gitignore`, `.env.example`, `Makefile`, `README.md`

**Interfaces:**
- Produces: make-таргеты `env`, `up-core`, `up-analysis`, `up-obs`, `up-all`, `ps`, `logs-debezium`, `verify`, `verify-unit`, `down`, `clean` — все последующие задачи запускают стенд только через них.

- [ ] **Step 1: Создать `.gitignore`**

```gitignore
.env
.ipynb_checkpoints/
__pycache__/
*.pyc
.pytest_cache/
```

- [ ] **Step 2: Создать `.env.example`**

```bash
# MinIO (менять синхронно с lakekeeper/create-warehouse.json и debezium/application.properties)
MINIO_ROOT_USER=minio
MINIO_ROOT_PASSWORD=minio12345
# Служебный Postgres (Lakekeeper + Marquez)
META_PG_USER=lakekeeper
META_PG_PASSWORD=lakekeeper
# Источник CDC
SOURCE_PG_USER=postgres
SOURCE_PG_PASSWORD=postgres
# Генератор изменений
DATAGEN_INTERVAL_SECONDS=2
# DQ-runner
DQ_INTERVAL_SECONDS=30
DQ_ROWCOUNT_TOLERANCE=25
DQ_FRESHNESS_MAX_SECONDS=120
```

- [ ] **Step 3: Создать `Makefile`** (рецепты — с табами!)

```makefile
COMPOSE = docker compose
PROFILES_ALL = --profile core --profile analysis --profile observability

.PHONY: env up-core up-analysis up-obs up-all ps logs-debezium verify verify-unit down clean

env:
	@test -f .env || cp .env.example .env

up-core: env
	$(COMPOSE) --profile core up -d --build

up-analysis: env
	$(COMPOSE) --profile core --profile analysis up -d --build

up-obs: env
	$(COMPOSE) --profile core --profile observability up -d --build

up-all: env
	$(COMPOSE) $(PROFILES_ALL) up -d --build

ps:
	$(COMPOSE) $(PROFILES_ALL) ps

logs-debezium:
	$(COMPOSE) logs -f debezium

verify: env
	$(COMPOSE) run --build --rm verify

verify-unit: env
	$(COMPOSE) run --build --rm verify pytest -q tests/test_checks_unit.py

down:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down

clean:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down -v
```

- [ ] **Step 4: Создать `README.md`-заглушку**

```markdown
# debezium_stream

Kafka-less CDC-стенд: Postgres → Debezium Server → Iceberg на MinIO (Lakekeeper REST-каталог).

Спека: `docs/superpowers/specs/2026-07-20-debezium-iceberg-minio-stack-design.md`.
Полный walkthrough появится по мере реализации плана.

## Быстрый старт

    make up-core     # ядро пайплайна
    make verify      # smoke-проверка
```

- [ ] **Step 5: Проверить Makefile**

Run: `make env && make -n up-core`
Expected: создан `.env`; напечатано `docker compose --profile core up -d --build` (ошибок "missing separator" нет — табы на месте).

- [ ] **Step 6: Commit**

```bash
git add .gitignore .env.example Makefile README.md
git commit -m "chore: scaffold stand skeleton"
```

---

### Task 2: Слой хранения — postgres-meta, MinIO, бакет

**Files:**
- Create: `docker-compose.yaml`, `postgres-meta/init/01-marquez.sql`

**Interfaces:**
- Produces: compose-проект `debezium-stream` с default-сетью; сервисы `postgres-meta` (always-on, БД `lakekeeper` + `marquez`), `minio` (healthy на :9000), one-shot `minio-init` (бакет `warehouse`). Все последующие сервисы добавляются в этот же файл.

- [ ] **Step 1: Создать `postgres-meta/init/01-marquez.sql`**

```sql
CREATE ROLE marquez LOGIN PASSWORD 'marquez';
CREATE DATABASE marquez OWNER marquez;
```

- [ ] **Step 2: Создать `docker-compose.yaml`**

```yaml
name: debezium-stream

volumes:
  minio-data:
  meta-pg-data:
  source-pg-data:

services:
  postgres-meta:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: ${META_PG_USER:-lakekeeper}
      POSTGRES_PASSWORD: ${META_PG_PASSWORD:-lakekeeper}
      POSTGRES_DB: lakekeeper
    volumes:
      - meta-pg-data:/var/lib/postgresql/data
      - ./postgres-meta/init:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $${POSTGRES_USER} -d lakekeeper"]
      interval: 5s
      timeout: 5s
      retries: 10

  minio:
    image: minio/minio:RELEASE.2025-07-23T15-54-02Z
    profiles: [core]
    command: ["server", "--console-address", ":9001", "/data"]
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER:-minio}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD:-minio12345}
    volumes:
      - minio-data:/data
    ports:
      - "9000:9000"
      - "9001:9001"
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 5s
      timeout: 10s
      retries: 10
      start_period: 15s

  minio-init:
    image: minio/minio:RELEASE.2025-07-23T15-54-02Z
    profiles: [core]
    depends_on:
      minio:
        condition: service_healthy
    restart: "no"
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER:-minio}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD:-minio12345}
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set local http://minio:9000 $${MINIO_ROOT_USER} $${MINIO_ROOT_PASSWORD} &&
      /usr/bin/mc mb --ignore-existing local/warehouse
      "
```

- [ ] **Step 3: Поднять и проверить**

Run: `make up-core && sleep 20 && docker compose ps -a`
Expected: `postgres-meta` и `minio` в состоянии `Up (healthy)`, `minio-init` — `Exited (0)`.

Run: `docker compose exec -T postgres-meta psql -U lakekeeper -Atc "SELECT datname FROM pg_database WHERE datname='marquez'"`
Expected: `marquez`

Run: `docker compose run --rm --entrypoint /bin/sh minio-init -c "/usr/bin/mc alias set local http://minio:9000 minio minio12345 && /usr/bin/mc ls local/"`
Expected: строка с `warehouse/`.

- [ ] **Step 4: Commit**

```bash
git add docker-compose.yaml postgres-meta/
git commit -m "feat: add minio and meta postgres layer"
```

---

### Task 3: Lakekeeper REST-каталог

**Files:**
- Create: `lakekeeper/create-warehouse.json`
- Modify: `docker-compose.yaml` (добавить 4 сервиса)

**Interfaces:**
- Consumes: `postgres-meta` healthy, бакет `warehouse` из Task 2.
- Produces: REST-каталог `http://lakekeeper:8181/catalog` (host: `http://localhost:8181`), warehouse `lakehouse`, UI на `http://localhost:8181/ui/`, Prometheus-метрики на `lakekeeper:9000` (только внутри сети). One-shot `lakekeeper-init-warehouse` — маркер готовности каталога для `depends_on`.

- [ ] **Step 1: Создать `lakekeeper/create-warehouse.json`**

Креды и регион должны совпадать с Global Constraints (`minio`/`minio12345`/`local-01`).

```json
{
  "warehouse-name": "lakehouse",
  "project-id": "00000000-0000-0000-0000-000000000000",
  "storage-profile": {
    "type": "s3",
    "bucket": "warehouse",
    "key-prefix": "lakehouse",
    "endpoint": "http://minio:9000",
    "region": "local-01",
    "path-style-access": true,
    "flavor": "s3-compat",
    "sts-enabled": true
  },
  "storage-credential": {
    "type": "s3",
    "credential-type": "access-key",
    "access-key-id": "minio",
    "secret-access-key": "minio12345"
  }
}
```

- [ ] **Step 2: Добавить сервисы в `docker-compose.yaml`** (в конец блока `services:`)

```yaml
  lakekeeper-migrate:
    image: quay.io/lakekeeper/catalog:v0.13.1
    profiles: [core]
    restart: "no"
    command: ["migrate"]
    environment:
      LAKEKEEPER__PG_ENCRYPTION_KEY: insecure-dev-only-key
      LAKEKEEPER__PG_DATABASE_URL_READ: postgresql://${META_PG_USER:-lakekeeper}:${META_PG_PASSWORD:-lakekeeper}@postgres-meta:5432/lakekeeper
      LAKEKEEPER__PG_DATABASE_URL_WRITE: postgresql://${META_PG_USER:-lakekeeper}:${META_PG_PASSWORD:-lakekeeper}@postgres-meta:5432/lakekeeper
    depends_on:
      postgres-meta:
        condition: service_healthy

  lakekeeper:
    image: quay.io/lakekeeper/catalog:v0.13.1
    profiles: [core]
    command: ["serve"]
    environment:
      LAKEKEEPER__PG_ENCRYPTION_KEY: insecure-dev-only-key
      LAKEKEEPER__PG_DATABASE_URL_READ: postgresql://${META_PG_USER:-lakekeeper}:${META_PG_PASSWORD:-lakekeeper}@postgres-meta:5432/lakekeeper
      LAKEKEEPER__PG_DATABASE_URL_WRITE: postgresql://${META_PG_USER:-lakekeeper}:${META_PG_PASSWORD:-lakekeeper}@postgres-meta:5432/lakekeeper
    ports:
      - "8181:8181"
    healthcheck:
      test: ["CMD", "/home/nonroot/lakekeeper", "healthcheck"]
      interval: 3s
      timeout: 10s
      retries: 10
      start_period: 5s
    depends_on:
      lakekeeper-migrate:
        condition: service_completed_successfully
      minio-init:
        condition: service_completed_successfully
    restart: unless-stopped

  lakekeeper-bootstrap:
    image: curlimages/curl:latest
    profiles: [core]
    restart: "no"
    depends_on:
      lakekeeper:
        condition: service_healthy
    command:
      - -s
      - -X
      - POST
      - http://lakekeeper:8181/management/v1/bootstrap
      - -H
      - "Content-Type: application/json"
      - --data
      - '{"accept-terms-of-use": true}'

  lakekeeper-init-warehouse:
    image: curlimages/curl:latest
    profiles: [core]
    restart: "no"
    depends_on:
      lakekeeper-bootstrap:
        condition: service_completed_successfully
    volumes:
      - ./lakekeeper/create-warehouse.json:/home/curl_user/create-warehouse.json:ro
    command:
      - -s
      - -X
      - POST
      - http://lakekeeper:8181/management/v1/warehouse
      - -H
      - "Content-Type: application/json"
      - --data
      - "@create-warehouse.json"
```

Примечание: оба curl-сервиса намеренно без `-f` — повторный запуск (после `make down && make up-core`) вернёт 4xx "already bootstrapped/exists", curl выйдет с кодом 0, и цепочка `depends_on: service_completed_successfully` не заблокируется. Реальные проблемы каталога ловит `make verify`.

- [ ] **Step 3: Поднять и проверить**

Run: `make up-core && sleep 30 && docker compose ps -a`
Expected: `lakekeeper` — `Up (healthy)`; `lakekeeper-migrate`, `lakekeeper-bootstrap`, `lakekeeper-init-warehouse` — `Exited (0)`.

Run: `curl -s "http://localhost:8181/catalog/v1/config?warehouse=lakehouse" | head -c 300`
Expected: HTTP 200, JSON с `"overrides"`/`"defaults"` (в defaults виден prefix warehouse-id).

Run: перезапустить one-shot'ы повторно `docker compose --profile core up -d` — ошибок нет, exit 0 (идемпотентность).

- [ ] **Step 4: Commit**

```bash
git add lakekeeper/ docker-compose.yaml
git commit -m "feat: add lakekeeper rest catalog"
```

---

### Task 4: Источник CDC и генератор изменений

**Files:**
- Create: `datagen/Dockerfile`, `datagen/gen.py`
- Modify: `docker-compose.yaml` (сервисы `postgres-source`, `datagen`)

**Interfaces:**
- Produces: `postgres-source` (схема `inventory`: customers, products, orders, products_on_hand; host-порт 5433); `datagen` — непрерывные insert/update/delete. Контракт генератора: заказы создаются только для покупателей 1001–1004, удаляются только customers с id>1004, не участвующие в orders (FK-безопасно). `gen.py --once` выполняет ровно одну операцию и выходит (для тестов).

- [ ] **Step 1: Создать `datagen/gen.py`**

```python
"""Continuous CRUD traffic for the inventory schema."""
import os
import random
import string
import sys
import time

import psycopg

DSN = os.environ.get(
    "DATAGEN_DSN", "postgresql://postgres:postgres@postgres-source:5432/postgres"
)
INTERVAL = float(os.environ.get("DATAGEN_INTERVAL_SECONDS", "2"))


def rand_str(n=8):
    return "".join(random.choices(string.ascii_lowercase, k=n))


def insert_customer(cur):
    cur.execute(
        "INSERT INTO inventory.customers (first_name, last_name, email) VALUES (%s, %s, %s)",
        (rand_str().title(), rand_str().title(), f"{rand_str(12)}@example.com"),
    )


def update_customer(cur):
    cur.execute(
        "UPDATE inventory.customers SET email = %s WHERE id = "
        "(SELECT id FROM inventory.customers ORDER BY random() LIMIT 1)",
        (f"{rand_str(12)}@example.com",),
    )


def delete_customer(cur):
    # only generated customers never referenced by orders — keeps FK intact
    cur.execute(
        "DELETE FROM inventory.customers WHERE id = ("
        " SELECT id FROM inventory.customers"
        " WHERE id > 1004 AND id NOT IN (SELECT purchaser FROM inventory.orders)"
        " ORDER BY random() LIMIT 1)"
    )


def insert_order(cur):
    cur.execute(
        "INSERT INTO inventory.orders (order_date, purchaser, quantity, product_id) "
        "VALUES (CURRENT_DATE, %s, %s, %s)",
        (random.randint(1001, 1004), random.randint(1, 5), random.randint(101, 109)),
    )


def update_product(cur):
    # keeps the products table's iceberg snapshots advancing so its
    # freshness DQ check stays meaningful
    cur.execute(
        "UPDATE inventory.products SET weight = round((random() * 10 + 0.1)::numeric, 2) "
        "WHERE id = %s",
        (random.randint(101, 109),),
    )


def update_stock(cur):
    cur.execute(
        "UPDATE inventory.products_on_hand SET quantity = %s WHERE product_id = %s",
        (random.randint(0, 100), random.randint(101, 109)),
    )


OPS = [
    (insert_customer, 4),
    (update_customer, 3),
    (delete_customer, 1),
    (insert_order, 1),
    (update_stock, 1),
    (update_product, 1),
]
POOL = [op for op, weight in OPS for _ in range(weight)]


def main():
    once = "--once" in sys.argv
    while True:
        try:
            with psycopg.connect(DSN) as conn:
                while True:
                    with conn.cursor() as cur:
                        random.choice(POOL)(cur)
                    conn.commit()
                    if once:
                        return
                    time.sleep(INTERVAL)
        except psycopg.OperationalError as exc:
            print(f"db unavailable, retrying in 5s: {exc}", flush=True)
            if once:
                raise
            time.sleep(5)


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Создать `datagen/Dockerfile`**

```dockerfile
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]==3.2.*"
COPY gen.py .
ENV PYTHONUNBUFFERED=1
CMD ["python", "gen.py"]
```

- [ ] **Step 3: Добавить сервисы в `docker-compose.yaml`**

```yaml
  postgres-source:
    image: quay.io/debezium/example-postgres:3.6
    profiles: [core]
    environment:
      POSTGRES_USER: ${SOURCE_PG_USER:-postgres}
      POSTGRES_PASSWORD: ${SOURCE_PG_PASSWORD:-postgres}
    volumes:
      # pg18-образ держит PGDATA в /var/lib/postgresql/<major>/docker —
      # монтируем родительский каталог, иначе данные окажутся вне volume
      - source-pg-data:/var/lib/postgresql
    ports:
      - "5433:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $${POSTGRES_USER}"]
      interval: 5s
      timeout: 5s
      retries: 10

  datagen:
    build: ./datagen
    profiles: [core]
    environment:
      DATAGEN_DSN: postgresql://${SOURCE_PG_USER:-postgres}:${SOURCE_PG_PASSWORD:-postgres}@postgres-source:5432/postgres
      DATAGEN_INTERVAL_SECONDS: ${DATAGEN_INTERVAL_SECONDS:-2}
    depends_on:
      postgres-source:
        condition: service_healthy
    restart: unless-stopped
```

- [ ] **Step 4: Поднять и проверить генерацию**

Run: `make up-core && sleep 25`
Run: `docker compose exec -T postgres-source psql -U postgres -Atc "SELECT count(*) FROM inventory.customers"` — запомнить число, подождать 10 секунд, повторить.
Expected: второе число отличается от первого (генератор пишет).

Run: `docker compose exec -T postgres-source psql -U postgres -Atc "SELECT count(*) FROM inventory.orders WHERE purchaser NOT BETWEEN 1001 AND 1004"`
Expected: `0` (контракт FK-безопасности соблюдён).

- [ ] **Step 5: Commit**

```bash
git add datagen/ docker-compose.yaml
git commit -m "feat: add source db and datagen"
```

---

### Task 5: Debezium Server → Iceberg

**Files:**
- Create: `debezium/application.properties`
- Modify: `docker-compose.yaml` (сервис `debezium`)

**Interfaces:**
- Consumes: `postgres-source` healthy, `lakekeeper-init-warehouse` completed (Task 3/4).
- Produces: Iceberg-таблицы `cdc.dbz_inventory_customers|products|orders|products_on_hand` (upsert, keep-deletes → колонки `__op`, `__deleted`, `__source_ts_ms`), offset-таблица `cdc.debezium_offsets`. Метрики: `debezium:8080/q/metrics` (JVM) и `debezium:9404` (JMX-экспортёр, `debezium_metrics_*`).

- [ ] **Step 1: Создать `debezium/application.properties`**

```properties
# ---- sink: iceberg via lakekeeper rest catalog ----
debezium.sink.type=iceberg
debezium.sink.iceberg.upsert=true
debezium.sink.iceberg.upsert-keep-deletes=true
debezium.sink.iceberg.write.format.default=parquet
debezium.sink.iceberg.type=rest
debezium.sink.iceberg.uri=http://lakekeeper:8181/catalog
debezium.sink.iceberg.warehouse=lakehouse
debezium.sink.iceberg.table-namespace=cdc
debezium.sink.iceberg.catalog-name=lakekeeper
debezium.sink.iceberg.io-impl=org.apache.iceberg.io.ResolvingFileIO
debezium.sink.iceberg.s3.endpoint=http://minio:9000
debezium.sink.iceberg.s3.path-style-access=true
debezium.sink.iceberg.s3.access-key-id=minio
debezium.sink.iceberg.s3.secret-access-key=minio12345
debezium.sink.iceberg.client.region=local-01

# ---- source: postgres ----
debezium.source.connector.class=io.debezium.connector.postgresql.PostgresConnector
debezium.source.database.hostname=postgres-source
debezium.source.database.port=5432
debezium.source.database.user=postgres
debezium.source.database.password=postgres
debezium.source.database.dbname=postgres
debezium.source.topic.prefix=dbz
debezium.source.schema.include.list=inventory
debezium.source.table.include.list=inventory.customers,inventory.products,inventory.products_on_hand,inventory.orders
debezium.source.offset.flush.interval.ms=0

# ---- debezium state -> iceberg (изучаем и его тоже) ----
debezium.source.offset.storage=io.debezium.server.iceberg.offset.IcebergOffsetBackingStore
debezium.source.offset.storage.iceberg.table-name=debezium_offsets

# ---- event format (schemas обязательны для авто-создания таблиц) ----
debezium.format.value=connect
debezium.format.key=connect
debezium.format.value.schemas.enable=true
debezium.format.key.schemas.enable=true

# ---- flattening ----
debezium.transforms=unwrap
debezium.transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
# source.ts_ns обязателен: upsert-дедупликация сортирует по __source_ts_ns
debezium.transforms.unwrap.add.fields=op,table,source.ts_ms,source.ts_ns,db
debezium.transforms.unwrap.delete.tombstone.handling.mode=rewrite
debezium.transforms.unwrap.drop.tombstones=true

# ---- logging ----
quarkus.log.console.json=false
quarkus.log.category."org.apache.hadoop".level=WARN
quarkus.log.category."org.apache.iceberg".level=WARN
```

- [ ] **Step 2: Добавить сервис в `docker-compose.yaml`**

```yaml
  debezium:
    image: ghcr.io/memiiso/debezium-server-iceberg:1.0.0.Final
    platform: linux/amd64
    profiles: [core]
    environment:
      AWS_REGION: local-01
      JMX_EXPORTER_PORT: "9404"
    volumes:
      - ./debezium/application.properties:/debezium/config/application.properties:ro
    ports:
      - "8080:8080"
    depends_on:
      postgres-source:
        condition: service_healthy
      lakekeeper-init-warehouse:
        condition: service_completed_successfully
    restart: unless-stopped
```

- [ ] **Step 3: Поднять и проверить репликацию**

Run: `make up-core && sleep 60 && docker compose logs debezium | grep -Ei "committed|events to table" | tail -5`
Expected: строки вида `Committed N events to table ... cdc.dbz_inventory_...`. (Первый старт amd64-образа на Apple Silicon медленный — эмуляция; дать до 2 минут.)

Run: `curl -s http://localhost:8080/q/metrics | head -5`
Expected: Prometheus-формат (`# HELP ...`).

Run: `docker compose run --rm lakekeeper-bootstrap -s http://debezium:9404/metrics | grep -c debezium_metrics_` (образ `curlimages/curl`, entrypoint `curl`; аргументы заменяют command сервиса)
Expected: число > 0 (JMX-экспортёр отдаёт `debezium_metrics_*`).

Run: `docker compose run --rm --entrypoint /bin/sh minio-init -c "/usr/bin/mc alias set local http://minio:9000 minio minio12345 && /usr/bin/mc ls -r local/warehouse/ | head -20"`
Expected: объекты `.../metadata/*.metadata.json`, `.../data/*.parquet` под префиксом warehouse.

- [ ] **Step 4: Commit**

```bash
git add debezium/ docker-compose.yaml
git commit -m "feat: add debezium iceberg pipeline"
```

---

### Task 6: Verify-harness (образ dq + smoke-тесты ядра)

**Files:**
- Create: `dq/Dockerfile`, `dq/requirements.txt`, `dq/__init__.py` (пустой), `dq/iceberg_reader.py`, `tests/conftest.py`, `tests/test_core.py`
- Modify: `docker-compose.yaml` (сервис `verify`)

**Interfaces:**
- Produces: образ `dq` (все python-зависимости, `PYTHONPATH=/app`); сервис `verify` (profile `verify`, команда `pytest -q tests`); фикстуры `catalog` (pyiceberg REST, только метаданные) и `pg` (psycopg), функция `wait_until(fn, timeout, desc)` из `tests/conftest.py`; модуль `iceberg_reader` с `scan_table(ident) -> pyarrow.Table`, `live_count(ident) -> int`, `count_where(ident, predicate) -> int` (DuckDB-чтение, свежее подключение на каждый вызов — поллящие вызыватели должны видеть новые снапшоты); make-таргет `verify` работает end-to-end. Env-переменные контракта: `DQ_PG_DSN`, `DQ_ICEBERG_URI`, `DQ_ICEBERG_WAREHOUSE`, `DQ_ICEBERG_NAMESPACE`, `DQ_TOPIC_PREFIX`, `DQ_S3_ENDPOINT`, `DQ_S3_KEY`, `DQ_S3_SECRET`, `DQ_S3_REGION`, `DQ_TABLES`, `DQ_ROWCOUNT_TOLERANCE`.

- [ ] **Step 1: Создать `dq/requirements.txt`**

```
pyiceberg[pyarrow,s3fs]==0.11.*
duckdb==1.5.*
psycopg[binary]==3.2.*
prometheus-client==0.22.*
openlineage-python==1.51.*
pytest==8.*
requests==2.32.*
```

- [ ] **Step 2: Создать `dq/Dockerfile`**

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["python", "runner.py"]
```

Примечание: `runner.py` появится в Task 8; до этого образ используется только сервисом `verify` с командой pytest, поэтому отсутствие `runner.py` не мешает. Чтобы `COPY *.py` не падал на пустом каталоге, создать в этом же шаге пустой файл `dq/__init__.py`.

- [ ] **Step 2b: Создать `dq/iceberg_reader.py`** (DuckDB read-path, см. Global Constraints)

```python
"""Reads of Iceberg data go through DuckDB: PyIceberg (<=0.11) cannot read
tables with equality-delete files, which the upsert sink writes on every
update/delete. PyIceberg remains in use for catalog/metadata operations."""
import os

import duckdb
import pyarrow as pa

_INSTALLED = False


def _fresh_connection() -> duckdb.DuckDBPyConnection:
    """New connection per read: an attached catalog caches table metadata,
    and polling callers must see fresh snapshots."""
    global _INSTALLED
    con = duckdb.connect()
    if not _INSTALLED:
        con.execute("INSTALL iceberg; INSTALL httpfs;")
        _INSTALLED = True
    con.execute("LOAD iceberg; LOAD httpfs;")
    endpoint = os.environ["DQ_S3_ENDPOINT"].split("://", 1)[-1]
    con.execute(
        f"""
        CREATE OR REPLACE SECRET minio_secret (
            TYPE s3, PROVIDER config,
            KEY_ID '{os.environ["DQ_S3_KEY"]}',
            SECRET '{os.environ["DQ_S3_SECRET"]}',
            REGION '{os.environ.get("DQ_S3_REGION", "local-01")}',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path', USE_SSL false
        );
        """
    )
    con.execute(
        f"""
        ATTACH '{os.environ["DQ_ICEBERG_WAREHOUSE"]}' AS lake (
            TYPE iceberg,
            ENDPOINT '{os.environ["DQ_ICEBERG_URI"]}',
            AUTHORIZATION_TYPE 'none',
            ACCESS_DELEGATION_MODE 'none'
        );
        """
    )
    return con


def _one_value(sql: str):
    con = _fresh_connection()
    try:
        return con.execute(sql).fetchone()[0]
    finally:
        con.close()


def scan_table(ident: str) -> pa.Table:
    """Full table read (e.g. 'cdc.dbz_inventory_customers') as pyarrow.
    duckdb 1.5: execute().arrow() returns a RecordBatchReader — read_all()
    materializes it into a Table before the connection closes."""
    con = _fresh_connection()
    try:
        return con.execute(f"SELECT * FROM lake.{ident}").arrow().read_all()
    finally:
        con.close()


def live_count(ident: str) -> int:
    """Row count excluding soft-deleted rows."""
    return _one_value(
        f"SELECT count(*) FROM lake.{ident} "
        "WHERE COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'"
    )


def count_where(ident: str, predicate: str) -> int:
    return _one_value(f"SELECT count(*) FROM lake.{ident} WHERE {predicate}")
```

- [ ] **Step 3: Создать `tests/conftest.py`**

```python
import os
import time

import psycopg
import pytest
from pyiceberg.catalog import load_catalog


def wait_until(fn, timeout=120, interval=3, desc=""):
    deadline = time.time() + timeout
    last_exc = None
    while time.time() < deadline:
        try:
            if fn():
                return
        except Exception as exc:  # noqa: BLE001 - poll until deadline
            last_exc = exc
        time.sleep(interval)
    raise AssertionError(f"timeout waiting for: {desc}; last error: {last_exc}")


@pytest.fixture(scope="session")
def catalog():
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


@pytest.fixture(scope="session")
def pg():
    conn = psycopg.connect(os.environ["DQ_PG_DSN"])
    yield conn
    conn.close()
```

- [ ] **Step 4: Создать `tests/test_core.py`**

```python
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
TOL = int(os.environ.get("DQ_ROWCOUNT_TOLERANCE", "25"))
NS = os.environ.get("DQ_ICEBERG_NAMESPACE", "cdc")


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

    wait_until(appeared, timeout=120, desc="insert visible in iceberg")
```

- [ ] **Step 5: Добавить сервис `verify` в `docker-compose.yaml`**

```yaml
  verify:
    build: ./dq
    profiles: [verify]
    command: ["pytest", "-q", "tests"]
    volumes:
      - ./tests:/app/tests:ro
    environment:
      DQ_PG_DSN: postgresql://${SOURCE_PG_USER:-postgres}:${SOURCE_PG_PASSWORD:-postgres}@postgres-source:5432/postgres
      DQ_ICEBERG_URI: http://lakekeeper:8181/catalog
      DQ_ICEBERG_WAREHOUSE: lakehouse
      DQ_ICEBERG_NAMESPACE: cdc
      DQ_TOPIC_PREFIX: dbz
      DQ_S3_ENDPOINT: http://minio:9000
      DQ_S3_KEY: ${MINIO_ROOT_USER:-minio}
      DQ_S3_SECRET: ${MINIO_ROOT_PASSWORD:-minio12345}
      DQ_S3_REGION: local-01
      DQ_TABLES: inventory.customers,inventory.products,inventory.products_on_hand,inventory.orders
      DQ_ROWCOUNT_TOLERANCE: ${DQ_ROWCOUNT_TOLERANCE:-25}
```

- [ ] **Step 6: Прогнать smoke-тесты ядра**

Run: `docker compose run --build --rm verify pytest -q tests/test_core.py`
Expected: `5 passed` (может занять до 5 минут на первом снапшоте).

- [ ] **Step 7: Commit**

```bash
git add dq/ tests/ docker-compose.yaml
git commit -m "test: add stack verify harness"
```

---

### Task 7: Библиотека DQ-проверок (TDD)

**Files:**
- Create: `dq/checks.py`, `tests/test_checks_unit.py`

**Interfaces:**
- Produces (используется Task 8 и `tests/test_core.py`):
  - `rowcount_check(source_count: int, target_count: int, tolerance: int) -> RowcountResult` (поля `source, target, diff, ok`)
  - `live_rows(table: pyarrow.Table) -> pyarrow.Table` — отфильтровывает soft-delete (`__deleted` == 'true' в любом типе)
  - `duplicate_pk_rows(table: pyarrow.Table, pk: str = "id") -> int` — число «лишних» строк, делящих pk
  - `null_rate(table: pyarrow.Table, column: str) -> float` — доля NULL, 0.0 для пустой таблицы/отсутствующей колонки
  - `freshness_seconds(last_snapshot_ts_ms: float, now_ms: float) -> float`

- [ ] **Step 1: Написать падающие unit-тесты `tests/test_checks_unit.py`**

```python
import pyarrow as pa

import checks


def test_rowcount_within_tolerance():
    res = checks.rowcount_check(100, 95, tolerance=10)
    assert res.ok
    assert res.diff == 5


def test_rowcount_exceeds_tolerance():
    assert not checks.rowcount_check(100, 50, tolerance=10).ok


def test_live_rows_filters_soft_deletes():
    t = pa.table({"id": [1, 2, 3], "__deleted": ["false", "true", None]})
    assert checks.live_rows(t).num_rows == 2


def test_live_rows_without_column_is_passthrough():
    t = pa.table({"id": [1, 2]})
    assert checks.live_rows(t).num_rows == 2


def test_duplicate_pk_rows():
    t = pa.table({"id": [1, 1, 2, 3, 3, 3]})
    assert checks.duplicate_pk_rows(t) == 3


def test_duplicate_pk_rows_empty_table():
    t = pa.table({"id": pa.array([], type=pa.int64())})
    assert checks.duplicate_pk_rows(t) == 0


def test_null_rate():
    t = pa.table({"email": ["a", None, "b", None]})
    assert checks.null_rate(t, "email") == 0.5


def test_null_rate_missing_column():
    assert checks.null_rate(pa.table({"id": [1]}), "email") == 0.0


def test_freshness_seconds():
    assert checks.freshness_seconds(1_000, 61_000) == 60.0
```

- [ ] **Step 2: Убедиться, что тесты падают**

Run: `make verify-unit`
Expected: FAIL / ERROR — `ModuleNotFoundError: No module named 'checks'`.

- [ ] **Step 3: Реализовать `dq/checks.py`**

```python
"""Pure DQ check functions over pyarrow tables (SQL via DuckDB)."""
from dataclasses import dataclass

import duckdb
import pyarrow as pa


@dataclass
class RowcountResult:
    source: int
    target: int
    diff: int
    ok: bool


def rowcount_check(source_count: int, target_count: int, tolerance: int) -> RowcountResult:
    diff = abs(source_count - target_count)
    return RowcountResult(source_count, target_count, diff, diff <= tolerance)


def _query(table: pa.Table, sql: str):
    con = duckdb.connect()
    con.register("t", table)
    return con.execute(sql)


def live_rows(table: pa.Table) -> pa.Table:
    if "__deleted" not in table.column_names:
        return table
    return _query(
        table,
        "SELECT * FROM t WHERE COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'",
    ).arrow().read_all()


def duplicate_pk_rows(table: pa.Table, pk: str = "id") -> int:
    if table.num_rows == 0:
        return 0
    value = _query(
        table,
        f'SELECT COALESCE(SUM(c - 1), 0) FROM '
        f'(SELECT COUNT(*) AS c FROM t GROUP BY "{pk}" HAVING COUNT(*) > 1)',
    ).fetchone()[0]
    return int(value or 0)


def null_rate(table: pa.Table, column: str) -> float:
    if table.num_rows == 0 or column not in table.column_names:
        return 0.0
    return float(
        _query(
            table,
            f'SELECT COUNT(*) FILTER (WHERE "{column}" IS NULL) '
            f"/ CAST(COUNT(*) AS DOUBLE) FROM t",
        ).fetchone()[0]
    )


def freshness_seconds(last_snapshot_ts_ms: float, now_ms: float) -> float:
    return max(0.0, (now_ms - last_snapshot_ts_ms) / 1000.0)
```

- [ ] **Step 4: Убедиться, что unit-тесты проходят**

Run: `make verify-unit`
Expected: `9 passed`.

- [ ] **Step 5: Полный `make verify` проходит**

Run: `make verify`
Expected: все тесты `test_core.py` + `test_checks_unit.py` — passed (обзервабилити-тестов ещё нет).

- [ ] **Step 6: Commit**

```bash
git add dq/checks.py tests/test_checks_unit.py
git commit -m "feat: add dq check functions"
```

---

### Task 8: Сервис dq-runner (метрики Prometheus)

**Files:**
- Create: `dq/runner.py`
- Modify: `docker-compose.yaml` (сервис `dq-runner`)

**Interfaces:**
- Consumes: `checks` из Task 7; env-контракт из Task 6 + `DQ_INTERVAL_SECONDS`, `DQ_FRESHNESS_MAX_SECONDS`, `DQ_NULL_CHECKS` (формат `pg_table:column,...`).
- Produces: HTTP `dq-runner:8000/metrics` с гейджами `dq_check_ok{table,check}` (check ∈ rowcount|freshness|duplicates|nulls), `dq_rowcount_source{table}`, `dq_rowcount_iceberg{table}`, `dq_rowcount_diff{table}`, `dq_freshness_seconds{table}`, `dq_duplicate_pk_rows{table}`, `dq_null_rate{table,column}`, счётчики `dq_cycles_total`, `dq_cycle_errors_total`. Функция `iceberg_ident(pg_table)` → `cdc.dbz_inventory_customers`. Хук lineage: в конце цикла вызывается `lineage.emit_cycle(...)` (реализация — Task 10, здесь заглушка).

- [ ] **Step 1: Создать `dq/runner.py`**

```python
"""DQ loop: postgres vs iceberg checks -> prometheus gauges."""
import os
import time
import traceback

import psycopg
from prometheus_client import Counter, Gauge, start_http_server
from pyiceberg.catalog import load_catalog

import checks
import iceberg_reader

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


def emit_lineage(cycle_ok: bool) -> None:
    """Hook for OpenLineage events; real implementation arrives with marquez task."""


def main():
    start_http_server(8000)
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
        emit_lineage(cycle_ok)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Добавить сервис в `docker-compose.yaml`**

```yaml
  dq-runner:
    build: ./dq
    profiles: [observability]
    environment:
      DQ_PG_DSN: postgresql://${SOURCE_PG_USER:-postgres}:${SOURCE_PG_PASSWORD:-postgres}@postgres-source:5432/postgres
      DQ_ICEBERG_URI: http://lakekeeper:8181/catalog
      DQ_ICEBERG_WAREHOUSE: lakehouse
      DQ_ICEBERG_NAMESPACE: cdc
      DQ_TOPIC_PREFIX: dbz
      DQ_S3_ENDPOINT: http://minio:9000
      DQ_S3_KEY: ${MINIO_ROOT_USER:-minio}
      DQ_S3_SECRET: ${MINIO_ROOT_PASSWORD:-minio12345}
      DQ_S3_REGION: local-01
      DQ_TABLES: inventory.customers,inventory.products,inventory.products_on_hand,inventory.orders
      DQ_INTERVAL_SECONDS: ${DQ_INTERVAL_SECONDS:-30}
      DQ_ROWCOUNT_TOLERANCE: ${DQ_ROWCOUNT_TOLERANCE:-25}
      DQ_FRESHNESS_MAX_SECONDS: ${DQ_FRESHNESS_MAX_SECONDS:-120}
      DQ_NULL_CHECKS: inventory.customers:email
      OPENLINEAGE_URL: http://marquez:5000
    ports:
      - "8000:8000"
    depends_on:
      postgres-source:
        condition: service_healthy
    restart: unless-stopped
```

- [ ] **Step 3: Поднять и проверить метрики**

Run: `make up-obs && sleep 60 && curl -s http://localhost:8000/metrics | grep -E "^dq_" | head -15`
Expected: строки `dq_check_ok{...} 1.0`, `dq_rowcount_source{table="inventory.customers"} ...`, `dq_freshness_seconds{...}` с ненулевыми значениями.

Run: `curl -s http://localhost:8000/metrics | grep dq_cycle_errors_total`
Expected: `dq_cycle_errors_total 0.0` (или растущий счётчик циклов без ошибок: `dq_cycles_total >= 1`).

- [ ] **Step 4: Commit**

```bash
git add dq/runner.py docker-compose.yaml
git commit -m "feat: add dq runner service"
```

---

### Task 9: Prometheus + Grafana

**Files:**
- Create: `observability/prometheus/prometheus.yml`, `observability/grafana/provisioning/datasources/datasource.yml`, `observability/grafana/provisioning/dashboards/dashboards.yml`, `observability/grafana/provisioning/dashboards/cdc-dashboard.json`
- Modify: `docker-compose.yaml` (сервисы `prometheus`, `grafana`)

**Interfaces:**
- Consumes: метрики `debezium:8080/q/metrics`, `debezium:9404`, `dq-runner:8000`, `lakekeeper:9000` (Task 5/8).
- Produces: Prometheus `http://localhost:9090` (jobs: `debezium-quarkus`, `debezium-connector`, `dq-runner`, `lakekeeper`), Grafana `http://localhost:3000` (admin/admin) с дашбордом uid `cdc-stand`, datasource uid `prometheus`.

- [ ] **Step 1: Создать `observability/prometheus/prometheus.yml`**

```yaml
global:
  scrape_interval: 10s

scrape_configs:
  - job_name: debezium-quarkus
    metrics_path: /q/metrics
    static_configs:
      - targets: ["debezium:8080"]
  - job_name: debezium-connector
    static_configs:
      - targets: ["debezium:9404"]
  - job_name: dq-runner
    static_configs:
      - targets: ["dq-runner:8000"]
  - job_name: lakekeeper
    static_configs:
      - targets: ["lakekeeper:9000"]
```

- [ ] **Step 2: Создать `observability/grafana/provisioning/datasources/datasource.yml`**

```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    uid: prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
```

- [ ] **Step 3: Создать `observability/grafana/provisioning/dashboards/dashboards.yml`**

```yaml
apiVersion: 1
providers:
  - name: cdc
    folder: ""
    type: file
    options:
      path: /etc/grafana/provisioning/dashboards
```

- [ ] **Step 4: Проверить фактические имена debezium-метрик** (перед дашбордом)

Run: `docker compose run --rm lakekeeper-bootstrap -s http://debezium:9404/metrics | grep -oE '^debezium_metrics_[A-Za-z]+' | sort -u | head -20`
Expected: в списке есть `debezium_metrics_MilliSecondsBehindSource` и `debezium_metrics_TotalNumberOfEventsSeen`. Если имена отличаются (другой регистр/суффиксы) — использовать фактические имена в JSON дашборда ниже.

- [ ] **Step 5: Создать `observability/grafana/provisioning/dashboards/cdc-dashboard.json`**

```json
{
  "uid": "cdc-stand",
  "title": "CDC Stand: Postgres → Debezium → Iceberg",
  "schemaVersion": 39,
  "refresh": "10s",
  "time": { "from": "now-30m", "to": "now" },
  "panels": [
    {
      "id": 1, "type": "stat", "title": "Replication lag (ms)",
      "gridPos": { "h": 6, "w": 8, "x": 0, "y": 0 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [
        { "refId": "A", "expr": "max(debezium_metrics_MilliSecondsBehindSource{context=\"streaming\"})" }
      ]
    },
    {
      "id": 2, "type": "stat", "title": "Max table freshness (s)",
      "gridPos": { "h": 6, "w": 8, "x": 8, "y": 0 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [{ "refId": "A", "expr": "max(dq_freshness_seconds)" }]
    },
    {
      "id": 3, "type": "stat", "title": "Failed DQ checks",
      "gridPos": { "h": 6, "w": 8, "x": 16, "y": 0 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [{ "refId": "A", "expr": "count(dq_check_ok == 0) or vector(0)" }]
    },
    {
      "id": 4, "type": "timeseries", "title": "CDC events/sec",
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 6 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [
        { "refId": "A", "expr": "sum(rate(debezium_metrics_TotalNumberOfEventsSeen{context=\"streaming\"}[1m]))" }
      ]
    },
    {
      "id": 5, "type": "timeseries", "title": "Rowcount diff (pg vs iceberg live)",
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 6 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [
        { "refId": "A", "expr": "dq_rowcount_diff", "legendFormat": "{{table}}" }
      ]
    },
    {
      "id": 6, "type": "timeseries", "title": "Null rate",
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 14 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [
        { "refId": "A", "expr": "dq_null_rate", "legendFormat": "{{table}}.{{column}}" }
      ]
    },
    {
      "id": 7, "type": "timeseries", "title": "DQ cycle errors",
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 14 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [
        { "refId": "A", "expr": "rate(dq_cycle_errors_total[5m])" }
      ]
    }
  ]
}
```

- [ ] **Step 6: Добавить сервисы в `docker-compose.yaml`**

```yaml
  prometheus:
    image: prom/prometheus:v3.5.0
    profiles: [observability]
    volumes:
      - ./observability/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    ports:
      - "9090:9090"
    restart: unless-stopped

  grafana:
    image: grafana/grafana:12.0.2
    profiles: [observability]
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: admin
    volumes:
      - ./observability/grafana/provisioning:/etc/grafana/provisioning:ro
    ports:
      - "3000:3000"
    depends_on:
      - prometheus
    restart: unless-stopped
```

- [ ] **Step 7: Поднять и проверить**

Run: `make up-obs && sleep 30 && curl -s "http://localhost:9090/api/v1/targets" | python3 -c "import json,sys; [print(t['labels']['job'], t['health']) for t in json.load(sys.stdin)['data']['activeTargets']]"`
Expected: `debezium-quarkus up`, `debezium-connector up`, `dq-runner up`, `lakekeeper up`.

Run: `curl -s -u admin:admin http://localhost:3000/api/dashboards/uid/cdc-stand | head -c 200`
Expected: JSON с `"uid":"cdc-stand"` (дашборд запровижинен).

- [ ] **Step 8: Commit**

```bash
git add observability/ docker-compose.yaml
git commit -m "feat: add prometheus grafana monitoring"
```

---

### Task 10: Marquez + OpenLineage из dq-runner

**Files:**
- Create: `dq/lineage.py`, `tests/test_observability.py`
- Modify: `docker-compose.yaml` (сервисы `marquez`, `marquez-web`), `dq/runner.py` (подключить lineage)

**Interfaces:**
- Consumes: `emit_lineage`-хук из Task 8, БД `marquez` в postgres-meta из Task 2, env `OPENLINEAGE_URL` (уже задан в Task 8).
- Produces: Marquez API `http://localhost:5000`, UI `http://localhost:3001`; namespace `cdc-stand`, job `dq_check`, inputs `postgres://postgres-source:5432/inventory.<table>`, outputs `iceberg://lakehouse/cdc.dbz_inventory_<table>`; `LineageEmitter.emit_cycle(pg_tables, iceberg_tables, ok)` — no-op без `OPENLINEAGE_URL`, глотает сетевые ошибки.

- [ ] **Step 1: Добавить Marquez в `docker-compose.yaml`**

```yaml
  marquez:
    image: marquezproject/marquez:0.51.1
    profiles: [observability]
    environment:
      POSTGRES_HOST: postgres-meta
      POSTGRES_PORT: "5432"
      SEARCH_ENABLED: "false"
    ports:
      - "5002:5000"
    depends_on:
      postgres-meta:
        condition: service_healthy
    restart: unless-stopped

  marquez-web:
    image: marquezproject/marquez-web:0.51.1
    profiles: [observability]
    environment:
      MARQUEZ_HOST: marquez
      MARQUEZ_PORT: "5000"
      WEB_PORT: "3001"
    ports:
      - "3001:3001"
    depends_on:
      - marquez
    restart: unless-stopped
```

Примечание: образ Marquez захардкожен на db/user/password `marquez` — они созданы init-скриптом postgres-meta в Task 2.

- [ ] **Step 2: Создать `dq/lineage.py`**

```python
"""OpenLineage events for dq cycles -> Marquez."""
import os
from datetime import datetime, timezone

from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import (
    InputDataset,
    Job,
    OutputDataset,
    Run,
    RunEvent,
    RunState,
)
from openlineage.client.uuid import generate_new_uuid

PRODUCER = "debezium_stream/dq-runner"
JOB_NAMESPACE = "cdc-stand"
PG_NAMESPACE = "postgres://postgres-source:5432"
ICEBERG_NAMESPACE = "iceberg://lakehouse"


class LineageEmitter:
    def __init__(self):
        url = os.environ.get("OPENLINEAGE_URL")
        self.client = (
            OpenLineageClient(config={"transport": {"type": "http", "url": url}})
            if url
            else None
        )

    def emit_cycle(self, pg_tables, iceberg_tables, ok: bool) -> None:
        if self.client is None:
            return
        try:
            job = Job(namespace=JOB_NAMESPACE, name="dq_check")
            run = Run(runId=str(generate_new_uuid()))
            now = datetime.now(timezone.utc).isoformat()
            inputs = [InputDataset(namespace=PG_NAMESPACE, name=t) for t in pg_tables]
            outputs = [
                OutputDataset(namespace=ICEBERG_NAMESPACE, name=t)
                for t in iceberg_tables
            ]
            self.client.emit(
                RunEvent(
                    eventType=RunState.START,
                    eventTime=now,
                    run=run,
                    job=job,
                    producer=PRODUCER,
                )
            )
            self.client.emit(
                RunEvent(
                    eventType=RunState.COMPLETE if ok else RunState.FAIL,
                    eventTime=now,
                    run=run,
                    job=job,
                    producer=PRODUCER,
                    inputs=inputs,
                    outputs=outputs,
                )
            )
        except Exception as exc:  # noqa: BLE001 - lineage must never break dq loop
            print(f"lineage emit failed: {exc}", flush=True)
```

- [ ] **Step 3: Подключить в `dq/runner.py`**

Заменить заглушку. Edit 1 — импорт:

```python
# old
import checks

# new
import checks
from lineage import LineageEmitter
```

Edit 2 — убрать функцию-заглушку `emit_lineage` целиком и в `main()` заменить:

```python
# old
def main():
    start_http_server(8000)
    while True:

# new
def main():
    start_http_server(8000)
    lineage = LineageEmitter()
    while True:
```

```python
# old
        C_CYCLES.inc()
        emit_lineage(cycle_ok)
        time.sleep(INTERVAL)

# new
        C_CYCLES.inc()
        lineage.emit_cycle(
            TABLES, [iceberg_ident(t) for t in TABLES], cycle_ok
        )
        time.sleep(INTERVAL)
```

- [ ] **Step 4: Создать `tests/test_observability.py`**

```python
import pytest
import requests
from conftest import wait_until


def _get(url, **kwargs):
    try:
        return requests.get(url, timeout=5, **kwargs)
    except requests.ConnectionError:
        pytest.skip(f"{url} unreachable - observability profile is not up")


def test_prometheus_targets_up():
    def all_up():
        resp = _get("http://prometheus:9090/api/v1/targets")
        health = {
            t["labels"]["job"]: t["health"]
            for t in resp.json()["data"]["activeTargets"]
        }
        return (
            health.get("dq-runner") == "up"
            and health.get("debezium-connector") == "up"
            and health.get("debezium-quarkus") == "up"
        )

    wait_until(all_up, timeout=90, desc="prometheus targets healthy")


def test_dq_metrics_exposed():
    resp = _get("http://dq-runner:8000/metrics")
    assert "dq_rowcount_diff" in resp.text


def test_grafana_dashboard_provisioned():
    resp = _get(
        "http://grafana:3000/api/dashboards/uid/cdc-stand", auth=("admin", "admin")
    )
    assert resp.status_code == 200


def test_marquez_has_dq_job():
    def job_present():
        resp = _get("http://marquez:5000/api/v1/namespaces/cdc-stand/jobs")
        if resp.status_code != 200:
            return False
        return "dq_check" in [j["name"] for j in resp.json().get("jobs", [])]

    wait_until(job_present, timeout=120, desc="dq_check job appears in marquez")
```

- [ ] **Step 5: Поднять и проверить**

Run: `make up-obs && sleep 90 && curl -s http://localhost:5002/api/v1/namespaces | python3 -m json.tool | grep -A2 '"cdc-stand"'`
Expected: namespace `cdc-stand` присутствует.

Run: `make verify`
Expected: все тесты passed, включая `test_observability.py` (4 passed в этом файле).

Открыть `http://localhost:3001` → job `dq_check` в namespace `cdc-stand`, граф postgres-таблицы → dq_check → iceberg-таблицы.

- [ ] **Step 6: Commit**

```bash
git add dq/lineage.py dq/runner.py tests/test_observability.py docker-compose.yaml
git commit -m "feat: add marquez lineage from dq runner"
```

---

### Task 11: Jupyter + ноутбук 01 (карта метаданных)

**Files:**
- Create: `jupyter/Dockerfile`, `notebooks/01_explore_metadata.py`
- Modify: `docker-compose.yaml` (сервис `jupyter`)

**Interfaces:**
- Produces: сервис `jupyter` (`http://localhost:8888`, токен `lake`), каталог `/home/jovyan/work` ← `./notebooks`. Ноутбуки — jupytext percent-скрипты (`# %%`): исполняются и как `python <file>`, и открываются как ноутбуки в Jupyter (Open With → Notebook). Общий конфиг подключения в начале каждого ноутбука (constants `CATALOG_PROPS`, `MINIO_*`).

- [ ] **Step 1: Создать `jupyter/Dockerfile`**

```dockerfile
FROM quay.io/jupyter/minimal-notebook:latest
RUN pip install --no-cache-dir \
    "pyiceberg[pyarrow,s3fs]==0.11.*" \
    "duckdb==1.5.*" \
    "psycopg[binary]==3.2.*" \
    pandas fastavro jupytext
```

- [ ] **Step 2: Добавить сервис в `docker-compose.yaml`**

```yaml
  jupyter:
    build: ./jupyter
    profiles: [analysis]
    environment:
      JUPYTER_TOKEN: lake
    volumes:
      - ./notebooks:/home/jovyan/work
    ports:
      - "8888:8888"
    restart: unless-stopped
```

- [ ] **Step 3: Создать `notebooks/01_explore_metadata.py`**

```python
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
with fs.open(tbl.metadata_location.replace("s3://", "")) as f:
    meta = json.load(f)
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
tbl.inspect.snapshots().to_pandas().tail()

# %%
tbl.inspect.files().to_pandas()[["file_path", "record_count", "file_size_in_bytes"]].head()

# %% [markdown]
# ## Состояние Debezium: offset'ы репликации — тоже Iceberg-таблица

# %%
offset_tables = [t for t in catalog.list_tables("cdc") if "offset" in t[-1]]
print("offset tables:", offset_tables)
catalog.load_table(offset_tables[0]).scan().to_arrow().to_pandas()
```

- [ ] **Step 4: Проверить исполнение ноутбука**

Run: `make up-analysis && sleep 20 && docker compose exec -T jupyter python /home/jovyan/work/01_explore_metadata.py`
Expected: exit 0; в выводе — список из ≥4 таблиц `cdc.dbz_inventory_*`, путь `metadata_location` вида `s3://warehouse/lakehouse/...metadata.json`, manifest- и parquet-пути, offset-таблица с непустым содержимым.

- [ ] **Step 5: Commit**

```bash
git add jupyter/ notebooks/01_explore_metadata.py docker-compose.yaml
git commit -m "feat: add jupyter and metadata notebook"
```

---

### Task 12: Ноутбук 02 (DuckDB поверх Iceberg)

**Files:**
- Create: `notebooks/02_query_duckdb.py`

**Interfaces:**
- Consumes: сервис `jupyter` из Task 11, REST-каталог, таблицы `cdc.dbz_inventory_*`.

- [ ] **Step 1: Создать `notebooks/02_query_duckdb.py`**

```python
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
```

- [ ] **Step 2: Проверить исполнение**

Run: `docker compose exec -T jupyter python /home/jovyan/work/02_query_duckdb.py`
Expected: exit 0; список таблиц `lake.cdc.*`, распределение `__op` (есть `r`/`c`, со временем `u` и `d`), сверка counts с малыми diff, time-travel числа (или сообщение про 5 минут истории).

- [ ] **Step 3: Commit**

```bash
git add notebooks/02_query_duckdb.py
git commit -m "feat: add duckdb query notebook"
```

---

### Task 13: Ноутбук 03 (семантика CDC и эволюция схемы)

**Files:**
- Create: `notebooks/03_cdc_semantics.py`

**Interfaces:**
- Consumes: jupyter из Task 11; пишет в `postgres-source` (это допустимо: стенд учебный, датаген делает то же).

- [ ] **Step 1: Создать `notebooks/03_cdc_semantics.py`**

```python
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
    "ADD COLUMN loyalty_tier varchar(16) DEFAULT 'basic'"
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
```

- [ ] **Step 2: Проверить исполнение**

Run: `docker compose exec -T jupyter python /home/jovyan/work/03_cdc_semantics.py`
Expected: exit 0; напечатаны строки с `__op` = `c`, затем `u`, затем `__deleted` true; schema AFTER содержит `loyalty_tier`.

- [ ] **Step 3: Повторный прогон идемпотентен**

Run: `docker compose exec -T jupyter python /home/jovyan/work/03_cdc_semantics.py`
Expected: exit 0 (уникальные email'ы + откат ALTER делают повтор безопасным).

- [ ] **Step 4: Commit**

```bash
git add notebooks/03_cdc_semantics.py
git commit -m "feat: add cdc semantics notebook"
```

---

### Task 14: README-walkthrough и финальная верификация

**Files:**
- Modify: `README.md` (полная версия)

**Interfaces:**
- Consumes: всё выше.

- [ ] **Step 1: Записать полный `README.md`**

```markdown
# debezium_stream

Kafka-less CDC-стенд: **Postgres → Debezium Server → Iceberg на MinIO**,
REST-каталог Lakekeeper, наблюдаемость (Prometheus/Grafana), data-quality
проверки и lineage (Marquez). Вдохновлено статьёй
[Building Kafka-Less Data Integration Pipelines with Debezium](https://debezium.io/blog/2026/07/06/kafka-less-migration/).

Спека: `docs/superpowers/specs/2026-07-20-debezium-iceberg-minio-stack-design.md`.
План: `docs/superpowers/plans/2026-07-20-debezium-iceberg-minio-stack.md`.

## Архитектура

    postgres-source --WAL--> debezium (server + iceberg sink) --REST--> lakekeeper
         ^                        |                                        |
      datagen                     +--S3--> minio <-- данные + вся мета     +--> postgres-meta
    
    analysis:      jupyter (PyIceberg / DuckDB)
    observability: prometheus <- grafana, dq-runner -> marquez (OpenLineage)

## Быстрый старт (послойно)

    make up-core       # ядро: postgres, minio, lakekeeper, debezium, datagen
    make verify        # smoke-тесты ядра
    make up-analysis   # + jupyter c ноутбуками
    make up-all        # + prometheus, grafana, dq-runner, marquez
    make down          # остановить всё
    make clean         # остановить и удалить данные (volumes)

## Куда смотреть

| Что | Где | Доступ |
|---|---|---|
| MinIO console (файлы данных и меты) | http://localhost:9001 | minio / minio12345 |
| Lakekeeper UI (каталог, warehouse) | http://localhost:8181/ui/ | без авторизации |
| Debezium health/метрики JVM | http://localhost:8080/q/health | — |
| Jupyter (ноутбуки 01–03) | http://localhost:8888 | token `lake` |
| Prometheus | http://localhost:9090 | — |
| Grafana (дашборд "CDC Stand") | http://localhost:3000 | admin / admin |
| Marquez UI (lineage) | http://localhost:3001 | — |
| DQ-метрики | http://localhost:8000/metrics | — |
| Источник (psql) | localhost:5433 | postgres / postgres |

## Карта метаинформации

| Слой меты | Где физически | Как смотреть |
|---|---|---|
| Данные таблиц | s3://warehouse/lakehouse/.../data/*.parquet | MinIO console, DuckDB |
| Мета Iceberg (metadata.json → manifest-list → manifests) | s3://warehouse/lakehouse/.../metadata/ | ноутбук 01 |
| Указатель каталога | Postgres Lakekeeper'а (postgres-meta) | Lakekeeper UI |
| Offset'ы Debezium | Iceberg-таблица cdc.debezium_offsets (в MinIO) | ноутбук 01 |

## Ноутбуки

Файлы `notebooks/*.py` — jupytext percent-скрипты: работают как обычные
скрипты (`python 01_...py`) и открываются в Jupyter как ноутбуки
(right click → Open With → Notebook).

- `01_explore_metadata.py` — прогулка по всей цепочке меты Iceberg;
- `02_query_duckdb.py` — DuckDB поверх REST-каталога, сверка с источником, time travel;
- `03_cdc_semantics.py` — insert/update/delete, soft-delete, эволюция схемы.

## DQ-проверки (dq-runner, каждые 30 с)

- rowcount reconciliation pg↔iceberg (допуск DQ_ROWCOUNT_TOLERANCE);
- freshness последнего снапшота (порог DQ_FRESHNESS_MAX_SECONDS);
- дубли PK среди живых строк (в upsert-режиме их быть не должно);
- null-rate `customers.email`.

Метрики `dq_*` → Prometheus → панель в Grafana. Каждый цикл шлёт
OpenLineage-события в Marquez (namespace `cdc-stand`, job `dq_check`).

## Учебные сценарии отказов

1. **Лаг репликации**: `docker compose stop debezium` → в Grafana растёт
   `dq_freshness_seconds`, гаснет `dq_check_ok{check="freshness"}`;
   `docker compose start debezium` — догоняет.
2. **Недоступный каталог**: `docker compose stop lakekeeper` → debezium
   ретраит коммиты (см. `make logs-debezium`); после `start` продолжает.
3. **Эволюция схемы**: ноутбук 03, секция ALTER TABLE.
4. **Пауза генератора**: `docker compose stop datagen` → row-count diff
   сходится к 0, freshness растёт (снапшоты перестают создаваться).

## Известные ограничения

- PyIceberg (≤0.11) не читает данные upsert-таблиц (equality deletes) — данные читаем
  DuckDB-ом (`dq/iceberg_reader.py`, ноутбуки); PyIceberg — только метаданные,
  inspect API и offset-таблица.
- Образ memiiso amd64-only: на Apple Silicon работает через эмуляцию (медленный старт).
- Хостовой порт Marquez API — 5002 (5000 на macOS занят AirPlay Receiver).
- Теги `1.1.0.Final`/`latest` memiiso-образа битые в ghcr.io — пин `1.0.0.Final` не менять без проверки `docker pull`.
- OpenLineage из самого Debezium в сборке memiiso недоступен (нет core-jar'ов) — lineage идёт из dq-runner.
- Freshness-проверка осмысленна только при работающем датагене.
```

- [ ] **Step 2: Полный цикл с нуля**

Run: `make clean && make up-all && sleep 180 && make verify`
Expected: все тесты passed (core + unit + observability).

Run: `docker compose exec -T jupyter python /home/jovyan/work/01_explore_metadata.py && docker compose exec -T jupyter python /home/jovyan/work/02_query_duckdb.py && docker compose exec -T jupyter python /home/jovyan/work/03_cdc_semantics.py`
Expected: все три — exit 0. (Требуется `make up-analysis` если профиль analysis не поднят `up-all`-ом — он поднят.)

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs: add stand walkthrough readme"
```

---

## Соответствие спеке (self-check выполнен)

- §2 решения → Tasks 2–5 (стек), Task 6–8 (DQ), 9 (метрики), 10 (lineage), 11–13 (ноутбуки).
- §4 карта меты → ноутбук 01 + README-таблица.
- §5 обзервабилити → Tasks 8–10; риск "OpenLineage в сборке memiiso" подтверждён исследованием (jar'ов нет) — применён заложенный в спеку fallback: lineage только из dq-runner.
- §7 обработка ошибок → healthchecks/depends_on во всех задачах, retry в datagen (Task 4) и dq-runner (Task 8).
- §8 верификация → Tasks 6, 10, 14 (`make verify`); критерий успеха покрыт: MinIO (T5/11), DuckDB (T12), Grafana (T9), Marquez (T10).
- §9 открытые вопросы → закрыты исследованием 2026-07-20: образ `1.0.0.Final` (не 1.1.0 — битые манифесты), Lakekeeper bootstrap API (T3), DuckDB REST-attach поддержан (T12), OpenLineage fallback (T10), метрики Lakekeeper на :9000 (T9).
