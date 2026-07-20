# Дизайн: Kafka-less CDC-стенд Postgres → Debezium → Iceberg на MinIO

**Дата:** 2026-07-20
**Статус:** одобрен (brainstorming-сессия)
**Вдохновение:** [Building Kafka-Less Data Integration Pipelines with Debezium](https://debezium.io/blog/2026/07/06/kafka-less-migration/)

## 1. Цель и контекст

Docker-compose стенд для изучения Kafka-less CDC-пайплайна:
Postgres → Debezium Server → Iceberg-таблицы на MinIO, с REST-каталогом.

Три исследовательских вопроса стенда:
1. Может ли Debezium лить данные напрямую в MinIO/Iceberg без Kafka — и как это настраивается.
2. Куда физически ложится метаинформация (мета Iceberg, указатели каталога, offset'ы Debezium).
3. Как настроить обзервабилити для data quality на таком процессе.

Цель двойная: учебный стенд **и** черновик реалистичной архитектуры. Компромисс:
продовые паттерны (REST-каталог, метрики, DQ как сервис), но без лишней сложности
(без Kubernetes, без Kafka, лёгкие движки).

## 2. Ключевые решения

| Решение | Выбор | Обоснование |
|---|---|---|
| Транспорт CDC | Debezium Server + Iceberg sink ([memiiso/debezium-server-iceberg](https://github.com/memiiso/debezium-server-iceberg)) | Строго Kafka-less, в духе статьи; один контейнер вместо Kafka+Connect. Осознанный риск: community-проект, не upstream Debezium |
| Iceberg-каталог | REST-каталог — [Lakekeeper](https://github.com/lakekeeper/lakekeeper) | Современный продовый стандарт; лёгкий, с UI, состояние в Postgres; все движки подключаются одинаково |
| Хранилище | MinIO (S3 API) | Локальный аналог S3; данные и мета Iceberg инспектируемы через консоль |
| Чтение/анализ | Jupyter + PyIceberg + DuckDB | Легковесно, Python-стек пользователя; ноутбуки как документация изучения |
| Метрики | Prometheus + Grafana | Debezium Server (Quarkus) отдаёт Micrometer-метрики на `/q/metrics` |
| Data quality | Свой `dq-runner` (Python-цикл) | Проверки поверх DuckDB/PyIceberg, гейджи в Prometheus |
| Lineage | OpenLineage + Marquez | Нативная интеграция Debezium 3.x (проверить в сборке memiiso) + свои события из dq-runner |
| Данные | `quay.io/debezium/example-postgres` (схема `inventory`) + Python-генератор | Непрерывный поток insert/update/delete — живые метрики и работа для DQ |
| Сборка | Один compose, профили `core` / `analysis` / `observability` | Послойный запуск: сначала ядро для изучения меты, потом обвязка |

### Отвергнутые альтернативы

- **Kafka + Iceberg Kafka Connect sink** — официальные компоненты, но не Kafka-less; противоречит цели.
- **JDBC/Hadoop/Nessie-каталог** — JDBC менее продовый паттерн, Hadoop-каталог устарел, Nessie — лишняя концепция для задачи.
- **Trino/Spark как движок** — тяжелее; для целей стенда достаточно PyIceberg/DuckDB.
- **Монолитный compose без профилей** — сложнее отлаживать первый запуск ~12 контейнеров.

## 3. Архитектура

```
                        ┌──────────────────── docker compose ────────────────────┐
                        │                                                        │
  profile: core         │  postgres-source ──WAL──▶ debezium (DS + iceberg sink) │
                        │        ▲                        │ REST      │ S3       │
                        │     datagen                lakekeeper ──▶ postgres-meta│
                        │                                 │                      │
                        │                              minio  ◀── minio-init    │
                        │                                                        │
  profile: analysis     │  jupyter (PyIceberg / DuckDB)                          │
                        │                                                        │
  profile: observability│  prometheus ◀── grafana     marquez ──▶ postgres-meta  │
                        │      ▲                         ▲                       │
                        │   dq-runner ────OpenLineage────┘                       │
                        └────────────────────────────────────────────────────────┘
```

### Сервисы

**Always-on (без профиля):**
- `postgres-meta` — служебный Postgres (`postgres:16-alpine`); БД `lakekeeper` и `marquez`.
  Отделён от источника, чтобы не смешивать CDC-источник со служебным состоянием.

**Профиль `core`:**
- `postgres-source` — `quay.io/debezium/example-postgres`, схема `inventory`, `wal_level=logical`.
- `minio` — S3-хранилище (порты 9000 API / 9001 консоль).
- `minio-init` — одноразовый `mc`-контейнер: создаёт бакет `warehouse`.
- `lakekeeper` — Iceberg REST-каталог (порт 8181) + UI; bootstrap-шаг (init-контейнер или
  скрипт) создаёт warehouse, указывающий на `s3://warehouse` в MinIO.
- `debezium` — образ memiiso `debezium-server-iceberg`:
  - source: `io.debezium.connector.postgresql.PostgresConnector`, `schema.include.list=inventory`;
  - sink: `iceberg`, REST-каталог Lakekeeper, `S3FileIO` → MinIO, upsert-режим;
  - offset'ы — в Iceberg-таблице (`debezium_offset_storage`), фича memiiso: состояние
    пайплайна тоже ложится в MinIO и доступно для изучения;
  - schema history не нужна (специфика MySQL/Oracle, не Postgres);
  - метрики на `:8080/q/metrics`.
- `datagen` — Python (psycopg): непрерывные insert/update/delete в `inventory.*`;
  интенсивность и доли операций — через env; переживает рестарты Postgres (retry).

**Профиль `analysis`:**
- `jupyter` — образ с PyIceberg, DuckDB, pandas, s3fs; каталог `notebooks/` примонтирован.

**Профиль `observability`:**
- `prometheus` — скрейпит `debezium:/q/metrics`, `dq-runner:/metrics` (+ метрики Lakekeeper,
  если доступны).
- `grafana` — запровижененные datasource и дашборд: события/сек, лаг
  (`MilliSecondsBehindSource`), заполненность очереди, прогресс снапшота, статусы DQ,
  freshness таблиц.
- `marquez` + `marquez-web` — приём OpenLineage-событий и UI графа lineage.
- `dq-runner` — Python-цикл DQ-проверок (см. §5).

## 4. Поток данных и карта метаинформации

Ядро исследовательского интереса — все слои меты инспектируемы:

| Слой меты | Где лежит | Как смотреть |
|---|---|---|
| Данные таблиц | `s3://warehouse/<ns>/<table>/data/*.parquet` | Консоль MinIO, DuckDB |
| Мета Iceberg | `s3://warehouse/<ns>/<table>/metadata/`: цепочка `*.metadata.json` → manifest-list (`snap-*.avro`) → манифесты (`*-m*.avro`) | Ноутбук `01`, консоль MinIO |
| Указатель каталога (актуальный `metadata.json` таблицы) | Postgres Lakekeeper'а (`postgres-meta`) | UI Lakekeeper, SQL |
| Offset'ы Debezium | Iceberg-таблица `debezium_offset_storage` (тоже в MinIO) | Ноутбук, PyIceberg |
| История снапшотов, статистика | Внутри `metadata.json` и manifest-файлов | PyIceberg `table.history()`, `table.inspect.*` |

Поток: WAL Postgres → Debezium source → Iceberg sink пишет upsert'ами в таблицы вида
`<prefix>_inventory_customers` и т.д.; каждый коммит sink'а порождает новый снапшот Iceberg.

### Ноутбуки (двойная роль: изучение + документация)

1. `01_explore_metadata.ipynb` — прогулка по цепочке меты: указатель каталога →
   `metadata.json` → manifest-list → манифест → parquet; что меняется после очередного
   коммита sink'а.
2. `02_query_duckdb.ipynb` — чтение Iceberg-таблиц (DuckDB iceberg-расширение с REST-attach;
   fallback: PyIceberg → Arrow → DuckDB), сверка с источником.
3. `03_cdc_semantics.ipynb` — семантика CDC: upsert vs append, служебные поля (`__op`,
   `__source_ts_ms`, `__deleted`), поведение при `ALTER TABLE` (эволюция схемы).

## 5. Обзервабилити и data quality

### Метрики пайплайна
Prometheus скрейпит Debezium Server: лаг репликации, события/сек, очередь, снапшот, ошибки.
Grafana-дашборд поставляется в репо (provisioning), не собирается руками.

### DQ-проверки (`dq-runner`)
Цикл каждые N секунд (env), по каждой реплицируемой таблице:

1. **Row-count reconciliation** — count в Postgres vs count в Iceberg, с допуском на лаг
   репликации (порог в env).
2. **Freshness** — возраст последнего снапшота Iceberg-таблицы.
3. **Дубли PK** — в upsert-режиме дублей быть не должно; проверка ловит аномалии sink'а.
4. **Null-rate** ключевых колонок (например, `customers.email`).

Экспорт: Prometheus-гейджи (`dq_check_status{table,check}`, `dq_rowcount_diff{table}`,
`dq_freshness_seconds{table}`) через `prometheus_client`. Алерты — правила в Grafana.
Runner терпим к отсутствию таблиц (initial snapshot ещё идёт) и недоступности зависимостей.

### Lineage
- Нативная OpenLineage-интеграция Debezium 3.x (`openlineage.integration.enabled`) →
  Marquez. **Проверить наличие в сборке memiiso; если нет — не блокер.**
- `dq-runner` шлёт свои OpenLineage RunEvents: job `dq_check`, inputs — таблицы Postgres,
  outputs — Iceberg-таблицы. Это гарантированно даёт в Marquez полный граф
  «источник → пайплайн → lakehouse» + историю прогонов проверок.

### Учебные сценарии отказов (в README)
- Остановить `debezium` → рост лага в Grafana, срабатывание freshness-проверки.
- Остановить `lakekeeper` → поведение sink'а при недоступном каталоге.
- `ALTER TABLE` на источнике → эволюция схемы в Iceberg (ноутбук `03`).

## 6. Структура репозитория

```
debezium_stream/
├── docker-compose.yaml        # profiles: core / analysis / observability
├── .env.example               # креды, интенсивность генератора, пороги DQ
├── Makefile                   # up-core / up-all / verify / down / clean
├── debezium/
│   └── application.properties # source + iceberg sink + rest catalog
├── datagen/                   # Dockerfile, gen.py
├── dq/                        # Dockerfile, checks.py
├── notebooks/                 # 01_explore_metadata, 02_query_duckdb, 03_cdc_semantics
├── observability/
│   ├── prometheus/prometheus.yml
│   └── grafana/provisioning/  # datasource + dashboard JSON
├── docs/superpowers/specs/    # этот документ
└── README.md                  # послойный walkthrough: запуск, куда смотреть, сценарии отказов
```

## 7. Обработка ошибок

- Healthchecks на всех сервисах; `depends_on: condition: service_healthy`:
  `debezium` стартует только после `postgres-source`, `minio-init` и bootstrap'а Lakekeeper.
- `restart: unless-stopped` для длительных сервисов.
- `datagen` и `dq-runner`: retry с backoff вместо крэша при недоступности зависимостей.
- Секреты и настройки — в `.env` (в репо только `.env.example`).

## 8. Верификация

`make verify` — pytest против живого стенда:
1. Ядро: сервисы healthy; PyIceberg видит Iceberg-таблицы в каталоге; после паузы
   генератора row-count Postgres == row-count Iceberg.
2. Обзервабилити: Prometheus-таргеты в состоянии `up`; DQ-гейджи присутствуют;
   в Marquez появились lineage-события.

Критерий успеха стенда в целом: изменение, сделанное в Postgres, наблюдаемо
(a) в parquet/мете на MinIO, (b) через DuckDB-запрос, (c) в метриках Grafana,
(d) в графе Marquez.

## 9. Открытые вопросы (проверяются на этапе реализации)

1. Точное имя/тег Docker-образа memiiso `debezium-server-iceberg` и актуальные имена
   конфиг-свойств sink'а (REST-каталог, S3FileIO, upsert, offset storage).
2. API bootstrap'а Lakekeeper (создание warehouse поверх MinIO): init-контейнер или скрипт.
3. Поддержка REST-attach в DuckDB iceberg-расширении текущей версии;
   fallback — PyIceberg → Arrow → DuckDB (заложен в ноутбук `02`).
4. Наличие OpenLineage-интеграции Debezium в сборке memiiso; fallback — lineage только
   из событий `dq-runner` (заложен в §5).
5. Доступность Prometheus-метрик у Lakekeeper; опциональный скрейп-таргет.

Каждый открытый вопрос имеет fallback и не блокирует архитектуру.

## 10. Вне скоупа

- Kubernetes / Debezium Operator / Debezium Management Platform.
- Вариант с Kafka (возможная фаза 2 для сравнения).
- Продовые секреты/безопасность (TLS, IAM) — креды упрощены до `.env`.
- Компакция/maintenance Iceberg-таблиц (expire snapshots, rewrite files) — можно
  добавить как ноутбук-эксперимент позже.
