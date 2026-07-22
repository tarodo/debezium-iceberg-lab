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
    make up-obs        # + prometheus, grafana, dq-runner, marquez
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

Файлы `notebooks/*.ipynb` открываются в Jupyter напрямую и закоммичены
с выполненными выводами — walkthrough читается даже без запуска стенда.
Перезапуск: Run → Run All Cells; headless-прогон:
`docker compose exec -T jupyter jupyter nbconvert --to notebook --execute --inplace work/<имя>.ipynb`.

- `01_explore_metadata.ipynb` — прогулка по всей цепочке меты Iceberg;
- `02_query_duckdb.ipynb` — DuckDB поверх REST-каталога, сверка с источником, time travel;
- `03_cdc_semantics.ipynb` — insert/update/delete, soft-delete, эволюция схемы
  (пишет в источник; с батчингом 30 с полный прогон занимает ~3–5 минут).

## DQ-проверки (dq-runner, каждые 30 с)

- rowcount reconciliation pg↔iceberg (допуск DQ_ROWCOUNT_TOLERANCE);
- freshness последнего снапшота (порог DQ_FRESHNESS_MAX_SECONDS);
- дубли PK среди живых строк (в upsert-режиме их быть не должно);
- null-rate `customers.email`.

Метрики `dq_*` → Prometheus → панель в Grafana. Каждый цикл шлёт
OpenLineage-события в Marquez (namespace `cdc-stand`, job `dq_check`).

## Обслуживание таблиц

    make maintain    # expire старых снапшотов + авто-подрезание metadata.json

Пороги — env: `MAINT_MAX_AGE_HOURS` (2ч), `MAINT_RETAIN_LAST` (20). Sink
коммитит батчами до 30 с (`MaxBatchSizeWait`) — реже снапшоты, крупнее файлы.
Физический bin-pack мелких parquet и дедупликация строк PyIceberg недоступны —
в проде это оффлайн-джоб Trino/Spark по расписанию.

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
- Алерт-правила Grafana из спеки не реализованы — панели дают базу, алерты добавляются вручную.

### Ограничения upsert-реализации sink'а (принято как особенность решения)

Разбор реального инцидента с дублем PK — в
[docs/notes/2026-07-22-upsert-duplicates.md](docs/notes/2026-07-22-upsert-duplicates.md).

- **Дедупликация внутри батча ограничена.** Победитель по ключу выбирается по
  `upsert-dedup-column` (дефолт `__source_ts_ns`) с тай-брейком по приоритету `__op` —
  алгоритм зашит в sink. Для Postgres `ts_ns` — это commit-время **транзакции**: два
  UPDATE одного ключа в одной транзакции неразличимы, победитель недетерминирован
  (итогом может стать предпоследняя версия). Возможная мера, если станет критично:
  `add.fields=...,lsn` + `upsert-dedup-column=__lsn` (LSN строго монотонен).
- **Межбатчевые повторы INSERT'ов не дедуплицируются.** Семантика at-least-once без
  брокера: передоставленное после сбоя `c`-событие ложится второй живой копией строки,
  потому что батчи из одних INSERT'ов пишутся append'ом без equality-delete файлов.
  Контроль — DQ-проверка `duplicates`; лечение — любой следующий upsert этого ключа
  или офлайн dedup-rewrite (Trino/Spark). Обычная bin-pack компакция дубли по ключу
  НЕ удаляет — она работает с физическим слоем, а не с логикой merge.
