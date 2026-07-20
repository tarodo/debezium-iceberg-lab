# debezium_stream

Kafka-less CDC-стенд: Postgres → Debezium Server → Iceberg на MinIO (Lakekeeper REST-каталог).

Спека: `docs/superpowers/specs/2026-07-20-debezium-iceberg-minio-stack-design.md`.
Полный walkthrough появится по мере реализации плана.

## Быстрый старт

    make up-core     # ядро пайплайна
    make verify      # smoke-проверка
