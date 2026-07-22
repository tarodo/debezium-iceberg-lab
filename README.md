# debezium_stream

Kafka-less CDC lab: **Postgres → Debezium Server → Iceberg on MinIO**,
Lakekeeper REST catalog, observability (Prometheus/Grafana), data-quality
checks and lineage (Marquez). Inspired by the article
[Building Kafka-Less Data Integration Pipelines with Debezium](https://debezium.io/blog/2026/07/06/kafka-less-migration/).

Spec: `docs/superpowers/specs/2026-07-20-debezium-iceberg-minio-stack-design.md`.
Plan: `docs/superpowers/plans/2026-07-20-debezium-iceberg-minio-stack.md`.

## Architecture

    postgres-source --WAL--> debezium (server + iceberg sink) --REST--> lakekeeper
         ^                        |                                        |
      datagen                     +--S3--> minio <-- data + all metadata   +--> postgres-meta
    
    analysis:      jupyter (PyIceberg / DuckDB)
    observability: prometheus <- grafana, dq-runner -> marquez (OpenLineage)

## Quick start (layered)

    make up-core       # core: postgres, minio, lakekeeper, debezium, datagen
    make verify        # core smoke tests
    make up-analysis   # + jupyter with notebooks
    make up-obs        # + prometheus, grafana, dq-runner, marquez
    make up-all        # + prometheus, grafana, dq-runner, marquez
    make down          # stop everything
    make clean         # stop and remove data (volumes)

## Where to look

| What | Where | Access |
|---|---|---|
| MinIO console (data and metadata files) | http://localhost:9001 | minio / minio12345 |
| Lakekeeper UI (catalog, warehouse) | http://localhost:8181/ui/ | no auth |
| Debezium health/JVM metrics | http://localhost:8080/q/health | — |
| Jupyter (notebooks 01-03) | http://localhost:8888 | token `lake` |
| Prometheus | http://localhost:9090 | — |
| Grafana (dashboard "CDC Stand") | http://localhost:3000 | admin / admin |
| Marquez UI (lineage) | http://localhost:3001 | — |
| DQ metrics | http://localhost:8000/metrics | — |
| Source (psql) | localhost:5433 | postgres / postgres |

## Metadata map

| Metadata layer | Physical location | How to view |
|---|---|---|
| Table data | s3://warehouse/lakehouse/.../data/*.parquet | MinIO console, DuckDB |
| Iceberg metadata (metadata.json → manifest-list → manifests) | s3://warehouse/lakehouse/.../metadata/ | notebook 01 |
| Catalog pointer | Lakekeeper's Postgres (postgres-meta) | Lakekeeper UI |
| Debezium offsets | Iceberg table cdc.debezium_offsets (in MinIO) | notebook 01 |

## Notebooks

The `notebooks/*.ipynb` files open directly in Jupyter and are committed
with executed outputs — the walkthrough reads fine even without running the
lab. To rerun: Run → Run All Cells; headless run:
`docker compose exec -T jupyter jupyter nbconvert --to notebook --execute --inplace work/<name>.ipynb`.

- `01_explore_metadata.ipynb` — a walk through the full Iceberg metadata chain;
- `02_query_duckdb.ipynb` — DuckDB over the REST catalog, reconciliation with the source, time travel;
- `03_cdc_semantics.ipynb` — insert/update/delete, soft-delete, schema evolution
  (writes to the source; with 30s batching a full run takes ~3-5 minutes).

## DQ checks (dq-runner, every 30s)

- rowcount reconciliation pg<->iceberg (tolerance DQ_ROWCOUNT_TOLERANCE);
- freshness of the latest snapshot (threshold DQ_FRESHNESS_MAX_SECONDS);
- PK duplicates among live rows (should not occur in upsert mode);
- null-rate `customers.email`.

Metrics `dq_*` → Prometheus → panel in Grafana. Each cycle sends
OpenLineage events to Marquez (namespace `cdc-stand`, job `dq_check`).

## Table maintenance

    make maintain    # expire old snapshots + auto-trim metadata.json

Thresholds — env: `MAINT_MAX_AGE_HOURS` (2h), `MAINT_RETAIN_LAST` (20). The sink
commits in batches up to 30s (`MaxBatchSizeWait`) — fewer snapshots, larger files.
Physical bin-packing of small parquet files and row-level dedup are not available
in PyIceberg — in production that's a scheduled offline Trino/Spark job.

## Learning failure scenarios

1. **Replication lag**: `docker compose stop debezium` → in Grafana
   `dq_freshness_seconds` climbs, `dq_check_ok{check="freshness"}` goes dark;
   `docker compose start debezium` — catches up.
2. **Catalog unavailable**: `docker compose stop lakekeeper` → debezium
   retries commits (see `make logs-debezium`); resumes after `start`.
3. **Schema evolution**: notebook 03, ALTER TABLE section.
4. **Generator paused**: `docker compose stop datagen` → row-count diff
   converges to 0, freshness grows (snapshots stop being created).

## Known limitations

- PyIceberg (<=0.11) cannot read upsert-table data (equality deletes) — data is read
  with DuckDB instead (`dq/iceberg_reader.py`, notebooks); PyIceberg is used only for
  metadata, the inspect API, and the offset table.
- The memiiso image is amd64-only: on Apple Silicon it runs via emulation (slow startup).
- Host port for the Marquez API is 5002 (5000 is taken by AirPlay Receiver on macOS).
- The `1.1.0.Final`/`latest` tags of the memiiso image are broken on ghcr.io — don't
  change the `1.0.0.Final` pin without verifying `docker pull`.
- OpenLineage from Debezium itself is unavailable in the memiiso build (missing core
  jars) — lineage comes from dq-runner instead.
- The freshness check is only meaningful while the datagen is running.
- Grafana alert rules from the spec are not implemented — panels provide the base,
  alerts are added manually.

### Limitations of the sink's upsert implementation (accepted as a known trade-off)

A write-up of a real PK-duplicate incident is in
[docs/notes/2026-07-22-upsert-duplicates.md](docs/notes/2026-07-22-upsert-duplicates.md).

- **In-batch deduplication is limited.** The winner for a key is chosen by
  `upsert-dedup-column` (default `__source_ts_ns`) with a tie-break on `__op`
  priority — the algorithm is hardcoded in the sink. For Postgres, `ts_ns` is the
  commit time of the **transaction**: two UPDATEs of the same key within one
  transaction are indistinguishable, and the winner is non-deterministic (the
  result can end up being the second-to-last version). A possible mitigation if
  this becomes critical: `add.fields=...,lsn` + `upsert-dedup-column=__lsn` (LSN
  is strictly monotonic).
- **Cross-batch INSERT retries are not deduplicated.** At-least-once semantics
  without a broker: a `c` event re-delivered after a failure lands as a second
  live copy of the row, because batches made up of pure INSERTs are written as
  append with no equality-delete files. Controlled by the `duplicates` DQ check;
  remedied by any subsequent upsert of that key or an offline dedup-rewrite
  (Trino/Spark). A regular bin-pack compaction does NOT remove per-key
  duplicates — it operates on the physical layer, not on merge logic.
