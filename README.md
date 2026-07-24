# debezium-iceberg-lab

Kafka-less CDC lab: **Postgres → Debezium Server → Iceberg on MinIO**,
Lakekeeper REST catalog, observability (Prometheus/Grafana), data-quality
checks and lineage (Marquez). Inspired by the article
[Building Kafka-Less Data Integration Pipelines with Debezium](https://debezium.io/blog/2026/07/06/kafka-less-migration/).
Phase 2 adds an SCD1/SCD2 layer: an append-only staging log merged into clean
Iceberg tables by a generic metadata-driven runner executing on Trino (see
docs/adr/0001-scd-merge-engine.md).

## Architecture

    postgres-source --WAL--> debezium (append) --> staging.* (raw CDC log)
         ^                                             |
      datagen                                     scd-runner --SQL--> trino
                                                       |                |
                                              scd1.* (mirror)   scd2.* (history)

    catalog: lakekeeper -> postgres-meta     storage: minio (data + metadata)
    analysis: jupyter (duckdb/pyiceberg)     observability: prometheus/grafana,
                                             dq-runner, marquez, ops.scd_runs

## Quick start (layered)

    make up-core       # core: postgres, minio, lakekeeper, debezium, datagen
    make verify        # full test suite (needs up-all: scd tests use trino)
    make up-analysis   # + jupyter with notebooks
    make up-obs        # + prometheus, grafana, dq-runner, marquez
    make up-scd        # + trino, scd-runner (SCD1/SCD2 layer)
    make scd-run       # one-shot merge cycle
    make up-all        # everything: core + analysis + observability + scd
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
| Trino UI | http://localhost:8081/ui | user: any |
| SCD runner metrics | http://localhost:8001/metrics | — |

## Metadata map

| Metadata layer | Physical location | How to view |
|---|---|---|
| Table data | s3://warehouse/lakehouse/.../data/*.parquet | MinIO console, DuckDB |
| Iceberg metadata (metadata.json → manifest-list → manifests) | s3://warehouse/lakehouse/.../metadata/ | notebook 01 |
| Catalog pointer | Lakekeeper's Postgres (postgres-meta) | Lakekeeper UI |
| Debezium offsets | Iceberg table staging.debezium_offsets (in MinIO) | notebook 01 |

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

- rowcount reconciliation pg<->scd1 (deleted_flg=0, tolerance DQ_ROWCOUNT_TOLERANCE);
- freshness of the latest snapshot (threshold DQ_FRESHNESS_MAX_SECONDS);
- PK duplicates among live rows of the scd1 mirror (merge must keep keys unique);
- SCD2 invariants: exactly one active version per key, no interval overlaps;
- staging lag: staging MAX(__lsn) vs scd1 watermark;
- null-rate `customers.email`.

Metrics `dq_*` → Prometheus → panel in Grafana. Each cycle sends
OpenLineage events to Marquez (namespace `cdc-stand`, job `dq_check`).

## SCD layer (Phase 2)

The staging namespace is an append-only CDC log (every event, identified by
PK + `__lsn`). The `scd-runner` discovers staging tables from the catalog
(PK = Iceberg identifier fields, overrides in `conf/scd_overrides.yaml`),
renders two idempotent SQL templates and executes them on Trino:

- `scd1.<table>` — current-state mirror (soft deletes via `deleted_flg`,
  replay guard on `src_lsn`);
- `scd2.<table>` — full history (`effective_from/to_dttm`, one
  `is_active_flg=1` per key, delete events are versions too).

Watermarks live as the `scd.watermark_lsn` table property on each target
(cache; the truth is `MAX(lsn)` in the data — recomputed on mismatch; `-1`
forces reprocessing). Run log: `ops.scd_runs` Iceberg table. Engine decision
record: `docs/adr/0001-scd-merge-engine.md`.

Operational notes: the scd profile runs a looping runner — use make scd-run
only when the service is not running (two concurrent merges on one target can
transiently conflict; idempotency self-heals). A NULL-PK event blocks its
table at the null_keys gate by design; recover by fixing/deleting the staging
row or adding a pk override/skip in conf/scd_overrides.yaml. Note: make
up-obs without the scd profile leaves dq-runner's table checks erroring until
trino/scd targets exist.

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

## Further reading

- [docs/notes/engineering-findings.md](docs/notes/engineering-findings.md) —
  hard-won, live-verified facts from building this lab: Debezium bookmark
  mechanics, memiiso sink internals, an Iceberg engine compatibility matrix
  (PyIceberg/DuckDB/Trino), snapshot churn, Lakekeeper ops notes, SCD design
  lessons, and local-environment gotchas.
- [docs/notes/2026-07-22-upsert-duplicates.md](docs/notes/2026-07-22-upsert-duplicates.md) —
  full write-up of a real duplicate-PK incident in upsert mode.
- [docs/adr/0001-scd-merge-engine.md](docs/adr/0001-scd-merge-engine.md) —
  why the SCD layer is a generic runner on Trino rather than dbt/SQLMesh/Spark.

## Known limitations

- PyIceberg (<=0.11) cannot read tables with delete files: phase 2 scd1/scd2 targets
  are written by Trino (position deletes) — use DuckDB/Trino for data reads; the
  append-only staging tables have no delete files and are PyIceberg-readable.
- The memiiso image is amd64-only: on Apple Silicon it runs via emulation (slow startup).
- Host port for the Marquez API is 5002 (5000 is taken by AirPlay Receiver on macOS).
- The `1.1.0.Final`/`latest` tags of the memiiso image are broken on ghcr.io — don't
  change the `1.0.0.Final` pin without verifying `docker pull`.
- OpenLineage from Debezium itself is unavailable in the memiiso build (missing core
  jars) — lineage comes from the dq-runner and scd-runner jobs instead.
- The freshness check is only meaningful while the datagen is running.
- Grafana alert rules from the spec are not implemented — panels provide the base,
  alerts are added manually.

### Phase 1 upsert limitations (historical)

- Phase 1 upsert-mode limitations (see docs/notes/2026-07-22-upsert-duplicates.md)
  no longer apply to this branch: staging is append-only; dedup is deterministic
  in the scd layer.
