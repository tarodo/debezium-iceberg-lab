# debezium-iceberg-lab

Kafka-less CDC lab: **Postgres → Debezium Server → Iceberg on MinIO**,
Lakekeeper REST catalog, observability (Prometheus/Grafana), data-quality
checks and lineage (Marquez). Inspired by the article
[Building Kafka-Less Data Integration Pipelines with Debezium](https://debezium.io/blog/2026/07/06/kafka-less-migration/).

## Architecture

    postgres-source --WAL--> debezium (server + iceberg sink) --REST--> lakekeeper
         ^                        |                                        |
      datagen                     +--S3--> minio <-- data + all metadata   +--> postgres-meta
    
    analysis:      jupyter (PyIceberg / DuckDB)
    observability: prometheus <- grafana, dq-runner -> marquez (OpenLineage)

## Quick start (layered)

    make up-core       # core: postgres, minio, lakekeeper, debezium, datagen
    make verify        # core smoke tests (in-container, needs the stand up)
    make verify-unit   # pure check functions only, no stand needed
    make up-analysis   # + jupyter with notebooks
    make up-obs        # + prometheus, grafana, dq-runner, marquez
    make up-all        # everything: core + analysis + observability
    make down          # stop everything
    make clean         # stop and remove data (volumes)

## Where to look

| What | Where | Access |
|---|---|---|
| MinIO console (data and metadata files) | http://localhost:9001 | minio / minio12345 |
| Lakekeeper UI (catalog, warehouse) | http://localhost:8181/ui/ | no auth |
| Debezium health | http://localhost:8080/q/health | — |
| Debezium JVM/connector metrics (scraped by Prometheus) | http://localhost:8080/q/metrics | — |
| Jupyter (notebooks 01-05) | http://localhost:8888 | token `lake` |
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
  (writes to the source; with 30s batching a full run takes ~3-5 minutes);
- `04_tx_dedup.ipynb` — in-batch deduplication: what the sink does with two
  changes of one key made inside a single transaction (writes to the source;
  needs `docker compose stop datagen` and a config switch halfway through,
  a full run takes ~12 minutes);
- `05_delete_insert.ipynb` — the one case where that goes wrong, on a single
  key: delete-then-reinsert in one transaction, what the DQ checks make of it,
  and the remediation (needs `docker compose stop datagen` and `make up-obs`,
  a full run takes ~8 minutes).

## DQ checks (dq-runner, every 30s)

- rowcount reconciliation pg<->iceberg (tolerance DQ_ROWCOUNT_TOLERANCE);
- freshness of the latest snapshot (threshold DQ_FRESHNESS_MAX_SECONDS);
- PK duplicates among live rows (should not occur in upsert mode);
- key-level reconciliation: PKs live in the source but absent from the lake
  (`dq_missing_keys`). Counts alone cannot see a single lost row — it hides
  inside the rowcount tolerance, which is exactly what
  [notebook 05](notebooks/05_delete_insert.ipynb) demonstrates. Keys newer than
  the highest key the lake has seen are excluded, so ordinary batching lag does
  not trip the check;
- null-rate `customers.email`.

Metrics `dq_*` → Prometheus → panel in Grafana. Each cycle sends
OpenLineage events to Marquez (namespace `cdc-stand`, job `dq_check`).

The unit tests also run from the host — `pytest.ini` puts `dq/` on the path:

    python -m venv .venv && .venv/bin/pip install pytest pyarrow duckdb
    .venv/bin/python -m pytest tests/test_checks_unit.py

The integration tests need the full dependency set (`dq/requirements.txt`) plus
a running stand, which is what `make verify` gives you.

## Table maintenance

    make maintain    # expire old snapshots + auto-trim metadata.json

Thresholds — env: `MAINT_MAX_AGE_HOURS` (2h), `MAINT_RETAIN_LAST` (20). The sink
commits in batches up to 30s (`MaxBatchSizeWait`) — fewer snapshots, larger files.
Physical bin-packing of small parquet files and row-level dedup are not available
in PyIceberg — in production that's a scheduled offline Trino/Spark job.

## Lab: Iceberg's own TableMaintenance (this branch)

    make up-maint        # 9 services: core + risingwave, jobmanager, taskmanager, submitter
    make rw-sql          # apply the writer's sources and sinks
    make logs-maint      # the maintenance submitter
    make flink-ui        # http://localhost:8081

**This branch adds no transport.** The tables under test are the ones the other
four tools already wrote; the variable is maintenance, not ingestion. A
`RewriteDataFiles` job runs beside a live RisingWave writer.

Measurements: [docs/notes/2026-08-17-flink-maintenance.md](docs/notes/2026-08-17-flink-maintenance.md).
What it cost to build, and every trap hit on the way:
[docs/reports/2026-08-17-flink-maintenance-implementation.md](docs/reports/2026-08-17-flink-maintenance-implementation.md).
The headline is **11 rewrite commits out of 11 attempts with zero aborts**,
against the Fluss chain's 6 of 45 and 0 of 22 on its hot table — so the failure
belonged to that implementation, not to Iceberg's concurrency model. With
maintenance running the delete-file curve **reverses**, −6.9 files/min where the
untreated writer ran +8.2/min.

Two things worth knowing before running it:

- `ConvertEqualityDeletes` exists in **no released Iceberg version** (checked
  1.10.2 and 1.11.0); it is nightly-only. The equality-delete treatment here is
  `RewriteDataFiles`, which resolves them by rewriting the data files they apply
  to.
- `DeleteOrphanFiles` **finds orphans and deletes nothing** on this stand, while
  reporting `success=true`. Lakekeeper's storage profile sets
  `push-s3-delete-disabled: true`, so no deletion path through this catalog can
  remove an object — which is also why the dlt run found 143 files left after a
  "clean" `drop_table`.

### One-off maintenance over any table

    make maint-submit NS=ingestr TBL=customers MAINT_REWRITE_ALL=true
    make maint-cancel

Repairing `ingestr.customers` — 200 data files, 199 equality-delete files,
1.6 M stored records — took 5 min 42 s and left 1 file, 0 deletes and 9 816 real
rows. PyIceberg went from raising to 9 816 rows in 0.4 s; DuckDB from
`OOMKilled` exit 137 to a count in 2.3 s.

### Shared measurement instruments

Both this branch and `flink-cdc` count through the same code, so their numbers
are comparable:

    make maint-count T=risingwave.customers           # file counts, from manifests
    make maint-summary-check T=risingwave.customers   # summary next to manifests
    make maint-curve T=risingwave.customers           # growth curve over 18 min
    make maint-freshness T=risingwave.customers       # both freshness definitions
    make dv-probe && make dv-read                     # a V3 table with deletion vectors

`dq/delete_files.py` reads manifests, never snapshot summary properties — the
summary reports `total-delete-files = 0` on a table carrying 314.
`dq/freshness.py` reports snapshot age *and* end-to-end sentinel latency, which
differ by ~2× (measured: 2.12×) and were previously mixed across the series.

## Learning failure scenarios

1. **Replication lag**: `docker compose stop debezium` → in Grafana
   `dq_freshness_seconds` climbs, `dq_check_ok{check="freshness"}` goes dark;
   `docker compose start debezium` — catches up.
2. **Catalog unavailable**: `docker compose stop lakekeeper` → debezium does not
   retry, it fails and enters a restart loop (`make logs-debezium`:
   `RESTException` → `Failed to start quarkus` every ~5s); what recovers the
   stand is `restart: unless-stopped`, ~1-2 minutes after `start`. Executed
   walkthrough with logs and metrics:
   [docs/notes/2026-08-04-catalog-outage.md](docs/notes/2026-08-04-catalog-outage.md).
3. **Schema evolution**: notebook 03, ALTER TABLE section.
4. **Generator paused**: `docker compose stop datagen` → row-count diff
   converges to 0, freshness grows (snapshots stop being created).
5. **A row that disappears from the lakehouse**: `DELETE` and re-`INSERT` of one
   key inside a single transaction — the row stays live in Postgres and turns up
   soft-deleted in Iceberg (notebook 04, E1b).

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
[docs/notes/2026-07-22-upsert-duplicates.md](docs/notes/2026-07-22-upsert-duplicates.md);
the in-batch dedup measurements below are in
[docs/notes/2026-08-04-tx-dedup.md](docs/notes/2026-08-04-tx-dedup.md).

- **In-batch deduplication breaks ties by operation, not by arrival order.**
  Within a batch the winner for a key is chosen by `upsert-dedup-column`
  (default `__source_ts_ns`) with a tie-break on `__op` priority
  (`INSERT < READ < UPDATE < DELETE`, the higher one wins) — the algorithm is
  hardcoded in the sink. For Postgres, `ts_ns` is the commit time of the
  **transaction**, so every change made inside one transaction carries the same
  sort key and only the tie-break separates them. Measured in
  [notebook 04](notebooks/04_tx_dedup.ipynb): two UPDATEs of one key in one
  transaction are safe — the later one wins, 50 of 50 runs, deterministically.
  A `DELETE` followed by a re-`INSERT` of the same key in one transaction is
  not: the delete outranks the insert, and in 50 of 50 runs the row stayed
  soft-deleted in Iceberg while alive in Postgres. **The stand cannot see that
  happen** ([notebook 05](notebooks/05_delete_insert.ipynb)):
  `dq_duplicate_pk_rows` stays 0 and a `dq_rowcount_diff` of 1 sits far inside
  `DQ_ROWCOUNT_TOLERANCE` (25), so every check stays green. Splitting those two
  statements into separate transactions keeps the row live but leaves a
  duplicate PK (see the next bullet — a winning `c` event carries no
  equality-delete file), and that one the `duplicates` check does catch.
  Remediation for a known key is one touch: `UPDATE ... SET email = email`
  carries a later `ts_ns` and wins before priority is consulted. Tested fix for
  the transaction case: `add.fields=...,lsn` + `upsert-dedup-column=__lsn` — LSN
  is strictly monotonic inside a transaction, and with it all 50 keys stayed
  live.
- **A key whose winning event is an INSERT gets no equality-delete file.** The
  sink writes such a key as a plain append ("an insert has nothing to delete"),
  so any earlier version of that row stays live. Two ways to hit it: a `c` event
  re-delivered after a failure (at-least-once without a broker — the incident
  above), or an ordinary delete-then-reinsert split across two transactions
  (notebook 04, E2b: `added-records: 100` against `added-equality-deletes: 50`
  in one batch — the missing half is exactly the keys whose winner was a `c`).
  Controlled by the `duplicates` DQ check;
  remedied by any subsequent upsert of that key or an offline dedup-rewrite
  (Trino/Spark). A regular bin-pack compaction does NOT remove per-key
  duplicates — it operates on the physical layer, not on merge logic.
