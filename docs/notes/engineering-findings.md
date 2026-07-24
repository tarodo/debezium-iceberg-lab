# Engineering findings

Hard-won, empirically verified facts collected while building this lab
(July 2026). Most of these are documented nowhere upstream or are scattered
across source code and issue trackers. Each item was verified against the
live stack unless marked otherwise.

## Debezium mechanics (Postgres source)

- **Two bookmarks, two owners.** Progress is tracked twice: server-side in
  the Postgres **replication slot** (`confirmed_flush_lsn`, durable, survives
  restarts, pins WAL retention) and client-side in Debezium's **offsets**
  (here: an Iceberg table). Order of acknowledgment: Iceberg commit → offset
  flush → slot feedback. A crash between any two steps causes re-delivery,
  never loss — the transport is strictly **at-least-once**.
- **SCN is Oracle; Postgres speak is LSN** — a byte position in WAL. The
  `lsn` field of the event source block is per-event (unique within the WAL),
  unlike `ts_ms`/`ts_ns` which carry the **transaction commit time** — two
  updates of one row in one transaction share the timestamp but not the LSN.
  This is why the SCD layer orders by `__lsn`.
- **The batching buffer is memory-only.** With `MaxBatchSizeWait` events
  accumulate in the JVM queue (`max.queue.size`); nothing is persisted.
  Backpressure pauses WAL reading when the queue fills. Crash loses only the
  buffer — the slot re-delivers.
- **A stopped consumer grows the source disk.** The slot pins WAL until
  acknowledged (`pg_replication_slots.retained_wal`); this is the #1
  production risk of slot-based CDC. `max_slot_wal_keep_size` caps it at the
  cost of slot invalidation (= forced re-snapshot).

## memiiso debezium-server-iceberg internals (verified against 1.0.0.Final sources)

- **Image tags `1.1.0.Final` and `latest` are unpullable** on ghcr.io (CI
  deleted the arch child manifests). `1.0.0.Final` works, amd64-only —
  `platform: linux/amd64` required on Apple Silicon (slow start under
  emulation). Checked 2026-07-20.
- **Upsert mode is merge-on-read**: each batch writes an equality-delete
  file (keyed by the table's identifier fields) plus a data file. There is
  no read-before-write — the sink never checks whether a key exists.
- **The insert-only-batch optimization is the duplicate hole**: batches
  consisting only of `c` events are appended **without** equality deletes.
  A re-delivered INSERT after an unclean stop lands as a second live row
  with the same PK. Iceberg does not enforce identifier uniqueness. See the
  full incident write-up: [2026-07-22-upsert-duplicates.md](2026-07-22-upsert-duplicates.md).
- **In-batch dedup sorts by `upsert-dedup-column` (default `__source_ts_ns`)
  with an `__op`-priority tie-break — the comparator is hardwired.** For
  Postgres, `ts_ns` is transaction commit time → same-transaction updates of
  one key tie, and the winner is arbitrary. `add.fields` **must** include
  `source.ts_ns` in upsert mode: the dedup path throws
  `__source_ts_ns is not a valid field name` on the first duplicate-PK batch
  otherwise (we hit this as a crash-loop after an overnight WAL backlog).
- **Append mode** (`upsert=false`): dedup is skipped entirely (every event
  kept), delete events become plain rows carrying `__deleted`,
  `upsert-keep-deletes` is ignored, tables are created **unpartitioned**,
  and — crucially for the SCD layer — **identifier fields are still set**
  from the event key, so PK discovery from table metadata keeps working.
- **Metrics live in two places**: `:8080/q/metrics` is Quarkus/JVM only;
  Debezium connector metrics (`MilliSecondsBehindSource` etc.) come from the
  bundled JMX exporter, enabled by env `JMX_EXPORTER_PORT`.
- The offsets table is a fixed 3-column schema written as
  delete-then-append of a single row per flush — append-only in file terms,
  PyIceberg-readable.

## Iceberg engine compatibility matrix (as of 2026-07, our pins)

| Capability | PyIceberg 0.11 | DuckDB 1.5 | Trino 476 |
|---|---|---|---|
| Read tables with equality deletes (memiiso upsert) | ❌ `ValueError` | ✅ via ATTACH REST | ✅ |
| Read tables with position deletes (Trino MERGE targets) | ❌ | ✅ | ✅ |
| Read append-only tables | ✅ | ✅ | ✅ |
| Metadata / snapshots / inspect API | ✅ (metadata only) | partial | ✅ (`$snapshots` etc.) |
| Write MERGE | ❌ | ✅ (1.4+) | ✅ (merge-on-read only; copy-on-write PR still open) |
| Set **custom** table properties | ✅ (`set_properties`) | — | ❌ whitelist (`extra_properties` gated off by default) |
| expire_snapshots | ✅ (`maintenance` API, 0.11+) | ❌ | ✅ (`EXECUTE expire_snapshots`) |
| Bin-pack compaction | ❌ | ❌ | ✅ (`EXECUTE optimize`) |

Practical consequences baked into this repo: all data reads go through
DuckDB/Trino; PyIceberg is the metadata/properties tool; watermark
properties are written via PyIceberg because Trino cannot.

- **DuckDB 1.5 gotcha:** `execute().arrow()` returns a `RecordBatchReader`,
  not a `pyarrow.Table` — call `.read_all()` before the connection closes.
- **Trino python client gotcha:** always `fetchall()` after DML — execute()
  returning does not mean the statement finished; `cursor.rowcount` carries
  the MERGE-affected count.
- **Trino MERGE requires explicit column lists** (no `UPDATE *` /
  `INSERT *`) — templates must render full lists.
- `metadata.json` files gzip themselves (`*.gz.metadata.json`) once the
  snapshot list grows — readers must sniff the magic bytes.

## Snapshot churn and maintenance

- **Every sink commit = one Iceberg snapshot.** At default settings that was
  a snapshot every ~6 s per table (~14k/day) with 2 KB parquet files; the
  offsets table was the worst offender (one commit per flush). Batching
  (`MaxBatchSizeWait`, 30 s) cut it ~5×.
- Compaction **does not deduplicate rows by key** — it materializes existing
  delete files and merges small files. Duplicate live rows survive it;
  only a new upsert of the key (equality delete covers all older copies) or
  an explicit dedup-rewrite removes them.
- `write.metadata.delete-after-commit.enabled=true` +
  `write.metadata.previous-versions-max` is the only thing stopping unbounded
  `metadata.json` accumulation in the bucket.
- Deleting old snapshots ≠ deleting orphaned files; `remove_orphan_files`
  is an engine job (Trino/Spark), not PyIceberg.

## Lakekeeper operational notes (v0.13.1)

- Bootstrap (`POST /management/v1/bootstrap`) and warehouse creation are
  one-shot API calls; run them via curl containers **without `-f`** so
  re-runs (409/400 "already exists") exit 0 and don't wedge compose
  `depends_on` chains.
- MinIO warehouses: `flavor: s3-compat` (alias `minio`), `sts-enabled: true`
  works without role ARNs; Trino then runs on **vended credentials** —
  no static S3 keys in the Trino catalog file.
- Prometheus metrics listen on a separate port (9000), not the API port.
- Engine docs may lag: use `fs.native-s3.enabled` (current Trino property),
  not the older `fs.s3.enabled` shown in some Lakekeeper doc pages.

## SCD-layer design lessons

- **At-least-once + append log beats at-least-once + blind upsert**: an
  append log gives every event an identity (PK + `__lsn`), making dedup a
  deterministic *read-side* decision instead of a fragile write-side one.
- **Watermark = cache in a table property, truth in the data.** With
  universal soft deletes, `MAX(lsn)` over the target is *exact*; reconciling
  as `max(property, data_max)` makes a partially-overlapping merge range
  unreachable by construction — every crash window degenerates into a
  harmless idempotent replay. (Inspired by, and deviating from, a
  production system that embeds watermarks into the same Iceberg commit via
  Spark `CommitMetadata` — Trino has no such hook, so idempotency carries
  the load instead. See `docs/adr/0001-scd-merge-engine.md`.)
- **Idempotent SCD2 in one MERGE** needs three ingredients: merge key =
  `(pk, effective_from_lsn)` (replays hit MATCHED), monotonic closing via
  `LEAST(t.effective_to, s.effective_to)` (replays of old ranges can never
  reopen closed versions), and a per-key `close` source row whose join
  condition (`t.is_active_flg = 1 AND t.from_lsn < s.first_lsn`) is provably
  disjoint from version-row matches — otherwise Trino errors on a target row
  matching two source rows.
- **Soft deletes are not (only) a semantic choice** — they are what keeps
  the data-derived watermark exact (hard deletes would erase the max LSN of
  deleted keys).

## Local environment gotchas (macOS + Docker Desktop)

- Host port 5000 is permanently occupied by AirPlay Receiver
  (ControlCenter) — never map container ports there.
- Docker Desktop's VM disk (~58 GB here) silently fills; MinIO then fails
  with "minimum free drive threshold". `docker system df` first,
  `docker builder prune` reclaims safely.
- Postgres 18-based images moved PGDATA to a versioned subdirectory: mount
  volumes at `/var/lib/postgresql` (parent), not `/var/lib/postgresql/data`,
  or your data lands outside the volume.
- EDR/antivirus may flag files inside pulled images (e.g. mistune's
  `test_security_urls.py` XSS test fixtures) — layer extraction writes them
  to the host disk; reproduce provenance with a `docker run ... sha256sum`
  one-liner from the public image.
