# OLake stand (branch `olake`)

Seventh CDC transport in this lab's comparison: Postgres (`postgres-source`,
port 5433) -> OLake -> Apache Iceberg on MinIO via the Lakekeeper REST
catalog, warehouse `lakehouse`, lake database `olake`.

## OLake is one-shot, not a service

`olakego/source-postgres:v0.9.3` is a Go binary that forks a JVM over gRPC
for the Iceberg writer, drains the WAL up to the LSN it captured at start,
acknowledges the replication slot once, and exits. There is no long-running
`olake` daemon in this stand. It is only ever invoked as
`docker compose run --rm olake <command>` (`discover`, `sync`), which is why
the compose service carries `restart: "no"` and its own profile,
`olake-run`, kept separate from `olake` (the infrastructure profile). If the
CLI service shared the `olake` profile, `make up-olake` would start a
container whose entrypoint (no arguments) exits immediately and, under
`restart: unless-stopped`-style policies, loops re-snapshotting; keeping it
on its own profile avoids that entirely.

`make up-olake` brings up only the infrastructure (Postgres, MinIO,
Lakekeeper). `make olake-discover` / `make olake-sync` / `olake/run-sync.sh`
run the CLI itself.

## Slot and publication: one each, never shared

`olake_pub` (four `inventory` tables) and `olake_slot` (`pgoutput` plugin)
belong to this branch alone. OLake's own docs: "Do not reuse the same
`replication slot` and `publication` across multiple OLake Go jobs. Sharing
them will result in data loss and inconsistencies." — quoted verbatim from
https://olake.io/docs/connectors/postgres/ and captured with its retrieval
date in `docs/notes/data/2026-08-20-olake/olake-docs-excerpts.txt`. `olake_pub`
is created by `olake/setup-source.sql`. `debezium`'s slot (lab 1, stalled) and any other
branch's slot/publication (`flinkcdc_pub`, `rw_pub`, ...) are never touched.

**`olake_slot` must exist before `discover` runs, so `setup-source.sql`
creates it.** OLake v0.9.3's `discover` validates the configured
`update_method.replication_slot` and fails outright if it is missing:

```
FATAL failed to validate cdc configuration for slot olake_slot: no record found
```

An earlier version of `setup-source.sql`'s comment assumed OLake creates
`olake_slot` itself on the first sync — running it disproved that: `discover`
always runs before `sync` (it produces `streams.json`), and `discover`
blocks unconditionally on a missing slot, so in practice the slot has to
exist before either command works. `setup-source.sql` now creates it,
guarded on `pg_replication_slots` so the script stays safe to re-run against
a stand that already has the slot — needed because the survival-instance
measurements (tasks 3, 6-9, 11) run this same script against
`postgres-survival`. Verified idempotent: two consecutive runs against the
live stand left `olake_slot`'s `restart_lsn`/`confirmed_flush_lsn`
unchanged (only `catalog_xmin_age` ticked up, as expected).

After the slot exists, both `discover` and `sync` work normally and OLake
never creates a second slot — one `olake_slot` throughout, confirmed across
three listings (before the first run, after the first run, and between
three later `stock60` syncs) in
`docs/notes/data/2026-08-20-olake/slots-between-runs.txt`: `olake_slot`'s
`restart_lsn`/`confirmed_flush_lsn` advance monotonically between the two
listings it appears in, never resetting or duplicating. `debezium`'s slot
(lab 1's co-tenant, `active=t`) shows up in the same unfiltered query every
time and is not touched.

## `wal_sender_timeout`: three stock-Postgres syncs, no failure

**Verdict: three consecutive syncs against `postgres-source`'s stock 60 s
`wal_sender_timeout` all exited 0, with none of OLake's documented failure
strings (`LSN not updated`, `non retryable`, `terminating walsender`,
`timeout`) in any of the three logs; `postgres-source` was not modified, and
the modified-source arm (`postgres-survival` with `wal_sender_timeout=0`)
was not opened.** Full transcript, the `SHOW`/`relreplident` capture, and
the grep result are in
`docs/notes/data/2026-08-20-olake/first-hour-wal-sender-timeout.txt`. This
reads as "three runs on this stand exited 0", not as a general claim about
OLake against any stock Postgres. OLake documents this failure and its fix —
Troubleshooting item 3 on the Postgres connector page: "Failed with non
retryable error: LSN not updated after `X` mins", which "occurs when
`wal_sender_timeout` is set too low (for example, `30s`)", solved by "Set
`wal_sender_timeout` to `0` (recommended) or a sufficiently large value"
(captured in
`docs/notes/data/2026-08-20-olake/olake-docs-excerpts.txt`). The further
detail that its ack path polls `pg_replication_slots` every 3 s for up to
5 minutes waiting for the slot to catch up comes from reading OLake's Go
source, not from that page. On this stand that poll finishes inside a single
5-second sample (Task 3) — a favorable, specific condition, not a general
one.

`relreplident` on `inventory`'s tables: `customers`, `orders`, `products`,
`products_on_hand` are all `f` (`REPLICA IDENTITY FULL`); `geom` and
`spatial_ref_sys` (not part of the OLake stream set) are `d` (default, PK-only).
All four streamed tables carrying `FULL` (set by the source image, not by this
branch) has a direct consequence: OLake documents two Postgres-source limits —
"By default,
WAL only includes the primary key on deletes", and unchanged TOAST columns
arriving as NULL — and prescribes `REPLICA IDENTITY FULL` as the remedy for
both, so both are conditioned on `REPLICA IDENTITY` **not** being `FULL`.
Both are Troubleshooting items 4 and 5 on the same connector page as the
`wal_sender_timeout` item above, captured in
`docs/notes/data/2026-08-20-olake/olake-docs-excerpts.txt`.
Neither limit applies on this stand. This is a fact about the stand as
measured, not a claim about what OLake would do here if the setting were
`d`.

## The Lakekeeper warehouse ladder

`destination.json`'s `iceberg_s3_path` is deliberately the bare string
`"lakehouse"`, not an `s3://...` URL: `java_client.go` sends this value as
the Iceberg `warehouse` property, and Lakekeeper resolves warehouses by
*name*. **Rung 1 worked as-is** — no `CatalogBackendError`, no warehouse
lookup failure, in either `discover` or `sync`. The ladder's rungs 2-4 were
never needed.

## Lake database per arm

Each transport writes to its own Iceberg database/namespace in the same
`lakehouse` warehouse:

| Arm                | Lake database (namespace) |
|--------------------|----------------------------|
| Debezium Server     | `cdc`                      |
| Flink CDC            | `flinkcdc`                 |
| OLake (this branch) | `olake`                    |

`destination.json`'s `iceberg_db: "olake"` is *not* what actually routes
tables there — see the finding below. The four target tables:
`olake.customers`, `olake.products`, `olake.products_on_hand`,
`olake.orders`.

### Finding: `destination_database` lives on the *stream*, not on `selected_streams`

The first sync attempt (`sync-first-1.log`) completed successfully — exit 0,
four tables, one slot — but wrote into namespace `postgres_postgres_inventory`
instead of `olake`. OLake's discover output carries a
`destination_database` field in *two* places in `streams.json`:

- `streams[].stream.destination_database` — the field OLake's Go source
  (`types.Stream.DestinationDatabase`) actually reads at sync time to pick
  the target database. `discover` fills it with an auto-generated default
  (`"<sourcetype>_<database>:<schema>"`, e.g. `"postgres_postgres:inventory"`,
  sanitized to `postgres_postgres_inventory` for Iceberg).
- `selected_streams[ns][i].destination_database` — the key the brief's
  editing step set to `"olake"`. It is silently accepted (no validation
  error) but not read by the sync path in v0.9.3.

The fix: set `destination_database` to `"olake"` on the four wanted entries
in `streams[].stream` (not `selected_streams`), delete the stale
`state.json` so the corrected run does a fresh full snapshot into the right
namespace, and re-sync. `sync-first-2.log` is the corrected, canonical first
sync; `sync-first-1.log` is kept as a record of the dead end. The four
tables its wrong run created under `postgres_postgres_inventory` were left
in place (a destructive cleanup command was declined by the permission
system) — they are inert leftovers, not read by anything downstream.

OLake also writes an empty connectivity-probe table, `test_olake.test_olake`
(zero snapshots, no data) — this reappears on every run and is not an
artifact of the finding above.

## Environment note: `docker compose run` and profiles

`docker compose run --rm olake ...` only auto-activates the target
service's own profile (`olake-run`); it does not activate the `olake`
profile that `olake`'s `depends_on` (`postgres-source`,
`lakekeeper-init-warehouse`) need to even resolve — observed as
`no such service: lakekeeper-init-warehouse` with Docker Compose
v2.40.3-desktop.1. `.env.example` sets `COMPOSE_PROFILES=olake`, which
Compose reads automatically from `.env`, so every `docker compose run --rm
olake ...` invocation (the Makefile targets, `run-sync.sh`) resolves without
changing those commands themselves.

## `state.json` and `streams.json` are measurement inputs

`olake/streams.json` (generated by `discover`, edited to select the four
tables and set their `destination_database`) and `olake/state.json`
(written by the first `sync`, holding the WAL position and per-stream
checkpoint) are committed. Downstream measurements read/reuse them; they are
not regenerated per run. OLake's own bookkeeping byproducts in the mounted
config dir — `logs/`, `user_id.txt`, `stats.json` — are not measurement
inputs and are gitignored.

## Image

Pinned to `olakego/source-postgres:v0.9.3`. On this host (Docker 28.5.1,
arm64/aarch64): manifest digest `sha256:768d0685b1c934d7fbc16a569a896f1f7c92bfe168945c2129c308f789494620`,
arm64 platform manifest `sha256:de042e008fd3b1b63fc40efd86e4c504ce1307ed522297020a6c9d0b207992c1`
— both match what was expected going in; no emulation. Full detail in
`docs/notes/data/2026-08-20-olake/versions.txt`.
