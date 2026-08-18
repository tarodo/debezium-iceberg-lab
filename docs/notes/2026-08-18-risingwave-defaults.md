# RisingWave's two Iceberg-sink defaults, actually set

**2026-08-18.** Branch `risingwave-defaults`. Executed output; the commands that
produced each number are next to it.

This lab changes **exactly two sink parameters** and re-measures. Same source,
same load (`DATAGEN_INTERVAL_SECONDS=2`), same catalog, same object store, same
four tables, same instruments. It exists because
[the RisingWave note](2026-08-14-risingwave.md) asserted the absence of a
feature, and an assertion of absence is the one kind of claim a measurement
never contradicts on its own.

**Every delete-file count comes from manifests**, via
[`dq/delete_files.py`](../../dq/delete_files.py), carried unchanged from
`flink-maintenance` so the three-way comparison below is produced by one piece
of code.

---

# Phase A — the two-hour answer

## What the correction actually is

The note said RisingWave "documents no automatic Iceberg compaction" and
"exposes none for the Iceberg sink". Both are false: v2.7.0 shipped
`files-with-delete` Iceberg compaction and the stand ran v3.0.2.

But the brief's own correction — "`enable_compaction` defaults to `false`, so it
was off" — is **also incomplete**. There are three gates, not one, and the
2026-08-14 run failed the first two before the default ever mattered.

### Gate 1 — it is a licensed feature, and the free key is CPU-capped

```
$ CREATE SINK ... enable_compaction = 'true' ...
ERROR:  Failed to run the query
  1: gRPC request to meta service (call `/ddl_service.DdlService/CreateSink`) failed: Internal error
  2: failed to validate sink
  3: feature IcebergCompaction is not available due to license error
  4: a valid license key is set, but it is currently not effective because the CPU core
     in the cluster (10) exceeds the maximum allowed by the license key (4); consider
     removing some nodes or acquiring a new license key with a higher limit
```

It is not only compaction. Every licensed feature is gated the same way:

```
$ SELECT rw_test_paid_tier();
ERROR: feature TestDummy is not available due to license error
```

The host has 10 cores. **So the 2026-08-14 run could not have enabled
compaction even if `setup.sql` had asked for it.** "The parameter was never
set" and "the parameter cannot be set on this machine" are different claims,
and the second one is the true one for that run.

Pinning the container to four cores makes the built-in key effective:

```yaml
    cpuset: "0-3"
```
```
$ SELECT rw_test_paid_tier();
 t
$ CREATE SINK ... enable_compaction = 'true' ...
CREATE_SINK
```

### Gate 2 — it needs a node `single_node` does not provide

`single_node` ships a compactor. It is the wrong one:

```
 id |           type           |  state  | parallelism | is_iceberg_compactor
----+--------------------------+---------+-------------+----------------------
  0 | WORKER_TYPE_META         | RUNNING |             |
  1 | WORKER_TYPE_COMPACTOR    | RUNNING |          30 | f        <---
  2 | WORKER_TYPE_COMPUTE_NODE | RUNNING |          10 |
  3 | WORKER_TYPE_FRONTEND     | RUNNING |             |
```

`is_iceberg_compactor = f`. That compactor serves Hummock, RisingWave's own
state store. The documentation's prerequisite — "requires a dedicated compactor
node" — is not satisfied by `single_node`, and nothing says so.

### Gate 3 — and this is the finding

With the license satisfied and `enable_compaction = 'true'` accepted, but no
Iceberg compactor node present:

| | |
|---|---|
| DDL | accepted |
| parameters stored on the sink | **yes** — confirmed in `rw_sinks.definition` |
| meta node's Iceberg GC loop | `Starting GC operations for 4 tables` |
| **compaction tasks in one hour** | **0** |
| `replace` snapshots | **0 of 22** |
| data files | 11 → **469** |
| equality-delete files | 10 → **366** |
| errors | **none** |
| warnings | **none** |

```
$ docker compose run --rm verify python delete_files.py operations risingwave.customers --limit 22
  append         22  (22/22)
replace (rewrite commits): 0 of 22 snapshots observed
window: 08:32:06 - 08:42:36 UTC
```

**Compaction that is enabled and not running is indistinguishable from
compaction that is working**, from outside. No error, no warning, no metric, and
the parameters read back correctly from the catalog. This series has been burned
by this exact shape before — Fluss's tiering committed once and then died
silently while looking healthy.

### Deploying the node it wants

The CLI has the mode the docs mean:

```
$ risingwave compactor --help
    --compactor-mode <COMPACTOR_MODE>
        [possible values: dedicated, shared, dedicated-iceberg, shared-iceberg]
```

Added as `risingwave-iceberg-compactor`, `--compactor-mode dedicated-iceberg`,
sharing the cluster's network namespace so the advertised meta address resolves.
It registers and works immediately:

```
 id |         type          |  state  | is_iceberg_compactor
----+-----------------------+---------+----------------------
  4 | WORKER_TYPE_COMPACTOR | RUNNING | true

iceberg_compactor_runner: Plan completed successfully task_id=17347 unique_ident=lakekeeper-r...
```

**Price: 6 services → 7.** The whole appeal of this tool was 6.

One more trap on the way in: **the new node breaks the license by existing.**
Unpinned, it reports the host's 10 cores, the cluster goes back over the 4-core
limit, and every licensed feature fails again — including the compaction the
node was added to perform. It needs the same `cpuset` as the main container.

## A2 — the curve, same instrument, same window

18 minutes, 30-second interval, counted from manifests
([`curve-compaction-on.txt`](data/2026-08-18-a1/curve-compaction-on.txt)).

```
samples            : 37 over 18.4 min
  data_files              340 -> 360      (+20, +1.1/min)
  eq_delete_files         266 -> 264      (-2, -0.1/min)
  pos_delete_files          0 -> 0        (+0, +0.0/min)
  deletion_vectors          0 -> 0        (+0, +0.0/min)
  delete_files            266 -> 264      (-2, -0.1/min)
  data_records          81818 -> 82175    (+357, +19.4/min)
```

| | equality-delete files | rate |
|---|---|---|
| RisingWave, untreated (2026-08-14) | 153 → 300 | **+8.2 / min** |
| Iceberg `RewriteDataFiles` (2026-08-17) | 235 → 110 | **−6.9 / min** |
| **RisingWave `enable_compaction` (this run)** | **266 → 264** | **−0.1 / min** |

**RisingWave's own compaction holds the line. It does not clear the backlog.**
The curve is a sawtooth in a narrow band — 256 to 271 across the whole window —
and the net is flat. Data files still grew, at +1.1/min.

That is a real result in both directions. Against untreated it converts
unbounded growth into a bounded steady state, which is the difference between a
table that eventually cannot be read and one that stays where it is. Against an
external `RewriteDataFiles` it is two orders of magnitude less aggressive: the
Iceberg job drove data files to a 6→40→6 sawtooth and cleared 125 delete files
in the same 18 minutes.

**Caveat on comparability, stated rather than buried.** This run's write rate
was +19.4 records/min against +8.4 (untreated) and +7.1 (`RewriteDataFiles`).
The load knob is unchanged at `DATAGEN_INTERVAL_SECONDS=2`; the difference is in
what reached the table, and it makes "holds the line" a slightly harder result
than the other two rows' conditions. The starting file count also differs (266
against 153 and 235) because the `flink-maintenance` run left this table
compacted. Rates are comparable; absolute counts are not.

## A3 — both readers, verbatim

```
--- PyIceberg 0.11.1 ---
format-version: 2
ValueError: PyIceberg does not yet support equality deletes: https://github.com/apache/iceberg/issues/6568

--- DuckDB 1.5.5 ---
OK count = 81799
```

**Outcome 2 of the three the brief names:** equality deletes fell but did not
reach zero, and PyIceberg still refuses. This is the same class of result
`RewriteDataFiles` produced on the Fluss table (25 → 15, correct behaviour,
still unreadable).

Outcome 3 — equality deletes converted to position deletes or deletion vectors —
did **not** happen. Position deletes stayed at 0 and deletion vectors at 0 for
the entire window. RisingWave's compaction rewrites data files and drops the
delete files it resolved; it does not convert them.

## What the run turned up that the brief did not ask for

### Re-snapshotting into an existing Iceberg table duplicates every row

`risingwave.customers` carries **34 088 duplicate live rows**, up to three
copies of a key, and more distinct keys than the source has rows.

The first suspicion was compaction dropping equality deletes it still needed —
the table had 264 equality-delete files holding only 668 records against 47 706
keys. **That suspicion was wrong, and isolating it was worth the time.**

Paired experiment: two sinks reading the *same* `rw_customers` table, so the
input is byte-identical, differing only in `enable_compaction`:

```
  source rows: 42257
  compaction ON : rows=42253  distinct=42253  dup=0
  compaction OFF: rows=42257  distinct=42257  dup=0
```

Both clean. **Compaction does not duplicate.**

The real cause is the re-snapshot. The copies-per-key distribution:

```
  risingwave.customers          risingwave.orders
    1 copies:   18473 keys        1 copies:    3388 keys
    2 copies:   24715 keys        2 copies:    7979 keys
    3 copies:    4629 keys        3 copies:    2828 keys
```

Maximum three copies, and this table has been through exactly three snapshot
generations — the original run, a reset on 2026-08-17, and a reset today. Keys
inserted by the generator after a reset have fewer copies, which is what the
distribution shows.

**When a RisingWave CDC source is rebuilt, backfill writes every row as an
insert with no equality delete, so the previous generation is not superseded —
it is appended to.** `orders` shows the same thing and was never touched by the
external rewrite, which is what rules out `RewriteDataFiles` as the cause.

This matters operationally because the reset is not optional. The
`flink-maintenance` branch found this stand's RisingWave wedged after three days
idle: the stored offset pointed into recycled WAL, `snapshot.mode=no_data` meant
it could not fall back to a re-snapshot, and `errors.max.retries = -1` made it
retry forever. The only way out is a reset — and the reset silently doubles the
table.

It also pre-answers a question the `source-survival` task asks about
re-snapshot behaviour: the lake gets duplicates, not a truncate and not a
parallel table.

### `is_exactly_once` was on the whole time

Default `true`, never set in `setup.sql`, so the 2026-08-14 "0 duplicate live
rows after SIGKILL" result had a documented mechanism the note never named.
Attributing it is Phase B (B4), and the honest position until then is that the
result is unattributed rather than explained.

## Parameters, with their defaults

| parameter | set to | default | effect observed |
|---|---|---|---|
| `enable_compaction` | `true` | `false` | nothing at all without an Iceberg compactor node |
| `compaction_interval_sec` | `120` | `3600` | honoured once the node exists |
| `compaction.type` | `files-with-delete` | `full` | rewrites data files carrying deletes |
| `is_exactly_once` | *(not set)* | `true` | on during the 2026-08-14 run too |
| `commit_checkpoint_interval` | `30` | — | unchanged from the original run |
| container `cpuset` | `0-3` | *(none)* | required for the license to be effective |

## Versions

| | |
|---|---|
| RisingWave | 3.0.2 (`PostgreSQL 13.14.0-RisingWave-3.0.2`) |
| Iceberg (reader side) | PyIceberg 0.11.1 |
| DuckDB | 1.5.5 |
| Lakekeeper | 0.13.1 |
| Postgres (source) | 18.4 |
| table format version | v2, all four tables |

Nothing runs under emulation; host and images are `arm64`. Timing numbers were
taken with the RisingWave containers pinned to **4 CPU cores**, which is not the
machine the 2026-08-14 numbers were taken on, and that is why the rate
comparison above is stated as a rate.

## Deviations

1. **The container is CPU-pinned.** Without `cpuset: "0-3"` the licensed feature
   cannot be enabled at all on this host. This changes the machine relative to
   the 2026-08-14 run.
2. **A seventh service was added.** `enable_compaction` does nothing without it.
3. **The target table was not pristine.** `risingwave.customers` had been
   compacted by `flink-maintenance` on 2026-08-17 and carries duplicate rows
   from three snapshot generations. Rates are comparable to the earlier runs;
   absolute file counts and record counts are not.
4. **`compaction.type = full` was not run.** The brief asks for both modes if
   time allows. Only `files-with-delete` was measured, and every number above is
   that mode.

## Unanswered so far, with conditions

- **`compaction.type = 'full'`** was not measured. Condition: a second 18-minute
  window with that mode and nothing else changed.
- **Whether compaction clears a backlog given longer than 18 minutes.** The
  window shows a flat net; it does not show what an hour would do. Condition: a
  longer window on a table with a known starting backlog.
- **Phase B in full** — B1 through B5 below.
