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

A companion report covers what it cost to run this and the two conclusions it
nearly shipped wrong: [implementation report](../reports/2026-08-18-risingwave-defaults-implementation.md).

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
---

# Phase B — the full measurement

## B1 — does compaction win against a live stream?

Third implementation in the series to be asked this.

| | commits / attempts | what the aborts were |
|---|---|---|
| Fluss built-in | **6 of 45** | every one `ValidationException: Cannot commit, found new delete for replaced data file` |
| Iceberg `RewriteDataFiles` | **11 of 11** | none |
| **RisingWave `enable_compaction`** | **108 of 109** | one `Failed to update iceberg table`, retried |

```
  plans completed            : 108
  ValidationException        : 0
  "Cannot commit"            : 0
  "found new delete"         : 0

ERROR iceberg_compaction_core::compaction: Commit attempt failed for table
  'risingwave.products_on_hand': Unexpected => Failed to update iceberg table.
INFO  iceberg_compaction_core::compaction: Retrying Compaction failed ...
```

Cost per plan: n=108, min 1118 ms, **p50 1727 ms**, p90 2117 ms, max 4462 ms,
183.8 s of compaction across the whole window.

**Two of three implementations never conflict.** Fluss's 6-of-45 continues to
look like a property of that implementation rather than of Iceberg's concurrency
model.

One detail worth keeping: `orders` is skipped every time with `No files to
compact, skip the task`. It is the generator's only insert-only table and
RisingWave writes it **no delete files at all** — where the Iceberg reference
sink on the `flink-cdc` branch wrote an equality-delete file per data file on
the same table.

## B2 — what compaction costs the writer

**These numbers were taken twice; the first set is void and is not reported.**
That window overlapped four SIGKILLs from B4 and a compactor that died partway
through, so it measured disturbance rather than compaction. The re-measurement
carries a watchdog recording the compactor's state at both ends of the window.

```
=== risingwave.customers — both definitions ===
  snapshot age        : n=117 min=0.6s  p50=15.3s p90=27.3s max=31.3s mean=15.3s
  sentinel latency    : n=5   min=24.7s p50=29.0s p90=30.3s max=30.3s mean=28.4s
  observed commit gap : n=20  min=29.5s p50=30.1s p90=30.6s max=31.6s mean=30.1s
  ratio sentinel/age  : 1.89x
```
```
compactor alive at start: running        window start 13:03:53Z
compactor alive at end:   running exit=0 window end   13:16:20Z
```

**Compaction costs the writer nothing measurable.** Configured
`commit_checkpoint_interval = 30`; observed commit gap p50 **30.1 s**. The knob
still tells the truth with compaction running — RisingWave now has that result
twice, and Fluss remains the only tool in the series whose 30 s knob produced
60 s.

Container cost while compacting: `risingwave` at **17.4% CPU, 1.07 GiB**. In
`single_node` the Iceberg compactor is a *separate* container here by necessity,
so the vendor's argument for a dedicated node — that it "will not interfere with
your streaming workloads" — is not tested by this deployment. What is tested is
that the streaming side did not degrade.

The ratio is **1.89×**, against 2.02× (`flink-cdc`) and 2.12×
(`flink-maintenance`). Three tools, one instrument, all near the sawtooth's 2×.

## B3 — the write-stop snapshot gate

`compaction.max_snapshots_num` defaults to `1000`. Lowered to **5** to reach the
threshold inside a lab window, on its own sink and table.

```
  13:22:58  snaps=0    data=0    eq=0    rec=0
  13:24:01  snaps=2    data=7    eq=3    rec=43307
  13:25:03  snaps=4    data=15   eq=9    rec=43327
  13:26:06  snaps=5    data=19   eq=11   rec=43340
  13:27:09  snaps=5    data=19   eq=11   rec=43340
  ... identical for ten more minutes ...
  13:36:35  snaps=5    data=19   eq=11   rec=43340
```

**It is a hard write stop, not a throttle.** The table freezes at exactly
`max_snapshots_num` and the record count stops advancing while the source keeps
growing.

### How it surfaces: it does not

```
WARN rw-standalone-meta sink_coordination::coordinator_worker:
     committing elapsed=741.596s sink_id=90
     committing elapsed=1224.894s sink_id=90
```

That growing counter is the **only** external signal. `rw_sinks` still lists the
sink, typed normally. There is no error, no failed job state, no metric. A sink
blocked forever and a sink committing slowly are the same observation.

### It deadlocks, and the relief valve never opened

The gate is supposed to lift when compaction brings the snapshot count down.
This sink had `enable_snapshot_expiration = 'true'` set precisely for that, and
the compactor's own view of the table was:

```
iceberg_compactor_runner: No files to compact, skip the task task_id=32164 table=rwgate.customers
```

Nothing to compact, so nothing expires, so the gate never lifts. **Turning
compaction on introduced a failure mode that turning compaction on cannot
resolve.**

### And the sink cannot be removed cleanly

`DROP SINK s_gate` **blocked for over seven minutes**. It eventually completed
and the sink is gone from `rw_sinks` — but the commit coordinator kept running
for it:

```
committing elapsed=1214.891s sink_id=90    <- sink 90 no longer exists in rw_sinks
committing elapsed=1224.894s sink_id=90
```

A leaked coordinator for a dropped sink. The other four sinks were unaffected
throughout (snapshots continued: 713, 568, 495), so the damage is per-sink — but
within a sink it is total and the only exit is a drop that hangs.

This is the shape the brief warned about, and it is worse than the Fluss
precedent it cited: Fluss's tiering died while looking healthy; this stops the
writer while looking healthy.

## B5 — snapshot expiration and manifest rewrite

Both were enabled on the same sink:

```
  enable_snapshot_expiration = 'true'     default: false
  enable_manifest_rewrite    = 'true'     default: false
```

```
$ docker compose logs risingwave risingwave-iceberg-compactor --since 20m | grep -iE 'expir|manifest.?rewrite|remove.*snapshot'
(no output)
```

**Neither logged anything, and the snapshot count never fell below the gate**,
which is the observable that would have shown expiration working. The honest
statement is that expiration did not take effect here; whether it was never
scheduled or ran and silently failed cannot be separated from this stand.

The wall the `flink-maintenance` branch hit is still standing:

```
  push-s3-delete-disabled: True
```

That branch found Iceberg's own `DeleteOrphanFiles` reporting `success=true`
while deleting 0 of 199 files for exactly this reason. So even had expiration
run, it could not have removed an object through this catalog. **That is a
finding about the catalog, not about either tool**, and it now applies to three
independent maintenance implementations on this stand.

## The compactor is a separate process, and its death is invisible

Not asked for, found by the watchdog. After the four SIGKILLs in B4:

```
WARN  risingwave_common_service::observer_manager: Stream of notification terminated.
ERROR risingwave_rpc_client::meta_client: worker expired Invalid worker: 6, worker not found
→ exit 1, and it did not come back
```

The cluster ran on with **no Iceberg compactor at all** (`is_iceberg_compactor`
false on the only remaining one) while all four sinks kept their
`enable_compaction = 'true'`. Compaction silently stopped. This is the same
shape as Phase A's gate 3, except it arrives after an ordinary cluster restart
rather than from a misconfiguration.

### A fixed parallelism budget, silently exceeded

While the compactor was up but the stand carried seven sinks:

```
ERROR risingwave_storage::hummock::compactor: Iceberg plan runner rejected -
      parallelism exceeds max task_id=29459 required_parallelism=16 max_parallelism=12
INFO  Enqueued 0 of 1 Iceberg plan runners task_id=29459 sink_id=72 enqueued_count=0
WARN  rw-standalone-meta iceberg_compaction::schedule: Iceberg compaction task reported failure
```

**Every task rejected, nothing compacted, and again nothing visible at the
sink.** `max_parallelism` is **12 whether the container is CPU-pinned or not** —
an initial hypothesis that the licence's core cap caused this was tested by
unpinning and is wrong. What exceeded the budget was the number of sinks under
compaction: with seven, tasks required 16; dropping to four made them fit and
plans resumed immediately (5 completed, 0 rejected).

So the capacity is fixed per compactor node and the demand scales with sinks.
Crossing that line costs everything and announces nothing.

## Phase B summary

| | |
|---|---|
| B1 compaction vs live stream | **108 of 109**, no conflict aborts |
| B2 cost to the writer | none measurable; commit gap p50 **30.1 s** against 30 configured |
| B3 write-stop gate | **hard stop, deadlocks, invisible, and DROP hangs** |
| B4 exactly-once | **not attributable** — the test has no power for an upsert sink |
| B5 expiration / manifest rewrite | **no observable effect**; catalog forbids deletes anyway |

## Unanswered, with conditions

- **`compaction.type = 'full'`** was not measured. Condition: a second
  18-minute window with that mode and nothing else changed.
- **Whether compaction clears a backlog over a longer window.** 18 minutes shows
  a flat net, not what an hour would do.
- **Whether snapshot expiration would work against a catalog that permits
  deletes.** Condition: `push-s3-delete-disabled: false` on the warehouse.
- **Whether the dedicated compactor interferes with streaming when co-located**,
  which is the vendor's stated reason for the separate node. Condition: a
  deployment where the compactor shares a process with compute, which
  `--compactor-mode dedicated-iceberg` by definition does not.
- **The exact `required_parallelism` formula.** Observed 16 with seven sinks and
  fitting under 12 with four; the function of sinks, files and partitions was
  not derived.
