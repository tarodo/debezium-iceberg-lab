# Can a lake outage stall the source through Flink CDC?

**2026-08-19.** Branch `source-survival`, the Flink CDC cell. Executed output; the
commands that produced each number are next to it. This closes the row the
[source-survival note](2026-08-18-source-survival.md) left *unanswered* in its
measurement 1 table.

The chain under test is **Egor Kuts's** first horn, applied to the transport
whose documentation points the other way from RisingWave's result:

> Flink Postgres CDC will only update the LSN in the Postgres slot when the
> checkpoint is completed. — Apache Flink CDC FAQ

lake unreachable → sink commit fails → checkpoint does not complete → LSN not
committed → `confirmed_flush_lsn` stops → `catalog_xmin` stops → autovacuum
cannot advance the catalog freeze horizon. On four slots at once, because Flink
CDC holds one per table.

## The answer

| | |
|---|---|
| **Did checkpoints keep completing while the catalog was down?** | **No.** One more completed (15 s in), then none for the remaining 9 min 40 s. 18 Flink restarts, 68 restores from the same checkpoint, 20 checkpoints that could not even be triggered |
| **Did the slots keep moving?** | **No.** All four confirmed their LSN on that last checkpoint and never again until the catalog returned |
| **Time-to-first-harm** | **15 seconds** — the completion of the one checkpoint already in flight. After it, `catalog_xmin` age climbed on all four slots at the generator's transaction rate, 20 → ~400 in ten minutes |
| **RisingWave, same procedure, 2026-08-18** | none observed at ten minutes; `catalog_xmin` age 29–51 throughout |
| **Recovery** | Self-healing, no operator action, **0 duplicate live rows**, but uneven: one slot back in 85 s, three in 176 s, and their `catalog_xmin` ages only in 207–237 s |
| **Healthy cost, legacy path** | `catalog_xmin` age p50 19–31, max 57–75, per slot; the LSN sits 0–1 checkpoint behind |
| **Healthy cost with `scan.lsn-commit.checkpoints-num-delay = 3`** (incremental path only) | roughly **three times** that — `catalog_xmin` age p50 76–96, max 127–142, the LSN 3–4 checkpoints behind — and 90 s more on every recovery. Delay 0 is the tightest of the three: p50 17, max 29–32 |
| **The four-slot multiplier** | the outage pins all four together; recovery is where they diverge, and the slowest one decides when the horizon clears |

So the documented mechanism is real, and the stand measured it end to end on
the transport that is the reference implementation for Iceberg. A ten-minute
catalog outage does not hurt a Postgres at stock thresholds — 400 transactions
of freeze age against a 200 000 000 limit — but the chain is live from the
first checkpoint that cannot be followed by a commit, and it stays live for
exactly as long as the lake is gone.

## Where this ran, and why that is a deviation

The brief said `postgres-source`, observed and not damaged. Two facts on the
stand made that impossible without damaging something else:

- `postgres-source` ships `max_replication_slots = 4`, and Flink CDC needs all
  four (the flink-cdc note's measurement 6).
- RisingWave's `rw_slot` was live on it when this task started, and the
  RisingWave cell is already published. Dropping another transport's slot is
  what the `flink-cdc` branch had to do to start at all; it is not this task's
  call to make twice.

So the job ran against **`postgres-survival` (5435)** — same image, same
generator at the same `DATAGEN_INTERVAL_SECONDS=2`, `max_replication_slots = 10`
— with two of that instance's lab leftovers put back to stock first:
`max_slot_wal_keep_size` from M5's `64MB` to `-1` (a restart, so horn two
cannot interfere with this measurement), and the invalidated `horn2_slot`
dropped. The lowered freeze thresholds that instance carries do not enter here:
ten minutes of outage is ~400 XIDs against `autovacuum_freeze_max_age =
100000`. Every number below is from `postgres-survival`, and the RisingWave
numbers it is compared with are from `postgres-source`.

## Versions, and nothing under emulation

| | |
|---|---|
| Flink | 1.20.5 (`flink:1.20-java17`) |
| Flink CDC | `flink-sql-connector-postgres-cdc-3.6.0-1.20`, Debezium 1.9.8.Final embedded |
| Iceberg | 1.11.0 (`iceberg-flink-runtime-1.20`) |
| Postgres (`postgres-survival`) | 18.4 |
| Lakekeeper / MinIO | 0.13.1 / RELEASE.2025-07-23 |
| host / images | arm64 / `linux/arm64`, every container |

[`data/2026-08-19-flinkcdc/versions.txt`](data/2026-08-19-flinkcdc/versions.txt)

## The first-hour checks

### Which snapshot path is running — the legacy one, and the knob's path was run too

`job.sql` sets no `scan.incremental.snapshot.enabled`; the 3.6 default is
`false`. The running TaskManager confirms it is the legacy `SourceFunction`:

```
$ docker compose logs flink-taskmanager | grep -o -E "DebeziumSourceFunction|IncrementalSourceReader|..." | sort | uniq -c
  10 DebeziumSourceFunction
   2 DebeziumChangeFetcher
   (no IncrementalSourceReader, PostgresScanFetchTask, PostgresStreamFetchTask)
```

On this path the documented 3-checkpoint LSN delay **does not exist**, while
"commit only on a completed checkpoint" does — and the Debezium engine
configuration the source task prints says exactly how:

```
offset.flush.interval.ms = 9223372036854775807
offset.storage           = org.apache.flink.cdc.debezium.internal.FlinkOffsetBackingStore
heartbeat.interval.ms    = 300000
```

The engine never flushes offsets on its own timer; Flink's
`notifyCheckpointComplete` is the only thing that commits the LSN.
Measurement 5 switches the path on (`'scan.incremental.snapshot.enabled' =
'true'`) so the knob can be measured against itself.

[`first-hour-snapshot-path.txt`](data/2026-08-19-flinkcdc/first-hour-snapshot-path.txt),
[`first-hour-debezium-config.txt`](data/2026-08-19-flinkcdc/first-hour-debezium-config.txt)

### A clean start — fresh slots, snapshot done, checkpoints completing before anything was stopped

The `flink-checkpoints` volume still held the flink-cdc branch's checkpoints
from 2026-08-18 07:39Z, whose slots no longer existed and whose offsets were far
outside 80 MB of retained WAL — the dead-job case the brief warned about. This
run checkpoints into its own subdirectory (`FLINK_CHECKPOINTS_DIR`), writes its
own lake database (`CDC_LAKE_DB`), and its submitter printed the effective SQL:

```
[flinkcdc] effective job sql (host=postgres-survival db=flinkcdc_survival opts=none)
CREATE_REPLICATION_SLOT "flinkcdc_customers" LOGICAL pgoutput      (x4, 09:23:32Z)
Snapshot ended with SnapshotResult [status=COMPLETED ...]         (09:25:23Z)
checkpoints 1, 2, 3 COMPLETED                                      (09:23:57 .. 09:24:57Z)
```

### All four slots, visible and active — the flink-cdc note's "2 of 4" did not reproduce

```
         slot_name         | active | xmin_age | restart_lag | flush_lag
 flinkcdc_customers        | t      |       60 | 203 kB      | 202 kB
 flinkcdc_orders           | t      |       44 | 203 kB      | 81 kB
 flinkcdc_products         | t      |       60 | 203 kB      | 203 kB
 flinkcdc_products_on_hand | t      |       60 | 203 kB      | 203 kB
 walsenders: 4
```

Four slots, four walsenders, all active, and they stayed that way for every
one of the 60 baseline ticks. The flink-cdc branch saw 2 of 4 active with 2
walsenders on `postgres-source`; on this instance the baseline is 4 of 4.

### The state store is not the lake — the check that saved the RisingWave cell, repeated

```
state.backend.type       = hashmap
state.checkpoint-storage = filesystem
state.checkpoints.dir    = file:///flink-checkpoints/source-survival
```

Local disk. Stopping Lakekeeper or MinIO kills the lake and leaves Flink's own
state intact, so the outage results below are about the lake and nothing else.

### The checkpoint configuration in force

| | value | default |
|---|---|---|
| `execution.checkpointing.interval` | **30 s** | none (off) |
| `execution.checkpointing.mode` | **exactly_once** | exactly_once |
| `externalized-checkpoint-retention` | **RETAIN_ON_CANCELLATION** | none |
| `tolerable-failed-checkpoints` | 0 | 0 |
| checkpoint `timeout` | 600 s | 600 s |
| `max_concurrent` / `min_pause` | 1 / 0 | 1 / 0 |
| restart strategy | exponential-delay, 1 s → 1 min, ×1.5, jitter 0.1 | the default when checkpointing is on and nothing is configured |
| `state.checkpoints.num-retained` | **5** | 1 |

The two that read M2: `tolerable-failed-checkpoints = 0` means one failed
checkpoint fails the job, and the restart strategy's 1-minute cap is what the
recovery clock below is made of.
[`first-hour-checkpoint-config.txt`](data/2026-08-19-flinkcdc/first-hour-checkpoint-config.txt)

## Measurement 1 — the healthy baseline, per slot

Ten minutes, 10-second interval, nothing stopped.
[`dq/cdc_watch.py`](../../dq/cdc_watch.py) wraps
[`dq/survival_watch.py`](../../dq/survival_watch.py)'s sampler unchanged and
adds the Flink REST checkpoint state to the same tick, so the two curves are on
one clock by construction.

```
$ docker compose run --rm verify python cdc_watch.py --dsn ...postgres-survival... watch --minutes 10 --interval 10 --out m1-baseline.jsonl
$ docker compose run --rm verify python cdc_watch.py summarize m1-baseline.jsonl
window 09:26:17Z .. 09:36:21Z  (10.1 min, 60 ticks)
checkpoints: completed 5 -> 25 (+20), failed +0, restarts 0, end-to-end ms min/p50/max 276/446/6238
per slot (min/p50/max over the window; flush and restart lag in kB, xmin in transactions):
  flinkcdc_customers         flush  1/39/125   restart  10/93/320   xmin_age  6/19/57   active 60/60
  flinkcdc_orders            flush  1/66/222   restart  9/131/439   xmin_age  7/30/70   active 60/60
  flinkcdc_products          flush  2/65/245   restart  9/111/320   xmin_age  9/25/57   active 60/60
  flinkcdc_products_on_hand  flush  1/71/377   restart  9/142/456   xmin_age  9/31/75   active 60/60
walsenders 4/4/4
```

**Twenty checkpoints in ten minutes, all completed, none failed**, and the slot
quantities oscillate with them. How many checkpoints behind the LSN sits is
derivable from the same file:

```
since last completed checkpoint      customers   orders   products   products_on_hand   (median flush lag)
 0..10 s (n=19)                           9 kB    20 kB      34 kB              38 kB
10..20 s (n=21)                          45 kB    66 kB      65 kB              71 kB
20..30 s (n=19)                          58 kB    99 kB      74 kB             110 kB
```

The LSN is confirmed once per completed checkpoint and nowhere else, so on the
legacy path the slot sits **between 0 and 1 checkpoint behind, never more**.

**Against RisingWave's 29–51:** Flink CDC's healthy `catalog_xmin` age band is
comparable and slightly lower at the median (19–31 per slot) with a higher
ceiling (57–75), because it confirms once per 30 s checkpoint where RisingWave
confirms on its own 30 s cadence. That is the price when everything works, and
it is small. The price when the lake is gone is the next section.

[`m1-baseline.jsonl`](data/2026-08-19-flinkcdc/m1-baseline.jsonl),
[`m1-baseline-summary.txt`](data/2026-08-19-flinkcdc/m1-baseline-summary.txt),
[`m1-lag-vs-checkpoint.txt`](data/2026-08-19-flinkcdc/m1-lag-vs-checkpoint.txt)

## Measurement 2 — catalog down for ten minutes, the decisive cell

Same shape as the RisingWave cell and the same way of stopping it:
[`flink-cdc/outage-cell.sh`](../../flink-cdc/outage-cell.sh) watches for 60 s,
`docker compose stop lakekeeper`, ten minutes, `docker compose start
lakekeeper`, four more minutes. Interval 10 s (the RisingWave cell sampled every
30 s; finer here because the question is checkpoint-granular).

### The two curves on one clock

```
                 job        checkpoints                    customers        orders           products         products_on_hand
09:37:17  RUNNING     ok=27 fail=0  last=#27@09:36:57    f=65k  x=16 A    f=97k  x=36 A    f=57k  x=36 A    f=84k  x=16 A
          --- 09:37:48Z lakekeeper stopped ---
09:37:56  RUNNING     ok=28 fail=0  inprog=1             f=56k  x=24 A    f=56k  x=34 A    f=49k  x=24 A    f=97k  x=24 A
09:38:07  RESTARTING  ok=29 fail=0  last=#29@09:38:02    f=20k  x=11 A    f=58k  x=39 A    f=20k  x=11 A    f=110k x=29 A
09:38:33  RESTARTING  ok=29 fail=1  restarts=2           f=76k  x=23 -    f=115k x=51 -    f=77k  x=23 -    f=166k x=41 -
09:40:15  RESTARTING  ok=29 fail=5  restarts=10          f=253k x=72 -    f=292k x=81 -    f=254k x=72 -    f=344k x=90 -
09:42:49  RESTARTING  ok=29 fail=10 restarts=12          f=710k x=148 -   f=749k x=157 -   f=711k x=148 -   f=801k x=166 -
09:45:23  RESTARTING  ok=29 fail=15 restarts=15          f=1.0M x=226 -   f=1.1M x=235 -   f=1.0M x=226 -   f=1.1M x=244 -
09:47:24  RESTARTING  ok=29 fail=18 restarts=17          f=1.4M x=286 -   f=1.5M x=295 -   f=1.4M x=286 -   f=1.5M x=304 -
          --- 09:47:51Z lakekeeper back ---
09:48:56  RUNNING     ok=29 fail=20 restarts=18          f=1.6M x=332 -   f=1.6M x=341 -   f=1.6M x=332 A   f=1.7M x=350 -
09:49:26  RUNNING     ok=30         last=#30@09:49:11    f=1.6M x=347 -   f=1.7M x=356 -   f=20k  x=337 A   f=1.7M x=365 -
09:50:27  RUNNING     ok=32         last=#32@09:50:11    f=1.8M x=377 -   f=1.8M x=386 -   f=99k  x=38  A   f=1.9M x=395 -
09:50:57  RUNNING     ok=33         last=#33@09:50:41    f=43k  x=382 A   f=88k  x=392 A   f=62k  x=22  A   f=266k x=392 A
09:51:27  RUNNING     ok=34         last=#34@09:51:11    f=70k  x=16  A   f=113k x=407 A   f=71k  x=16  A   f=97k  x=16  A
09:51:58  RUNNING     ok=35         last=#35@09:51:41    f=84k  x=21  A   f=167k x=31  A   f=155k x=21  A   f=105k x=21  A
```
(`f` = `confirmed_flush_lsn` lag, `x` = `catalog_xmin` age, `A`/`-` = slot active;
full series in
[`m2-catalog-down.jsonl`](data/2026-08-19-flinkcdc/m2-catalog-down.jsonl),
[`m2-catalog-down-summary.txt`](data/2026-08-19-flinkcdc/m2-catalog-down-summary.txt))

**Checkpoints stopped completing fifteen seconds after the catalog went down,
and the slots stopped moving at the same moment.** Checkpoint #29, already in
flight, completed at 09:38:02; every slot confirmed its LSN on it; then nothing
completed for the remaining 9 min 40 s of the outage. In that window
`catalog_xmin` age climbed 11 → 387 on `customers`, 39 → 412 on `orders`, 11 →
357 on `products`, 29 → 400 on `products_on_hand` — the generator's
transaction rate, which is the regime measurement 8's rate metric calls
"pegged". `confirmed_flush_lsn` lag grew to 1.6–1.9 MB per slot. `active` was
false on all four for the whole outage: every restart attempt tore the
replication connections down.

**Time-to-first-harm, in the RisingWave cell's form: 15 seconds, on all four
slots.** RisingWave's was *none observed at ten minutes*.

### Why — the sequence, verbatim from the TaskManager

```
09:38:03,708 IcebergFilesCommitter  Checkpoint 29 completed. Attempting commit.               (x4)
09:38:04,398 IcebergFilesCommitter  Committing rowDelta for checkpoint 29 to table lake.flinkcdc_survival.customers ...
09:38:05,252 Task  IcebergFilesCommitter -> IcebergSink lake.flinkcdc_survival.customers: Writer (1/1)#0 switched from RUNNING to FAILED
org.apache.iceberg.exceptions.RESTException: Error occurred while processing GET request
	at org.apache.iceberg.flink.sink.IcebergFilesCommitter.commitUpToCheckpoint(IcebergFilesCommitter.java:278)
	at org.apache.iceberg.flink.sink.IcebergFilesCommitter.notifyCheckpointComplete(IcebergFilesCommitter.java:240)
Caused by: java.net.UnknownHostException: lakekeeper
```

The checkpoint itself never touches the catalog — data files and the manifest
go to MinIO, state goes to local disk — so it **completes**, and the Debezium
source commits the LSN in its own `notifyCheckpointComplete`. The Iceberg
commit runs in the sink's `notifyCheckpointComplete`, one second later, and
that is where the catalog is needed. So the brief's two outcomes were both
half right: the in-flight checkpoint completed and the slot advanced on it, and
then the commit failure took the job down and no later checkpoint could start.

From then on the loop is this — 18 job restarts, 68 region restores, in ten minutes:

```
JobMaster              3 tasks will be restarted to recover the failed task ...   (region failover, per table)
CheckpointCoordinator  Restoring job ... from Checkpoint 29 ... chk-29
IcebergFilesCommitter.initializeState -> TableLoader.open -> RESTCatalog.initialize -> GET /v1/config
Caused by: java.net.UnknownHostException: lakekeeper
CheckpointFailureManager  Failed to trigger checkpoint ... Not all required tasks are currently running   (x20)
```

The committer loads the catalog in `initializeState`, so with the catalog gone
no region ever reaches a state a checkpoint can be triggered in. The twenty
"failed" checkpoints are the coordinator trying every 30 s and aborting.
[`m2-first-failure.txt`](data/2026-08-19-flinkcdc/m2-first-failure.txt),
[`m2-exception.txt`](data/2026-08-19-flinkcdc/m2-exception.txt),
[`m2-jobmanager-timeline.txt`](data/2026-08-19-flinkcdc/m2-jobmanager-timeline.txt)

### What the measurement 8 metric would have shown

`src_pg_slot_catalog_xmin_age_rate`: ≈0 for the baseline ten minutes, ≈0.5/s
from 09:38:03 until each slot's recovery (376 transactions over 780 s on
`customers`). The note's claim that the rate is flat when healthy and pegged
when not holds here on all four slots simultaneously.

## Measurement 3 — not run, by the brief's own rule

Measurement 2 showed harm, so the one-hour cell and the MinIO-stopped cell were
skipped: the answer is in hand. They stay unanswered with their condition in the
main note. The one observation worth recording for whoever runs the MinIO kind:
the checkpoint's own writes go to MinIO, so that outage is expected to fail the
checkpoint itself rather than the commit after it, which would remove even the
15-second grace above.

## Measurement 4 — recovery

[`m4-recovery-timeline.txt`](data/2026-08-19-flinkcdc/m4-recovery-timeline.txt),
computed from the M2 series:

```
catalog back 09:47:51Z
                           active again   flush lag <300 kB   catalog_xmin age <60
flinkcdc_products              +55 s           +85 s               +146 s
flinkcdc_customers            +166 s          +176 s               +207 s
flinkcdc_products_on_hand     +166 s          +176 s               +207 s
flinkcdc_orders               +166 s          +176 s               +237 s
job RUNNING again +55 s; Flink restarts 18, same job id, no resubmission
```

**Nothing needed a restart by hand.** Flink's exponential-delay strategy was at
its one-minute cap, so the first attempt after the catalog returned came 53 s
later and succeeded. The backlog drained: every table's last Iceberg commit
was the current checkpoint six minutes later, and the resumed checkpoints —
exactly the case the exactly-once claim covers — produced **0 duplicate live
rows by key** on all four tables:

```
$ docker compose run --rm verify python cdc_rows.py --dsn ...postgres-survival... --db flinkcdc_survival
table                source     lake  distinct   dup  snapshots  last commit (UTC)
customers              6905     6902      6902     0         32  09:53:11
products                  9        9         9     0         31  09:53:11
products_on_hand          9        9         9     0         25  09:52:11
orders                 2264     2264      2264     0         31  09:53:11
```
(`customers` 6905 vs 6902 is ten seconds of generator inserts since the last
checkpoint — lag, not loss.)
[`m4-recovery-rows.txt`](data/2026-08-19-flinkcdc/m4-recovery-rows.txt)

### Three of four sources sat idle for 110 s with the job RUNNING

The slot-to-slot gap above is not noise. After the restore, `products` began
streaming within a second; `customers`, `orders` and `products_on_hand` did
not start until 09:50:35, and the TaskManager says why:

```
09:48:44  Metrics  Unable to register metrics as an old set with the same name exists, retrying in PT5S (attempt 1 out of 12)   (x3)
...       (every 5 s, twelve attempts)
09:49:39  Metrics  Failed to register metrics MBean, metrics will not be available                                               (x3)
09:49:39  Metrics  Unable to register metrics as an old set with the same name exists, retrying in PT5S (attempt 1 out of 12)   (x3)
...
09:50:35  Metrics  Failed to register metrics MBean, metrics will not be available                                               (x3)
09:50:35  ChangeEventSourceCoordinator  Starting streaming                                                                        (x3)
```

Eighteen restarts in one JVM left Debezium MBeans behind that the next engine
instance could not register over; Debezium 1.9.8 retries 12 × 5 s for each of
its two metric sets before giving up and going on. Flink reported RUNNING and
completed checkpoints #30–#32 throughout, with three of four sources emitting
nothing. **A monitor watching the job state, or the checkpoint counter, would
have called the recovery complete 110 s before three of the four slots moved.**
[`m4-late-sources.txt`](data/2026-08-19-flinkcdc/m4-late-sources.txt)

### `catalog_xmin` clears one confirm later than the flush

On every slot the flush lag collapsed on the first checkpoint after its source
streamed again, and `catalog_xmin` age came down only on the *next* one (30 s
later; `orders` needed two). That is Postgres, not Flink: a slot's
`catalog_xmin` advances to a candidate set while decoding, and the candidate is
applied when the client next confirms past it. After a long stall the first
confirm applies a stale candidate and the second the current one. Another
reason the two quantities are never collapsed in this series — they recover on
different clocks even when nothing is wrong with either.

## Measurement 5 — the knob, on the path where it exists

The legacy path has no LSN delay. The incremental path does, and it is
available in this connector, so measurement 2 was run twice more with
`'scan.incremental.snapshot.enabled' = 'true'` and
`scan.lsn-commit.checkpoints-num-delay` at its default **3** and at **0**.
Same job, same instance, its own lake database per variant, fresh slots each
time, no resume (the job graph changes with the path).

### The path costs four more slots before it starts

```
CREATE_REPLICATION_SLOT "flinkcdc_customers_0"  LOGICAL pgoutput     (and _orders_0, _products_0, _products_on_hand_0)
PostgresScanFetchTask  Execute backfillReadTask for split ... with slot name flinkcdc_products_0
PostgresTaskContext    Connector has enabled automated replication slot removal upon restart (slot.drop.on.stop = true) ...
```

The incremental snapshot's backfill phase creates a **second slot per table**,
dropped when the backfill ends: eight slots at once for four tables. On the
stock `postgres-source` with `max_replication_slots = 4` this path cannot
start at all. Another line for this tool's price list, and a reason the legacy
path is what the stand — and, by default, everyone — runs.
[`m5-inc3-first-hour.txt`](data/2026-08-19-flinkcdc/m5-inc3-first-hour.txt)

### What the delay costs, healthy — the lag roughly triples

Eight-minute baselines, same instrument, same 10 s interval, per slot
(min/p50/max; flush lag in kB, `catalog_xmin` age in transactions):

| path, delay | flush lag, customers | flush, orders | flush, products | flush, products_on_hand | `catalog_xmin` age, four slots |
|---|---|---|---|---|---|
| legacy (M1) | 1/39/125 | 1/66/222 | 2/65/245 | 1/71/377 | p50 19–31, max 57–75 |
| incremental, **delay 3** (default) | **141/270/412** | **143/281/500** | **143/295/434** | **141/273/469** | **p50 76–96, max 127–142** |
| incremental, **delay 0** | 1/30/123 | 1/39/123 | 1/39/123 | 0/39/123 | p50 17, max 29–32 |

Sixteen checkpoints completed in each window, none failed. With the default
delay the LSN sits **three to four checkpoints behind** instead of zero to one —
the minimum flush lag never drops below ~140 kB, where the other two paths
touch 1 kB after every checkpoint — and the `catalog_xmin` age sawtooth runs
36 → 142 with a two-minute period instead of 7 → 32 with a thirty-second one.
Against RisingWave's 29–51 band, delay 3 is roughly three times the healthy
freeze-age exposure; delay 0 is under it.
[`m5-inc3-baseline-summary.txt`](data/2026-08-19-flinkcdc/m5-inc3-baseline-summary.txt),
[`m5-inc0-baseline-summary.txt`](data/2026-08-19-flinkcdc/m5-inc0-baseline-summary.txt)

### Under the outage, the path does not change the answer, and the delay shows up twice more

Both variants were put through the same ten-minute catalog outage
([`m5-inc3-catalog-down.jsonl`](data/2026-08-19-flinkcdc/m5-inc3-catalog-down.jsonl),
[`m5-inc0-catalog-down.jsonl`](data/2026-08-19-flinkcdc/m5-inc0-catalog-down.jsonl)):

| | legacy (M2) | incremental, delay 3 | incremental, delay 0 |
|---|---|---|---|
| last checkpoint completed after the catalog went down | #29, +15 s | #21, +13 s | #20, +3 s |
| checkpoints completed in the rest of the outage | 0 | 0 | 0 |
| Flink restarts / restores | 18 / 68 | 18 / 72 | 19 / 76 |
| peak `catalog_xmin` age, per slot | 387 / 412 / 357 / 400 | 389 / 420 / 410 / 410 | 345 / 345 / 345 / 345 |
| job RUNNING again after the catalog returned | +55 s | +16 s | +59 s |
| all four sources streaming again | +166 s (three waited 110 s on MBeans) | **+16 s** (three), +28 s (one) | +59 s |
| flush lag back under 300 kB | +85 s / +176 s | **+140 s** (three checkpoints with no LSN movement first) / +171 s | **+79 s**, all four |
| `catalog_xmin` back in the path's healthy band | +146 s / +207 s / +237 s | +170 s (one slot) / **+253 s** (three) | **+110 s**, all four |
| duplicate live rows by key, after | 0 | 0 | 0 |

**The outage answer is the same on every path: the checkpoint in flight
completes, the slots confirm on it, and nothing moves again until the catalog
is back.** The knob does not touch that, because what stops the slot is the
commit *after* the checkpoint failing and the committer's `initializeState`
needing the catalog on every restore — neither is a source-side setting.

What the delay does on recovery is visible in the delay-3 column: the job was
RUNNING and all four sources streaming 16–28 s after the catalog returned, then
checkpoints #22, #23 and #24 completed and **the slots did not move on any of
them**; the LSN first advanced on #25, +140 s. That is the delay doing exactly
what it says — the first three checkpoints after a restore commit nothing, so
earlier offsets stay reachable — and it is 90 s added to every recovery, with
the `catalog_xmin` clear-out trailing by another two minutes on three of four
slots.

What it buys is not measurable in this cell and is worth stating plainly: the
delay exists so that a job restored from an *older* retained checkpoint (the
stand keeps five) still finds its LSN in the slot. On the legacy path and at
delay 0, the slot is confirmed up to the latest checkpoint, and a restore from
chk-N−2 would ask Postgres for a position it has already released. Nothing in
this task restored from anything but the latest checkpoint, so the protection
was never exercised — only its price was.

And one thing the path changed that the knob did not: **the incremental
source's engine restarted clean**. No `Unable to register metrics` retries, all
four sources streaming within 16 s, where the legacy path's three-of-four sat
idle for 110 s. Same Debezium 1.9.8 inside; a different lifecycle around it.
[`m5-inc3-recovery-timeline.txt`](data/2026-08-19-flinkcdc/m5-inc3-recovery-timeline.txt),
[`m5-inc0-recovery-timeline.txt`](data/2026-08-19-flinkcdc/m5-inc0-recovery-timeline.txt)

## Measurement 6 — the four-slot multiplier, per slot

Every figure above is per slot, and the four tell the same story at different
speeds:

| | customers | orders | products | products_on_hand |
|---|---|---|---|---|
| healthy `catalog_xmin` age p50 / max | 19 / 57 | 30 / 70 | 25 / 57 | 31 / 75 |
| outage: last LSN confirm | 09:38:02 | 09:38:02 | 09:38:02 | 09:38:02 |
| outage: peak `catalog_xmin` age | 387 | 412 | 357 | 400 |
| outage: peak flush lag | 1.85 MB | 1.89 MB | 1.61 MB | 1.94 MB |
| recovery: flush lag back | +176 s | +176 s | **+85 s** | +176 s |
| recovery: `catalog_xmin` back | +207 s | **+237 s** | +146 s | +207 s |
| left behind when the job is cancelled | yes, `active=f` | yes | yes | yes |

**The outage pins all four together** — they stop on the same checkpoint and
climb at the same rate, so in the outage phase four slots do not make the
horizon worse than one would. **Recovery is where they diverge**, by a factor of
two, and because `catalog_xmin` is a database-wide horizon the *slowest* slot is
the one that matters: the catalog freeze horizon cleared at +237 s, not +146 s.
Four slots are four chances to be the slow one — here through a metrics
registration timeout that hit three of them and spared one by luck of ordering.

And as the flink-cdc note found: cancelling the job leaves all four slots
behind, inactive, still holding their positions
([`m6-slots-after-cancel.txt`](data/2026-08-19-flinkcdc/m6-slots-after-cancel.txt)).
They were dropped by hand between variants.

## Also recorded

- **Versions** and the absence of emulation: above.
- **The exact checkpoint configuration**, with defaults: above.
- **Whether the sources were left clean — yes, and proven.** At the end the
  three jobs are `CANCELED`, the four slots the last one left behind were
  dropped by hand, `flinkcdc_pub` dropped, `postgres-survival` back to 0 slots
  and 0 publications at stock `max_slot_wal_keep_size = -1`; `postgres-source`
  holds exactly the one row it held at the start, RisingWave's `rw_slot`,
  active, age 44 ([`cleanup.txt`](data/2026-08-19-flinkcdc/cleanup.txt)).
  The Flink containers are stopped.
- **The JSONL time series**: every cell under
  [`data/2026-08-19-flinkcdc/`](data/2026-08-19-flinkcdc/).

## Deviations

1. **`postgres-survival`, not `postgres-source`.** Reason and consequence
   above. The comparison with RisingWave is procedure-for-procedure and
   generator-for-generator, not instance-for-instance.
2. **Two lab leftovers on `postgres-survival` were returned to stock** before
   the cell: `max_slot_wal_keep_size` `64MB → -1` and the dead `horn2_slot`
   dropped. Both were M5's of the main note, already recorded.
3. **Sampling interval 10 s** against the RisingWave cell's 30 s. The
   ten-minute duration, the stop/start procedure and the four-minute tail are
   the same.
4. **Measurement 3 skipped**, per the brief, because measurement 2 showed
   harm.
5. **Measurement 5's baselines are eight minutes, not ten.** The knob's cost
   shows within three checkpoints; the time went to running both variants
   through the full outage shape.
6. **The stand gained four small pieces**, none of which change the flink-cdc
   job by default: three `CDC_*` substitutions and `FLINK_CHECKPOINTS_DIR` in
   the submitter and compose, `flink-cdc/outage-cell.sh`, `dq/cdc_watch.py`
   (with `tests/test_cdc_watch_unit.py`) and `dq/cdc_rows.py`. `job.sql` is
   untouched.

## Credit

The chain under test is **Egor Kuts's**, from the public thread under the
2026-08-06 post. The split between an outage that is slow and one that is dead
— which is why measurement 3 names the MinIO kind separately, and why the
Lakekeeper kind got a fifteen-second grace it would not — is **Deniz Öz's**.
