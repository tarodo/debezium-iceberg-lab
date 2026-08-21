# Does a lake outage destroy the source?

**2026-08-18.** Branch `source-survival`. Executed output; the commands that
produced each number are next to it.

This task exists because of one comment, and it is the strongest technical
objection the series has received. **Egor Kuts**, under the 2026-08-06 post:

> The lake outage can destroy your source. Slow/dead peer in postgres would stop
> vacuum and eventually reject new transactions to prevent the wrap arround. At
> another hand if you set max keep bytes size, you would need to resnapshot
> everything. Kafka is a super reliable buffer to address this problem.

A companion report covers what it cost to run this, which part of the brief
turned out unreachable, and why a measurement was abandoned:
[implementation report](../reports/2026-08-18-source-survival-implementation.md).

## What this run establishes

| | answer |
|---|---|
| **Horn one** — does a stalled slot really stop vacuum and climb toward wraparound? | **Yes, proven end to end.** The catalog freeze age tracks the slot's `catalog_xmin` value for value; autovacuum ran 17 times and moved it by zero; Postgres reached its failsafe phase |
| **The refusal itself** | **Not reachable on this stand**, and not faked. The stop limit is not configurable and needs ~2.1 × 10⁹ XIDs. Arithmetic below |
| **Horn two** — the `max_slot_wal_keep_size` trade | **Worse than described.** Not a slide through warning stages: `reserved → lost` in one step, five seconds, one log line |
| **The third option Egor's dilemma does not name** | **Measured.** A transport that buffers internally keeps the slot advancing through a ten-minute catalog outage with no source-side harm at all |
| **The transport whose docs point the other way — Flink CDC** (2026-08-19, [its own note](2026-08-19-flink-cdc-source.md)) | **The chain is real, measured end to end.** Checkpoints stopped completing 15 s into a ten-minute catalog outage and all four slots stopped with them; `catalog_xmin` age climbed 20 → ~400 at the generator's rate. Self-healing afterwards, 0 duplicates — but three of four slots took 3½ minutes to clear |
| **Recovery** | Dropping the slot released 900 000 of accumulated freeze age in **31 seconds** |

## This task breaks the series contract, on purpose

Reaching the end state needs Postgres settings changed, so it runs on its own
instance and never on the `postgres-source` the comparison labs share.

| | `postgres-source` (shared) | `postgres-survival` (this task) |
|---|---|---|
| port | 5433 | **5435** |
| role here | **observed only**, never damaged (M1, M2) | driven to failsafe (M4, M5) |

`5434` was taken by an unrelated container on this host, hence 5435.

### Settings changed, with their defaults

| setting | stock | here | factor |
|---|---|---|---|
| `autovacuum_freeze_max_age` | 200 000 000 | 100 000 | **2000×** |
| `vacuum_freeze_min_age` | 50 000 000 | 10 000 | 5000× |
| `vacuum_freeze_table_age` | 150 000 000 | 50 000 | 3000× |
| `vacuum_failsafe_age` | 1 600 000 000 | 800 000 | 2000× |
| `max_slot_wal_keep_size` | −1 (unlimited) | −1, then **64 MB** for M5 | — |
| `max_replication_slots` / `max_wal_senders` | 10 / 10 | 10 / 10 | unchanged |

**Route to the end state: lowered thresholds *plus* synthetic XID burn**, and
both are named next to every figure. Neither alone was enough — the thresholds
make the chain reachable, the burn makes it reachable *today*. At
`DATAGEN_INTERVAL_SECONDS=2` the stand burns ~43 200 transactions a day, so even
the lowered 800 000 would take nineteen days.

Every number from `postgres-survival` is a **proof that the chain exists**, not
a rate anyone would observe.

## The four first-hour checks

Each one can silently void the run, and each has bitten this series once.

### 1. The state store must not share storage with the lake — **it does not**

RisingWave persists checkpoints to Hummock. On this stand:

```
$ SHOW parameters;
state_store | hummock+fs:///root/.risingwave/state_store | URL for the state store
```

**Local filesystem, not the lake's MinIO.** So `docker compose stop minio` kills
the lake without touching RisingWave's own state store, and its outage results
are not void. Had this been `hummock+s3://` against the same MinIO, every
RisingWave cell below would have had to be discarded.

### 2. How the end state is reached — stated, not blurred

See the table above: lowered thresholds **and** synthetic burn, both named.

### 3. Which slot columns Postgres 18.4 exposes — **all four**

```
slot_name, plugin, slot_type, datoid, database, temporary, active, active_pid,
xmin, catalog_xmin, restart_lsn, confirmed_flush_lsn, wal_status, safe_wal_size,
two_phase, two_phase_at, inactive_since, conflicting, invalidation_reason,
failover, synced
```

`wal_status`, `safe_wal_size`, `conflicting` and `invalidation_reason` are all
present, so horn two is measurable as designed. `inactive_since` is a bonus and
is what makes an abandoned slot's age directly readable.

### 4. `dq/source_metrics.py` was not enough — [`dq/survival_watch.py`](../../dq/survival_watch.py) closes the three gaps

- **Point samples → a time series.** The shape over an outage is the result, so
  this writes JSONL.
- **Wrong grain → `age(relfrozenxid)` per catalog relation.** What a pinned
  `catalog_xmin` blocks is vacuum on `pg_class`, `pg_attribute`, `pg_type`,
  `pg_index`. Per-database `age(datfrozenxid)` is the aggregate and moves later.
- **No vacuum visibility → `pg_stat_progress_vacuum` and the autovacuum
  counters**, so "vacuum was blocked" is an observation rather than an inference.

**`restart_lsn`, `confirmed_flush_lsn` and `catalog_xmin` are kept separate
throughout and never collapsed into "slot lag".** They pin different things:
`restart_lsn` is the disk risk, `catalog_xmin` is the vacuum and wraparound
risk. Egor's argument is about the second, and collapsing them loses the
distinction the task exists to measure.

## Measurement 4 — the chain, driven to its end state

A logical slot created and never advanced, then 900 000 XIDs burned.

### The catalog freeze horizon is locked to the slot

```
14:10:35  dead_slot active=f restart=41.3MB flush=41.3MB xmin_age=900016  catalog_relfrozen=900239
14:10:56  dead_slot active=f restart=43.3MB flush=43.3MB xmin_age=900026  catalog_relfrozen=900026
14:11:16  dead_slot active=f restart=43.5MB flush=43.5MB xmin_age=900036  catalog_relfrozen=900036
14:11:36  dead_slot active=f restart=43.5MB flush=43.5MB xmin_age=900045  catalog_relfrozen=900045
...
14:16:37  dead_slot active=f restart=43.7MB flush=43.7MB xmin_age=900197  catalog_relfrozen=900197
```

**Value for value.** The oldest catalog relation's freeze age is not merely
correlated with the slot's `catalog_xmin` age — it equals it, sample after
sample. That is the mechanism Egor named, and it is the whole of horn one.

### Autovacuum ran, and moved nothing

```
   relname    | autovacuum_count | frozen_age
--------------+------------------+------------
 pg_attribute |               17 |     900219
 pg_class     |               17 |     900219
 pg_index     |               17 |     900219
 pg_type      |               17 |     900219
```

**Seventeen autovacuum passes per catalog table, horizon unchanged.** This is
why the check had to be `pg_stat_all_tables` and not an inference: "vacuum is
not running" and "vacuum is running and cannot help" look identical from the
outside, and only the second one is true.

### The failsafe phase, verbatim

```
LOG:      automatic aggressive vacuum to prevent wraparound of table
          "postgres.pg_toast.pg_toast_3350": index scans: 0
          index scan bypassed by failsafe: 0 pages from table (100.00% of total) ...
WARNING:  bypassing nonessential maintenance of table "postgres.pg_toast.pg_toast_3350"
          as a failsafe after 0 index scans
HINT:     Close open transactions soon to avoid wraparound problems.
```

Postgres escalated to aggressive anti-wraparound vacuum and then to failsafe
mode, exactly as the chain predicts.

### The refusal itself is **not reachable here**, and the arithmetic says why

```
autovacuum_freeze_max_age = 100000        (lowered, 2000x)
vacuum_failsafe_age       = 800000        (lowered, 2000x)
xid stop limit            = 2147483647 - 3000000 = 2144483647   NOT CONFIGURABLE
```

Lowering `autovacuum_freeze_max_age` and `vacuum_failsafe_age` changes when
*vacuum* escalates. It does **not** move the point at which Postgres refuses new
transactions: that is `xidStopLimit`, fixed at 2³¹ − 3 × 10⁶. Reaching it needs
~2.1 × 10⁹ XIDs — at this stand's synthetic burn rate, tens of hours; at the
generator's rate, over a century.

**So the definition-of-done line "Measurement 4 contains the verbatim refusal
from Postgres" cannot be satisfied on this stand, and it is reported as
unanswered with its condition rather than simulated.** What is proven is every
link before it: the pin, the blocked vacuum, the escalation, the failsafe.

### Recovery: 31 seconds

```
  dropped at 14:17:23Z
14:17:23  max_catalog_age=900220  datfrozen_age=900220  pg_wal=64 MB  slots=0
14:17:54  max_catalog_age=217     datfrozen_age=217     pg_wal=64 MB  slots=0
14:18:24  max_catalog_age=232     datfrozen_age=232     pg_wal=64 MB  slots=0
```

Nine hundred thousand transactions of accumulated freeze age released in **under
31 seconds**, in a single autovacuum pass.

**WAL was not released with it.** `pg_wal` stayed at 64 MB across the whole
recovery — WAL is reclaimed on checkpoint, not on slot drop. The vacuum risk and
the disk risk recover on different clocks, which is the practical reason for
keeping `catalog_xmin` and `restart_lsn` as separate numbers.

## Measurement 5 — horn two, and it is blunter than the dilemma describes

`max_slot_wal_keep_size = 64MB`, a fresh slot, then WAL generated past the
limit.

```
14:22:35  horn2_slot  wal_status=reserved  safe_wal=72 MB  restart_lag=314 kB  reason=-
14:22:37  horn2_slot  wal_status=reserved  safe_wal=29 MB  restart_lag=44 MB   reason=-
14:22:40  horn2_slot  wal_status=lost      safe_wal=-      restart_lag=-       reason=wal_removed
```

**`reserved → lost` in one step, in five seconds.** The documented intermediate
states `extended` and `unreserved` never appeared: a checkpoint removed the WAL
and the slot was invalidated in the same move.

The only early signal is `safe_wal_size` falling 72 MB → 29 MB, and at this
write rate that warning is **two seconds wide**.

What an operator sees, in full:

```
LOG:  invalidating obsolete replication slot "horn2_slot"
```

One line. Nothing before it.

After invalidation `restart_lsn` is released and the freeze horizon is free
again (`max_catalog_age` 392, against 900 000+ while pinned), so horn two does
exactly what it advertises: it trades the source's safety for the transport's
position. The transport finds out only when it next tries to read.

## Measurement 1 and 2 — where each transport confirms, and what an outage does

`postgres-source` is **observed only** here; nothing in this section damages it.

### RisingWave, catalog down for ten minutes

```
baseline 14:22:5xZ   restart=445 kB  flush=144 kB  xmin_age=47  active=true
--- stopping lakekeeper ---
14:23:5x  restart=..  flush=..   xmin_age=..  active=true
14:30:19  restart=435 kB  flush=215 kB  xmin_age=44  active=true
14:30:50  restart=225 kB  flush=54 kB   xmin_age=30  active=true
14:31:20  restart=343 kB  flush=172 kB  xmin_age=45  active=true
14:32:21  restart=324 kB  flush=165 kB  xmin_age=44  active=true
14:32:51  restart=224 kB  flush=69 kB   xmin_age=29  active=true
--- restarting lakekeeper --- catalog back at 14:33:51Z
14:34:06  restart=240 kB  flush=80 kB   xmin_age=35  active=true
14:36:40  restart=335 kB  flush=179 kB  xmin_age=51  active=true
```

**The slot never stopped advancing.** Ten minutes with the catalog gone, and
`catalog_xmin` age oscillated between 29 and 51 — the same band as before the
outage. `restart_lsn` lag stayed in the hundreds of kilobytes. `active` stayed
true throughout.

**Time-to-first-harm for RisingWave under a catalog outage: none observed at ten
minutes.** This is the third option Egor's dilemma does not name — a transport
that buffers internally rather than confirming against the sink — and it is
measured rather than argued. Sink decoupling is on by default, which is also
what `is_exactly_once` depends on.

The honest limit: ten minutes is the longest cell run. The 1-hour and 4-hour
cells are unanswered, below.

### Flink CDC, catalog down for ten minutes — the other answer

Run on 2026-08-19 with the same procedure, the same interval and the same
generator, on `postgres-survival` rather than `postgres-source` (the shared
source's four-slot budget was held by RisingWave's live `rw_slot`; the
deviation and its consequences are in
[the Flink CDC note](2026-08-19-flink-cdc-source.md)). One process sampled the
Flink checkpoints and the four slots in the same tick:

```
09:37:17  RUNNING     cp ok=27  last=#27@09:36:57    customers f=65k  x=16 A   orders f=97k  x=36 A   products f=57k  x=36 A   poh f=84k  x=16 A
          --- 09:37:48Z lakekeeper stopped ---
09:38:07  RESTARTING  cp ok=29  last=#29@09:38:02    customers f=20k  x=11 A   orders f=58k  x=39 A   products f=20k  x=11 A   poh f=110k x=29 A
09:42:49  RESTARTING  cp ok=29  restarts=12          customers f=710k x=148 -  orders f=749k x=157 -  products f=711k x=148 -  poh f=801k x=166 -
09:47:24  RESTARTING  cp ok=29  restarts=17          customers f=1.4M x=286 -  orders f=1.5M x=295 -  products f=1.4M x=286 -  poh f=1.5M x=304 -
          --- 09:47:51Z lakekeeper back ---
09:49:26  RUNNING     cp ok=30  last=#30@09:49:11    customers f=1.6M x=347 -  orders f=1.7M x=356 -  products f=20k  x=337 A  poh f=1.7M x=365 -
09:51:58  RUNNING     cp ok=35  last=#35@09:51:41    customers f=84k  x=21 A   orders f=167k x=31 A   products f=155k x=21 A   poh f=105k x=21 A
```

**Checkpoints stopped completing fifteen seconds after the catalog went down,
and the slots stopped with them.** The one checkpoint already in flight
completed, every slot confirmed its LSN on it, the Iceberg commit that follows
a completed checkpoint then failed (`UnknownHostException: lakekeeper`), and
from there the job restarted 18 times in ten minutes without ever reaching a
state a checkpoint could be triggered in. `catalog_xmin` age climbed on all
four slots at the generator's transaction rate — the regime measurement 8's
rate metric calls pegged — from ~20 to 357–412.

**Time-to-first-harm for Flink CDC under a catalog outage: 15 seconds, on all
four slots.** RisingWave's, above: none observed at ten minutes. The two
transports sit at the two ends of the mechanism this task was built to
measure, and both numbers are now measured rather than read off a design.

The rest — recovery without operator action and with 0 duplicate live rows,
three of four slots idle for 110 s while Flink reported RUNNING, the healthy
cost per slot against RisingWave's 29–51, the `scan.lsn-commit` delay knob on
the path where it exists, and the four-slot multiplier — is in the Flink CDC
note.

### Lab 1's Debezium Server could not be measured, and the reason is the finding

The other extreme — the transport whose own note records offsets confirmed
**only after the Iceberg commit** — would not start. Thirty-five restarts, and
every one ends the same way:

```
io.debezium.DebeziumException: The connector is trying to read change stream starting at
PostgresOffsetContext [... server='dbz' db='postgres', lsn=LSN{0/6B3F180}, txId=22067,
messageType=UPDATE, timestamp=2026-08-13T18:03:44.066392Z ...],
but this is no longer available on the server.
Reconfigure the connector to use a snapshot mode when needed.
```

Its offset lives in the Iceberg table `cdc.debezium_offsets` and points at
**2026-08-13**, five days back. The WAL is long recycled and the slot is gone,
so the offset is unreachable and the connector refuses to start rather than
re-snapshotting.

**This is the same wall RisingWave hit**, found on the `flink-maintenance`
branch after three days idle, and the same wall `max_slot_wal_keep_size`
deliberately produces in M5. Three independent paths to one state:

| how the offset became unreachable | transport | outcome |
|---|---|---|
| stand idle three days, WAL recycled | RisingWave | retries forever, `errors.max.retries = -1` |
| stand idle five days, WAL recycled | lab 1 Debezium Server | **refuses to start**, 35 restarts |
| `max_slot_wal_keep_size` exceeded | any | slot `lost`, one log line |

So horn two's "you would need to resnapshot everything" is optimistic for two of
the six transports: **neither re-snapshots**. One retries a dead offset forever
while looking healthy; the other crash-loops. Both need an operator to
intervene, and on the RisingWave side the `risingwave-defaults` branch measured
what that intervention costs — a reset appends a **full duplicate copy** of every
row, up to three copies observed.

**Measurement 2's ladder against lab 1 is therefore unanswered**, with its
condition named: it needs a Debezium Server whose stored offset is still inside
the retained WAL, which means running the outage cells within the WAL retention
window of a freshly started connector.

## Measurement 1 — where each transport confirms the LSN

Behavioural where the stand allowed it, structural where it did not, and the two
are labelled.

| transport | holds a slot | confirms | slot advances during a lake outage | how established |
|---|---|---|---|---|
| **RisingWave** | 1 (`rw_slot`) | **before** the lake commit, buffered internally | **yes — 10 min catalog outage, no harm** | **measured, this run** |
| lab 1 Debezium Server | 1 | after the Iceberg commit | **unanswered** | could not start; verbatim above |
| **Flink CDC** | **4 — one per table** | on checkpoint completion, and the Iceberg commit comes *after* that | **no — stopped 15 s into a 10 min catalog outage, all four slots; `catalog_xmin` age 20 → ~400** | **measured 2026-08-19, on `postgres-survival`**: [the Flink CDC note](2026-08-19-flink-cdc-source.md) |
| **OLake** | 1 (`olake_slot`) | **after** the Iceberg commit — once per run, in the exit path | **no — but read the note under this table: the run died in 2 s and never opened the slot.** `active` false for all 177 ticks of a 10 min catalog outage, both LSNs frozen, `catalog_xmin` age 1069 → 1512 at the idle rate | **measured 2026-08-20/21, on `postgres-source`**: [the OLake note](2026-08-20-olake.md) |
| Fluss chain | 1 | after tiering | unanswered | not run here |
| dlt replication | 1, left `active=f` between runs | per run | unanswered | prior branches |
| **dlt cursor / ingestr SQL** | **none** | n/a | **structurally immune** | inspection: no slot exists for them |

**The OLake row is not directly comparable to the two above it, and saying so is
part of the row.** RisingWave and Flink CDC were running streams when the catalog
went away: RisingWave kept advancing because it buffers internally, and Flink CDC
pegged after fifteen seconds because its in-flight stream stalled. OLake is a
**drain that ends** — a one-shot process invoked per run — so it has no in-flight
stream to stall. What was actually run here was a sync **started into** an
already-down catalog: it exited 1 after two seconds, having never opened the
slot, and the slot then sat exactly where the last successful run had left it for
the whole ten minutes. So the cost of a lake outage equals the cost of idleness,
no more and no less, and "the slot does not advance" means something different in
this row than in the two above it. The same shape held on both the 1-minute and
10-minute rungs and for both the catalog and object-store outage kinds.

The last row is worth stating plainly because it is the strongest thing those
two tools have to say in the entire series. **They hold no replication slot at
all, so this failure mode cannot touch them.** No slot means no `catalog_xmin`
pin, no WAL retention, no invalidation, no re-snapshot. The price is already
known and already published: SQL polling cannot observe a delete.

Confirmed on the stand — with only RisingWave running, `pg_replication_slots`
has exactly one row, and running an ingestr or dlt-cursor load adds none.

## Measurement 8 — the metric that would have caught it earliest

The 2026-08-04 catalog outage established that the DQ runner reported perfect
health while the catalog was gone, because a monitor that only refreshes gauges
on success reports health it never verified.

The single metric proposed, and now committed to
[`dq/source_metrics.py`](../../dq/source_metrics.py):

```
src_pg_slot_catalog_xmin_age_rate{slot}   growth of catalog_xmin age, per second
```

**It has no reason to move when everything is healthy.** A transport that keeps
confirming holds `catalog_xmin` near the current transaction whatever the load,
so the age stays flat — RisingWave's oscillated between 29 and 51 for the entire
outage, a rate of about zero. A sustained rate near **1.0/s** means the horizon
is standing still while the database advances, which is precisely the state a
dead sink produces. M4 measured both ends: ≈1.0/s while pinned, and ≈−29 000/s
for the 31 seconds after the slot was dropped.

Why this and not the obvious candidates: WAL size grows under healthy load too,
and slot lag in bytes is noisy at this write rate — `restart_lsn` lag swung
224–445 kB while nothing at all was wrong. The freeze-age rate is the one that
is flat when healthy and pegged when not.

A second gauge, `src_pg_catalog_relfrozenxid_age`, exposes the oldest catalog
relation's freeze age, which is the grain a pinned `catalog_xmin` actually
blocks. Both are covered by `tests/test_xmin_rate_unit.py`.

## Measurement 7 — is there a way to advance the slot without the lake?

Debezium exposes `heartbeat.interval.ms` with `heartbeat.action.query`, which
writes to a heartbeat table so the connector has something to confirm even when
the source is quiet.

**The clause that matters is whether it helps when the *sink* is down rather
than the source being idle**, and this run cannot answer it: lab 1's connector
would not start at all. What the stand did show is the shape of the answer from
the other side — RisingWave needs no heartbeat here, because sink decoupling
already lets it confirm without the lake.

RisingWave's own CDC source sets a heartbeat by default; the `flink-cdc` branch
recorded it in the connector configuration:

```
heartbeat.interval.ms=300000
heartbeat.action.query=SELECT pg_logical_emit_message(true, 'heartbeat', now()::varchar)
```

**Unanswered with its condition:** whether that heartbeat advances
`catalog_xmin` while the sink is unavailable needs a transport that both holds a
slot and can be started with the lake down — which on this stand means fixing
the stale-offset problem first.

## Unanswered, with conditions

- **The verbatim wraparound refusal.** `xidStopLimit` is not configurable and
  needs ~2.1 × 10⁹ XIDs. Condition: tens of hours of synthetic burn, or a
  pre-aged cluster.
- **The 1-hour and 4-hour outage cells.** Only 1-minute and 10-minute cells were
  run, for RisingWave and for Flink CDC. Condition: wall-clock time; the
  instrument and procedure are committed and unchanged. For Flink CDC the
  brief's own rule skipped the hour once the ten minutes showed harm.
- **The object-store-down, refusing-writes and slow-not-dead outage kinds.**
  Only catalog-down was run. Condition: the same cells with `minio` stopped,
  with its credentials revoked, and with latency injected. For Flink CDC the
  MinIO kind is expected to be worse, not better: the checkpoint's own writes
  go there, so it would fail the checkpoint itself and remove even the
  fifteen-second grace the catalog kind showed
  ([`flink-cdc/outage-cell.sh minio ...`](../../flink-cdc/outage-cell.sh)).
- **Measurement 2 against lab 1's Debezium Server**, and measurement 3
  (how much a transport can absorb before the slot stops). Condition: a
  connector whose offset is inside the retained WAL.
- **Measurement 6, the Kafka control arm.** Deferred by agreement before the run
  started. Condition: a broker, a connector and a sink, plus the same ladder —
  a separate build, and the honest note is that this run neither confirms nor
  refutes "Kafka is a super reliable buffer". What it does show is that the
  buffer does not have to be Kafka: a streaming database with sink decoupling
  absorbed a ten-minute catalog outage with no source-side movement at all.

## Deviations

1. **The series contract is broken on purpose**, on a separate instance. No
   result here is quoted next to a freshness or delete-file number from another
   branch without saying the source was different.
2. **Two routes to the end state were combined** — lowered thresholds *and*
   synthetic XID burn — and both are named at every figure.
3. **`postgres-survival` is on 5435**, not the 5434 the plan assumed; 5434 was
   held by an unrelated container on this host.
4. **`postgres-source` was observed, not damaged.** The destructive work was
   confined to `postgres-survival`.
5. **Lab 1's Debezium Server was started and stopped again** after 35 failed
   restarts. It wrote nothing and took no slot.
6. **The Flink CDC cell (2026-08-19) ran on `postgres-survival`, not
   `postgres-source`.** The shared source ships `max_replication_slots = 4`,
   Flink CDC needs all four, and RisingWave's `rw_slot` was live on it. The
   instance was returned to stock `max_slot_wal_keep_size = -1` first and its
   lowered freeze thresholds play no part at ten minutes of outage. Detail in
   [the Flink CDC note](2026-08-19-flink-cdc-source.md).

## Credit

The entire task comes from **Egor Kuts**, in the public thread under the
2026-08-06 post, quoted verbatim at the top. He also supplied the source-side
metrics that made the accidental `dlt_slot` observation possible in the first
place — the one that started this.

The distinction between a failure being slow and a failure being dead comes from
**Deniz Öz**: the failure mode is a ratio, not a level. M5 is the sharpest case
of it in this series — the slide from healthy to invalidated was five seconds
wide, and the warning inside it was two.
