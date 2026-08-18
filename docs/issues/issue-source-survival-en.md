# Lab task: does a lake outage destroy the source?

## Why

This task exists because of one comment, and it is the strongest technical objection the series
has received. **Egor Kuts**, under the 2026-08-06 post:

> The lake outage can destroy your source. Slow/dead peer in postgres would stop vacuum and
> eventually reject new transactions to prevent the wrap arround. At another hand if you set max
> keep bytes size, you would need to resnapshot everything. Kafka is a super reliable buffer to
> address this problem.

That is a dilemma, not a complaint, and the lab has never tested either horn:

- **Horn one.** The lake goes down, the transport stops confirming its LSN, the slot's
  `catalog_xmin` stops advancing, autovacuum cannot advance the freeze horizon on catalog tables,
  and Postgres eventually refuses new transactions to protect against XID wraparound. The source
  dies because the *sink* died.
- **Horn two.** You bound the damage with `max_slot_wal_keep_size`. Now the slot gets invalidated
  instead, and you re-snapshot everything.
- **His conclusion.** Kafka absorbs the outage, so the slot keeps advancing.

What the lab has today is only circumstantial:

- Source-side metrics at rest, healthy, on every branch.
- One **accidental** data point: the abandoned `dlt_slot` went from 15.8 MB / `catalog_xmin` age
  2747 to **592 MB / age 81 733 in three days**, 97% of all `pg_wal`, with
  `age(datfrozenxid)` at 117 526. Nobody drove it further, and nobody meant to drive it at all.
- One catalog outage (`docs/notes/2026-08-04-catalog-outage.md`) that **recovered on its own in
  1–2 minutes**, and whose real finding was that *the DQ runner reported perfect health while the
  catalog was gone*.

Nothing in the series has driven the chain to its end state, measured the slope, or tested the
second horn at all. **This task does that, and it does it per transport, because the six do not
behave the same way here.**

There is also a third option Egor's dilemma does not name, and it is the one the series can
uniquely test: **a transport that buffers internally instead of confirming immediately.**
RisingWave ships sink decoupling on by default (it is what `is_exactly_once` depends on). If that
lets the source-side slot keep advancing while the lake is down, then "Kafka is a super reliable
buffer" gets an answer of the form "so is a streaming database, for N minutes, and here is what N
depends on." Turning a binary into a measured spectrum is the whole point of this task.

## This task breaks the series contract, on purpose

Every other task in this series holds the source constant. **This one cannot.** Reaching the end
state Egor describes needs Postgres settings changed, and possibly an accelerated XID burn.

Rules to keep the rest of the series valid:

- Run on a **separate Postgres instance / compose profile** (`postgres-survival`), never on the
  `postgres-source` the comparison labs share.
- Every changed setting goes in a table in the note with its default next to it.
- No result from this task is quoted next to a freshness or delete-file number from another
  branch without saying the source was different.
- Branch: `source-survival`. Do not merge to `main` until the note exists.

## Check these in the first hour — each one can silently void the whole run

These are not warm-up steps. Each of the four has already bitten this series once, in a different
form.

### 1. The state store must not share storage with the lake

RisingWave persists checkpoints to **Hummock**, which is backed by object storage. On this stand
that object storage is **the same MinIO that holds the Iceberg warehouse.**

So `docker compose stop minio` kills the lake *and* the transport's own state store at the same
instant, and the experiment measures nothing. **Give Hummock its own MinIO (or its own bucket on
its own endpoint) before running anything.** The same check applies to any transport that
persists state to object storage.

If this cannot be separated, say so and mark every RisingWave outage result void.

### 2. Decide how the end state is reached, and say which

At `DATAGEN_INTERVAL_SECONDS=2` the stand burns roughly 43 200 transactions a day. Wraparound
protection triggers near two billion. **The end state is not reachable by waiting.** Two
legitimate routes, and the note must say which produced each number:

- **Lower the thresholds.** `autovacuum_freeze_max_age` (minimum permitted is 100000),
  `vacuum_freeze_table_age`, `vacuum_failsafe_age`. This reaches the real refusal on a real
  Postgres, with the arithmetic scaled down. State the scale factor.
- **Burn XIDs synthetically**, e.g. a tight loop of write transactions, so age grows at a chosen
  rate against stock thresholds.

Both are acceptable. **Mixing them silently is not.** A number produced under lowered thresholds
is a proof that the chain exists; a number produced at stock settings is a rate. They answer
different halves of the question and the note must not blur them.

### 3. Confirm which slot columns this Postgres exposes

The stand runs **Postgres 18.4**. Before building on it, print the actual columns of
`pg_replication_slots` and confirm which of `wal_status`, `invalidation_reason`, `conflicting`,
`safe_wal_size` exist here. Horn two is measured through those columns; if a column is absent the
measurement plan changes, and finding that out on day three is expensive.

### 4. `dq/source_metrics.py` is not yet enough for this task

It collects `restart_lsn` lag, `confirmed_flush_lsn` lag, `catalog_xmin` age, `pg_wal` size,
`age(datfrozenxid)` per database, and walsender count. Good foundation, three gaps:

- **Point samples, not a curve.** This task needs a time series through the whole outage and
  recovery, at a fixed interval, written to a file. The shape is the result.
- **`age(datfrozenxid)` per database is the wrong grain.** The pin blocks vacuum on *catalog*
  tables. Add `age(relfrozenxid)` per relation for at least `pg_class`, `pg_attribute`, `pg_type`,
  `pg_index`, alongside the per-database number.
- **No vacuum visibility.** Add `pg_stat_progress_vacuum` and the `last_autovacuum` /
  `autovacuum_count` columns of `pg_stat_all_tables` for those catalog tables, so "vacuum was
  blocked" is an observation rather than an inference.

## Measurements

### 1. Where does each transport confirm the LSN — before or after the lake commit?

**Egor's argument turns entirely on this one fact**, and it is different per tool. Settle it twice:
once from the code or configuration, once from behaviour.

Behavioural proof: block the lake, keep the generator running, and watch `confirmed_flush_lsn`.
If it keeps moving, the transport confirms before the lake commit or buffers internally. If it
freezes, it confirms after.

Known starting points, to be confirmed rather than assumed:

- Lab 1's own note records offsets confirmed **only after the Iceberg commit**. Expect it to
  freeze, and expect it to be the worst case.
- RisingWave has sink decoupling on by default. Expect it to keep moving, and **measure for how
  long** (that is measurement 3).
- dlt replication connects, drains, disconnects, and leaves the slot `active=f` between runs. Its
  failure shape is different and needs its own answer.
- dlt cursor and ingestr SQL mode hold **no slot at all**. They are structurally immune to this
  entire failure mode. **Say that plainly** — it is the strongest thing those two tools have to
  say in the whole series, and the price is already known: they cannot see a delete.

Report as a table: transport, confirms before/after, slot advances during outage yes/no.

### 2. The outage ladder

Not one outage. Four, and separately per failure kind, because they are not equivalent:

| kind | how |
|---|---|
| catalog down | stop Lakekeeper |
| object store down | stop the lake's MinIO (see first-hour check 1) |
| object store up but refusing writes | revoke write permission, keep it reachable |
| slow, not dead | inject latency, do not stop anything |

Durations: **1 minute, 10 minutes, 1 hour, 4 hours.** The 1–2 minute recovery already recorded in
`docs/notes/2026-08-04-catalog-outage.md` is the floor, not the answer; the difference between two
minutes and four hours is the entire question.

For each cell report the curve of: `restart_lsn` lag, `confirmed_flush_lsn` lag, `catalog_xmin`
age, `pg_wal` bytes, `age(relfrozenxid)` on catalog tables, walsender count.

**The headline number is time-to-first-harm per transport**: how long the lake can be down before
the source-side slot stops advancing at all.

Report `restart_lsn`, `confirmed_flush_lsn` and `catalog_xmin` **separately**. They pin different
things and they move independently: `restart_lsn` is the disk risk, `catalog_xmin` is the vacuum
and wraparound risk. Egor's argument is about the second one. Collapsing them into "slot lag"
loses the distinction the whole task exists to measure.

### 3. How much can a transport absorb before the slot stops?

This is the measurement that turns the dilemma into a spectrum, and no other lab in the series can
produce it.

For each transport that keeps confirming during an outage (measurement 1), find the limit:
minutes of lake downtime absorbed, bytes buffered, where those bytes live, and what happens at the
limit — back-pressure, disk exhaustion, or a crash.

For RisingWave specifically, also record what `sink_decouple` and the sink's buffer settings do to
that number, and note that `SET sink_decouple = false` disables exactly-once as a side effect.
**The tradeoff between "protects the source" and "exactly-once" belongs in the note if it exists.**

### 4. Drive the chain to its end state, once, deliberately

Prove the chain rather than citing it. With a slot held and not advancing, and thresholds lowered
per first-hour check 2:

- catalog `age(relfrozenxid)` climbing while autovacuum runs and cannot advance it
- the warning phase, verbatim from the log
- the failsafe phase, verbatim
- **the refusal itself, verbatim** — the error a client gets when Postgres stops accepting writes

Then: drop the slot and show recovery. How long until `datfrozenxid` is released, and what it cost.

One clean run of this is worth more than repeating it per transport. **The end state is a property
of Postgres, not of the tool** — the tools differ only in how fast they get you there, which is
measurement 2.

### 5. Horn two: `max_slot_wal_keep_size` and the re-snapshot

Default is `-1`, unlimited. Set it to a small value, let the slot fall behind, and capture:

- the `wal_status` transitions (`reserved` → `extended` → `unreserved` → `lost`)
- `invalidation_reason` when the slot is invalidated, if this Postgres has the column
- the exact moment WAL is released, and how much

Then measure recovery **per transport**, because this is where they diverge hardest:

- Does the transport detect the invalidated slot, or does it retry a dead offset?
- Does it re-snapshot automatically, on request, or not at all?
- How long does a full re-snapshot take, and what does the lake look like during it — duplicates,
  a truncate, or a parallel table?

**One answer is already known and it is worse than Egor's dilemma describes.** RisingWave was
found wedged after three days: the stored offset pointed at recycled WAL, and because it runs
`snapshot.mode=no_data` it **cannot** fall back to a re-snapshot, while `errors.max.retries = -1`
made it retry that failure forever. Container up, no restart loop, nothing advancing. Reproduce
that deliberately, and check whether a different `snapshot.mode` changes the outcome.

### 6. The Kafka control arm

Egor's last sentence is a claim, and the honest response is to measure it rather than concede it.

Put a broker back, once, in the smallest possible configuration: Postgres → Debezium →
Kafka → sink → Iceberg. Run the same ladder from measurement 2.

Report:

- Does the slot keep advancing while the lake is down? For how long?
- **Where did the risk move?** The broker's retention is itself a bounded buffer. Fill it and say
  what happens at the boundary.
- What did it cost: service count, and the same source-side curves.

This is the one arm where the series stops arguing about Kafka and puts a number next to it. If it
wins, say so in one plain sentence.

### 7. Is there a way to advance the slot without the lake?

The standard production answer to a pinned `catalog_xmin` is a heartbeat: Debezium has
`heartbeat.interval.ms` and `heartbeat.action.query`, which writes to a heartbeat table so the
connector has something to confirm.

For each transport: does an equivalent exist, does it actually move `catalog_xmin`, and does it
still work when the *sink* is down rather than the source being idle? That last clause is the
whole question. A heartbeat that only helps a quiet database does not help here.

If a transport has no heartbeat, that is a price-list line.

### 8. Could you see it from outside?

`docs/notes/2026-08-04-catalog-outage.md` already established that **the DQ runner reported
perfect health while the catalog was gone**, because a monitor that only refreshes gauges on
success reports health it has not verified.

So: during each outage, what did the existing dashboard show? Then name the **single metric** that
would have caught it earliest, and add it to `dq/` with a test. A candidate worth checking against
the others: `catalog_xmin` age growth rate, which has no reason to move if everything is healthy.

## Also record

- Every changed Postgres setting, with its default beside it, in one table.
- Which numbers came from lowered thresholds and which from stock settings (first-hour check 2).
- Whether Hummock was successfully separated from the lake's object store, per transport
  (first-hour check 1). If not, mark the affected results void rather than reporting them.
- Versions of everything, and whether anything runs under emulation.
- The time series files themselves, committed under `docs/notes/data/`, as the other branches do.

## Deliverable

`docs/notes/<date>-source-survival.md`, same standard as `docs/notes/2026-08-04-catalog-outage.md`:
executed output with the commands that produced it, not prose about what should happen.

## Definition of done

- Measurement 1 has a per-transport table, and each cell is backed by observed
  `confirmed_flush_lsn` behaviour, not by reading documentation.
- Measurement 2 reports **time-to-first-harm per transport**, with `restart_lsn`,
  `confirmed_flush_lsn` and `catalog_xmin` kept separate throughout.
- Measurement 4 contains the verbatim refusal from Postgres, with the settings that made it
  reachable stated next to it.
- Measurement 5 reports the `wal_status` transitions and what each transport did about an
  invalidated slot, including the one that cannot re-snapshot.
- The Kafka arm ran, and its result is stated plainly whichever way it went.
- Every number says whether it came from lowered thresholds or stock settings.
- A question that could not be answered is listed as unanswered **with its conditions named**, not
  filled with a plausible expectation.
- A negative result with its conditions named is a result. Without conditions it is noise.

## Credit

The entire task comes from **Egor Kuts**, in the public thread under the 2026-08-06 post, quoted
verbatim at the top. He also supplied the source-side metrics that made the accidental `dlt_slot`
observation possible in the first place.

The distinction between a failure being slow and a failure being dead, which measurement 2 splits
into separate rows, comes from **Deniz Öz**: the failure mode is a ratio, not a level.
