# Implementation report: `source-survival`

**2026-08-18.** What it took to run this, and what that says about the approach.
Companion to [the measurement note](../notes/2026-08-18-source-survival.md),
which reports what happened to the source; this reports what it cost to make it
happen, and which parts of the brief turned out to be unachievable as written.

## What the task was

Test the strongest technical objection the series has received — that a lake
outage can destroy the source through a stalled replication slot — by driving
the chain to its end state and measuring the trade on the other horn.

This is the only task in the series that **cannot** hold the source constant, so
it runs on its own Postgres and says so at every number.

## Footprint

| | |
|---|---|
| `dq/survival_watch.py` | 190 lines — the time-series instrument |
| `dq/source_metrics.py` delta | +52 lines (two gauges, one pure function) |
| unit tests | 115 lines across two files, 14 tests |
| `postgres-survival/burn-xids.sql` | 19 lines |
| `postgres-survival/README.md` | 28 lines — the scale factors |
| compose delta | +57 lines (two services, one volume) |
| new long-lived containers | **2** (`postgres-survival`, `datagen-survival`) |
| captured output artifacts | 8 files |
| commits | 4 |

**Almost all of it is instrument.** The experiment itself is a slot nobody
advances and a loop that burns transactions; the work was in being able to see
what that did.

## The brief was wrong about one thing, and it is the headline

> "Measurement 4 contains the verbatim refusal from Postgres, with the settings
> that made it reachable stated next to it."

**Not reachable, and the arithmetic is not close.**

Lowering `autovacuum_freeze_max_age` and `vacuum_failsafe_age` changes when
*vacuum* escalates. Neither moves the point at which Postgres refuses new
transactions: that is `xidStopLimit`, fixed at 2³¹ − 3 × 10⁶ = 2 144 483 647 and
**not configurable**. Reaching it needs ~2.1 × 10⁹ XIDs — tens of hours of
synthetic burn on this stand, over a century at the generator's rate.

This was established **before** building the experiment around it, by one query
against `pg_settings` plus the fixed constant. Had it been discovered after
setting up the burn, the branch would have spent a day generating transactions
toward a threshold it could never cross.

**What was done instead:** every link *before* the refusal was proven — the pin,
the blocked vacuum, the escalation, the failsafe phase verbatim — and the gap to
the refusal stated with its arithmetic. That is a weaker claim than the brief
asked for and a true one.

**Generalises:** when a definition-of-done names a specific observable, check
that the observable is reachable before designing around it. The cost of
checking was five minutes.

## What each first-hour check actually cost

The brief said each of the four could silently void the run. Two were free, one
was decisive, one was the bulk of the work.

### Check 1 — free, and it saved the branch

RisingWave persists checkpoints to Hummock; on this stand Hummock is
`hummock+fs:///root/.risingwave/state_store` — **local disk, not the lake's
MinIO**. One `SHOW parameters` answered it.

Had it been `hummock+s3://` against the same MinIO, `docker compose stop minio`
would have killed the lake and the transport's own state store in the same
instant, and **every RisingWave outage cell would have measured nothing**. The
check that costs one command protects the entire measurement.

### Check 3 — free

Postgres 18.4 exposes `wal_status`, `safe_wal_size`, `conflicting` and
`invalidation_reason`. One query. Horn two is measurable as designed.

### Check 2 — decisive, and it forced an honest label

The end state is not reachable by waiting. Both permitted routes were needed:
lowered thresholds make the chain reachable, synthetic burn makes it reachable
*today*. Even the lowered 800 000 would take nineteen days at
`DATAGEN_INTERVAL_SECONDS=2`.

The brief forbids mixing them silently. They are combined and both are named at
every figure, with the scale factors in a table.

### Check 4 — the bulk of the work

`dq/source_metrics.py` collects the right quantities in the wrong shape. Three
gaps, all real:

- **Point samples into gauges** where the *shape over time* is the result.
- **`age(datfrozenxid)` per database** is the aggregate; what a pinned
  `catalog_xmin` blocks is vacuum on *catalog relations*, and the per-relation
  number moves first.
- **No vacuum visibility**, so "vacuum was blocked" could only be inferred.

That third gap is the one that mattered most. Without
`pg_stat_all_tables.autovacuum_count`, the observation would have been "the
horizon did not move" — consistent with vacuum being blocked *and* with vacuum
never running. The counter showed **17 passes with the horizon unchanged**,
which is a much stronger statement and a different one.

## Design decisions worth naming

### Three slot quantities, never collapsed

`restart_lsn`, `confirmed_flush_lsn` and `catalog_xmin` are carried separately
through the instrument, the tests and the note. They pin different things:
`restart_lsn` is the disk risk, `catalog_xmin` is the vacuum and wraparound
risk. Egor's argument is about the second.

The recovery measurement proves the decision earned its keep: dropping the slot
released 900 000 of freeze age in **31 seconds** while `pg_wal` stayed at 64 MB.
Collapsing them into "slot lag" would have shown a partial recovery and hidden
that the two risks clear on different clocks.

### A separate Postgres, on a port chosen by collision

The contract required a separate instance. It landed on **5435** rather than the
planned 5434 because an unrelated container on this host held 5434 — found by
the bind failing, fixed in two minutes, recorded as a deviation because the note
quotes the port.

### `postgres-source` observed, never damaged

M1 and M2 stop the *lake*, not the source, so they run against the shared
instance without violating the contract. The destructive work — the dead slot,
the XID burn, the WAL-keep limit — is confined to `postgres-survival`. The note
says which instance produced every number.

## What could not be measured, and why that is itself a result

**Lab 1's Debezium Server would not start.** Thirty-five restarts, every one
ending on a stale offset pointing at 2026-08-13 against recycled WAL.

That cost about 25 minutes before I stopped trying — and it turned into one of
the branch's better findings. Three independent paths reach the same state on
this stand:

| how the offset became unreachable | transport | outcome |
|---|---|---|
| idle three days | RisingWave | retries forever, looks healthy |
| idle five days | lab 1 Debezium | refuses to start, crash-loops |
| `max_slot_wal_keep_size` exceeded | any | slot `lost`, one log line |

**Neither transport re-snapshots on its own**, which makes horn two's "you would
need to resnapshot everything" optimistic rather than pessimistic. And the
`risingwave-defaults` branch had already measured what the manual intervention
costs: a reset appends a full duplicate copy of every row.

**The judgement call:** stop, record the failure verbatim, and mark measurement
2's lab-1 ladder unanswered with its condition. Spending hours reviving a
connector to run a cell would have bought one row of a table at the cost of the
rest of the branch.

## Effort accounting

| phase | share |
|---|---|
| first-hour checks, mostly the instrument | ~35% |
| M4, the chain and its recovery | ~20% |
| M5, horn two | ~10% |
| M1/M2 outage cells | ~15% |
| chasing lab 1's Debezium before abandoning it | ~10% |
| M8 metric and tests, and the note | ~10% |

**Instrument-building was again the largest line**, as on `flink-maintenance`,
and for the same reason: the measurements are cheap once the thing that watches
is right, and worthless if it is not.

## What the approach demands

1. **A source you are allowed to destroy.** Non-negotiable, and it means the
   results cannot be quoted next to the other branches' numbers without saying
   so.
2. **Both routes to the end state, labelled.** A number from lowered thresholds
   proves a mechanism; a number from stock settings is a rate. They answer
   different halves and must not be blurred.
3. **Watching the right grain.** Per-database freeze age would have shown the
   same story later and less sharply; per-relation tracked the slot value for
   value.
4. **Accepting an unreachable observable.** The refusal is real and this stand
   cannot see it. Simulating it would have been the easiest wrong thing to do
   in the whole series.

## What went right

- **The chain reproduced exactly.** `catalog_relfrozen` equalled `xmin_age`
  sample after sample — not correlated, equal. There was no ambiguity to argue
  about.
- **Recovery was dramatic and fast**, which makes the operational advice
  concrete: drop the slot and the horizon clears in half a minute.
- **Horn two was blunter than its own description**, which is the kind of result
  that only comes from running it: `reserved → lost` in five seconds, skipping
  both documented intermediate states, with a two-second-wide warning.
- **The third option got a number.** A transport that buffers internally held
  its slot advancing through a ten-minute catalog outage. "Kafka is a super
  reliable buffer" is answered with "so is sink decoupling, for at least ten
  minutes, and here is the curve."

## What I would do differently

- **Start lab 1's connector at the very beginning of the branch**, not at
  measurement 2. Its offset problem would have surfaced on day one and the
  ladder could have been planned around a freshly-seeded connector.
- **Write the vacuum-visibility query before the burn.** The first burn produced
  a moving `catalog_relfrozen` and no way to say whether vacuum was trying.
- **Check the reachability of every named observable in a definition of done**
  before building toward it. Five minutes here would have been five minutes
  anywhere in this series.
