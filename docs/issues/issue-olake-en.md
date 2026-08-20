# Lab task: OLake, and the third answer to "when do you give up and start over?"

**Branch:** `olake` · **Base:** current `main` (tag `lab-1` must already exist) ·
**Deliverable:** `docs/notes/<date>-olake.md`

## Why

This task exists because of one comment, and it is the first one in this series that comes from a
vendor. **Rohan Khameshra**, co-founder of Datazip, the company behind OLake, under the 2026-08-20
post:

> Do check OLake (https://github.com/datazip-inc/olake) , it does solve most of the things you
> talked about, and purpose built for Apache Iceberg!

The series does not concede a claim and it does not dismiss one. It measures it. "Most of the
things you talked about" is a checklist, and measurement 8 turns it into one.

There is a second reason to build this stand, and it is stronger than the comment.

**OLake is the first transport in the series that stores its checkpoint inside the target's
transaction.** Every other one keeps position and data in two places and hopes the gap between
them is short: Debezium Server writes offsets to a separate Iceberg table, Flink CDC keeps them in
its own checkpoint store, RisingWave in Hummock, dlt in a state file. OLake writes a 2PC payload
into the Iceberg table's own properties, in the same commit as the data. Whether that actually
closes the "committed but not recorded" window is measurable here in an afternoon, and nothing in
the six stands answers it.

**And it may give the third answer to the question the 20.08 post ends on.** So far there are two:
RisingWave retries a dead offset forever and cannot re-snapshot, and Flink CDC fails the job.
Reading OLake's source suggests a third shape — a non-retryable error that names the manual
recovery step. If that is what it does, it is worse than automatic and better than either of the
two, and the series has no example of it.

## The contract

Identical to the dlt / ingestr / RisingWave tasks, and identical for the same reason: without it
there is no comparison, only a parade of stands.

- **Same source.** `postgres-source`, schema `inventory`, four tables.
- **Same load.** `DATAGEN_INTERVAL_SECONDS=2`. **Do not change it.** If a measurement needs a
  different rate, run it separately and label it.
- **Same target.** Iceberg on MinIO through the Lakekeeper REST catalog.
- **Same questions.** The four from lab 1, plus the service count, plus the source-side metrics.

**What is different from the Fluss task:** Debezium Server does not stay in the picture. OLake
replaces the entire transport, the way dlt and ingestr did. The constant is the question, not the
pipeline.

**One exception to the contract, and it must be declared, not assumed.** Measurement 3 invalidates
a replication slot on purpose. That runs on `postgres-survival`, never on `postgres-source`, same
rule as the source-survival branch.

## What is known from the outside, and what that is worth

Desk research, 2026-08-20. **None of this is a result.** Every line is a prediction to be
confirmed or killed on the stand, and the two marked *(code)* come from reading Go source at arm's
length, which is exactly the kind of claim this lab exists to overturn.

| | what the outside says | source |
|---|---|---|
| shape | single Go binary + a JVM subprocess over gRPC that owns the Iceberg writer | `Dockerfile`, `destination/iceberg/java_client.go` |
| decoder | own `pglogrepl` client, `pgoutput`; no Debezium anywhere in `go.mod` | `go.mod` |
| buffer | in-memory only; reader and writer in one process; no disk spill | `destination/writers.go` |
| ack order *(code)* | slot advanced **once**, in `PostCDC`, **after** the Iceberg commit; during the stream only keepalives that resend the old `confirmed_flush_lsn` | `drivers/postgres/internal/cdc.go`, `pkg/waljs/replicator.go` |
| slot invalidation *(code)* | `wal_status`, `invalidation_reason`, `restart_lsn` are never queried; on LSN mismatch it fails with `ErrNonRetryable` and the text `lsn mismatch, please proceed with clear destination` | `pkg/waljs/replicator.go`, `drivers/postgres/internal/cdc.go` |
| run shape | `initial_wait_time` is documented as "Idle timeout for pgoutput log reading" — a sync appears to be a **drain that ends**, not a stream that stays up | https://olake.io/docs/connectors/postgres/ |
| deletes | equality deletes, equality field `_olake_id` (not the PK), delete files capped near 64 MB | https://olake.io/blog/olake-arrow-based-iceberg-ingestion/ |
| exactly-once | 2PC payload written into Iceberg **table properties** as `olake_2pc_state`, in the same commit as the data | PR #698 |
| maintenance | not in this repo. Separate service **OLake Fusion**, Apache-2.0, whose optimizer **runs Apache Spark** | https://github.com/datazip-inc/olake-fusion |
| catalogs | Lakekeeper is named explicitly among supported REST catalogs | https://olake.io/docs/writers/iceberg/catalog/rest/ |
| licence | core, UI and Fusion all Apache-2.0. No BSL, no Elastic, no change date found | `LICENCE` (that spelling), olake-fusion `LICENSE` |
| version | v0.9.3, released 2026-08-19 | GitHub releases API |

Two documented limits that will bite this stand if ignored: deletes carry only the PK unless
`REPLICA IDENTITY FULL` is set, and unchanged TOAST columns arrive as NULL under the same
condition. Lab 1 already has an opinion about what that does downstream; keep the setting the same
as lab 1 and say what it is.

## Check these in the first hour — each one can silently void the whole run

### 1. Does the sync ever end on this stand? This is the whole measurement plan

`initial_wait_time` is an **idle** timeout. `DATAGEN_INTERVAL_SECONDS=2` means this source is
never idle. If the read only ends on idleness, then on this stand the sync **never terminates**,
and if the slot is only acknowledged in the exit path, `confirmed_flush_lsn` **never moves for as
long as the job runs**.

Do this before anything else: start one sync against the unmodified stand, let it run 30 minutes,
and sample `confirmed_flush_lsn`, `restart_lsn` and `catalog_xmin` every 5 seconds with
`dq/survival_watch.py`.

- If `confirmed_flush_lsn` never moves, **that is the headline of this whole task** and everything
  below is secondary. Say so, plot the curve, and put it next to the RisingWave curve (flat,
  healthy) and the Flink CDC curve (pegged after 15 seconds) from the source-survival note.
- If it moves, record **what makes it move** — batch size, a periodic commit, a max run duration —
  and the cadence. That number is what every other measurement here is denominated in.

Either answer is a result. Guessing which one it is, is not.

### 2. `wal_sender_timeout` on the shared source is at its default, and OLake documents that as a failure mode

`postgres-source` runs `quay.io/debezium/example-postgres:3.6` with no override, so
`wal_sender_timeout` is the stock 60s. OLake's own troubleshooting says a low value produces
`Failed with non retryable error: LSN not updated after X mins`, and its documented fix is
`wal_sender_timeout = 0`. Its acknowledge path polls Postgres every 3 seconds for up to 5 minutes
waiting for the slot to catch up, which is why.

**Do not quietly set it to 0 on `postgres-source`.** That changes the source every other branch
shares. Order of moves:

1. Run with the stock 60s and record what happens, verbatim. A tool that cannot run against a
   stock Postgres is itself a price-list line.
2. If it cannot run, move that arm to `postgres-survival` with `wal_sender_timeout=0`, put the
   setting in the changed-settings table with its default beside it, and mark every number from
   that arm as coming from a modified source.

### 3. Slot naming, and the unique-slot rule

OLake's docs: "Do not reuse the same replication slot and publication across multiple OLake Go
jobs. Sharing them will result in data loss and inconsistencies." Use `olake_slot` and a fresh
publication. Print `pg_replication_slots` before the first run, after it, and between runs, and
put the three listings in the note. Every other branch in this series has exactly one slot; if
OLake makes more than one, that is measurement 2's problem and it needs to be seen early.

### 4. Pin the version and record the digest

v0.9.3 shipped **2026-08-19**, one day before this task was written. `:latest` will move under you
and the post cites the numbers. Record the image digest for `olakego/source-postgres`, the OLake
version string from the logs, and the Iceberg library version, in the note.

## Measurements

### 1. Where does OLake confirm the LSN — before or after the Iceberg commit?

The standing question of the series, settled twice: once from code or configuration, once from
behaviour. Behavioural proof is the one that counts.

Stop Lakekeeper, keep the generator running, watch `confirmed_flush_lsn`. If it keeps moving, the
transport confirms before the lake commit or buffers internally. If it freezes, it confirms after.

Then run the outage ladder from the source-survival task — catalog down, object store down, object
store refusing writes, slow but not dead — at **1 minute and 10 minutes**. The 1h and 4h rungs are
optional here; the 10-minute rung is the one that separated RisingWave from Flink CDC and it is
the one that has to be comparable.

Report `restart_lsn`, `confirmed_flush_lsn` and `catalog_xmin` **separately**, all the way
through. They pin different things and they move independently.

Add the row to the measurement-1 table in the source-survival note, same columns.

### 2. Duty cycle: what fraction of the time is `catalog_xmin` pinned?

This measurement exists only if first-hour check 1 said the sync ends. If it does, OLake is not a
stream, it is a scheduled drain, and the right question is not "does the slot advance" but "for
how long does it not".

Run the sync on a schedule at three cadences — every 1 minute, every 5 minutes, every 30 minutes —
and for each report:

- the sawtooth of `catalog_xmin` age: peak, trough, and the rate on the rising edge
  (`src_pg_slot_catalog_xmin_age_rate` already exists and is already tested)
- `pg_wal` bytes over the same window
- what the slot looks like between runs: `active`, `wal_status`, `safe_wal_size`
- how much of the wall clock the horizon spends standing still

**The headline is the sawtooth, and the honest comparison is against a stream, not against
Kafka.** RisingWave held the age between 29 and 51 through a ten-minute outage. If a 30-minute
OLake cadence produces a peak in the hundreds of thousands, say the number and say what it
depends on — that is a tuning knob, not a defect, and the note should present it as one.

### 3. Slot invalidation, and the third answer

On `postgres-survival`, `max_slot_wal_keep_size = 64MB`, exactly as the source-survival run did
it. Get `olake_slot` to `wal_status=lost` with `invalidation_reason=wal_removed`, then start a
sync and capture, verbatim:

- what OLake logs when it opens a dead slot
- whether it distinguishes "slot gone" from "slot invalid" from "position recycled"
- the exact error text and the exit code
- whether it retries, and if so how many times and for how long

Then recovery. `clear-destination` plus a fresh `sync` is the documented path — measure it:

- wall clock for a full re-snapshot of the four tables
- **what the lake looks like while it runs**: is the table truncated, dropped, written in parallel,
  or does it accumulate duplicates? Read it with DuckDB at three points during the re-snapshot.
- whether the old snapshots survive, and whether time travel to a pre-clear snapshot still works
- whether `state.json` and the in-table `olake_2pc_state` agree afterwards

**Placing the answer.** RisingWave retries a dead offset forever and cannot re-snapshot. Flink CDC
fails the job. Debezium Server in lab 1 refused to start after 35 restarts. If OLake stops with a
non-retryable error that names the recovery command, it belongs in that table as its own row, and
the difference is worth one plain sentence: **it does not know when to give up, but it knows how
to say so.**

### 4. The four questions from lab 1

Non-negotiable, this is what makes it a price list.

1. **Delete then re-insert of one key inside a single transaction** (notebook 05 / E1b). OLake's
   equality field is `_olake_id`, not the primary key, which is a different design from everything
   measured so far. Predict nothing, measure: does the row live, vanish, or duplicate? Does the
   `dq_missing_keys` check see it?
2. **Duplicates after an unclean stop.** `docker kill` mid-batch, restart, reconcile by key.
3. **Which change wins inside one batch** when two changes to one key land in the same commit.
4. **Is the resulting table readable**, and by what. PyIceberg ≤0.11 cannot read equality deletes —
   this stand already knows that and uses DuckDB. Confirm it holds here and note the OLake-specific
   part: whether `_olake_id` shows up in the table schema and what a reader has to know about it.

Run the existing `dq` checks against the OLake table unchanged. If a check needs modifying to work
at all, that modification is a finding.

### 5. The 2PC checkpoint that lives inside the Iceberg commit

The most interesting thing OLake does, and the series has no comparison for it.

- After a clean sync, print the Iceberg table properties and show `olake_2pc_state` verbatim.
  Where exactly does it live, how large is it, does it grow per sync?
- Kill the process in the window between the Iceberg commit and the `state.json` write. Restart.
  Does the documented bounded "recovery sync" happen? Does it replay the same window, skip it, or
  duplicate it? Reconcile by key.
- Kill the process **during** the Iceberg commit. Does a partial snapshot appear in the catalog?
- Delete `state.json` entirely and restart. Does the in-table state alone get it back to a correct
  position?

**And test the hole its own issue tracker names.** Issue #1000, open: the metadata state is only
written on syncs that changed data, so the LSN can advance on keep-alives without being recorded.
Idle one table while the other three keep writing, run several cycles, then kill and restart.
Whether that reproduces here is worth knowing before anyone quotes "exactly once" anywhere.

State plainly at the end whether the "committed but not recorded" window exists on this stand. That
is the sentence the whole measurement is for.

### 6. Service count, and where the Spark comes back

OLake's headline is **"Infra-light: No Spark, no Flink, no Kafka, no Debezium."** For ingestion,
count the services and check whether that holds on this stand.

Then count again for the whole job, because maintenance is a separate product: **OLake Fusion**,
whose optimizer runs **Apache Spark**.

Report as a price list, not as a gotcha — this is DON'T 4 territory and the note sets the tone the
post inherits:

- services for ingestion only, and how that compares to lab 1's Debezium Server and to Flink CDC
- what the Iceberg tables look like after an hour without any maintenance: file count, average
  file size, delete-file count, and the equivalent of lab 1's "6 of 45" number
- what it takes to add Fusion: services, engine, licence, and whether it can run on the same
  MinIO and Lakekeeper
- whether Fusion resolves the equality delete files this pipeline produces, and what the file
  counts look like after one Lite and one Full compaction

The honest framing, if the numbers support it: **the ingestion path is infra-light and the
maintenance path is not.** Flink was the opposite trade on this same stand — one engine for both,
heavier at the start. Put the two next to each other and let the reader pick.

### 7. What it does not have

Short, factual, no editorialising. For each, confirm on the stand rather than citing the issue:

- **No heartbeat** (issue #42, open since 2024). Idle one table for longer than the others and show
  what happens to the slot. This is the failure lab-ops-gap named and no branch has produced yet.
- **Large transactions held in memory** (issue #801, open). One transaction of 100k rows; watch RSS.
- **`wal_status` never queried.** Already covered by measurement 3; note it here as the mechanism.
- **`REPLICA IDENTITY` dependence** for deletes and TOAST columns. Same setting as lab 1, state it.

### 8. The claim, as a checklist

The comment says "most of the things you talked about". These are the things the 20.08 post
actually said. Fill the column, one row at a time, from this stand's own numbers.

| what the post said | OLake: solved / not / n.a. | evidence from this run |
|---|---|---|
| `ingestr refuses CDC into Iceberg, in code` | | |
| `dlt's Iceberg upsert expects unique keys per batch` | | |
| `The Iceberg paths need compaction` | | |
| `ingestion and maintenance on one engine, open-source` | | |
| `Kafka held it outside the source` (a buffer exists outside the source) | | |
| `Your WAL becomes the backlog` (no durable log between source and sink) | | |
| `A slot is not only WAL retention. catalog_xmin pins VACUUM` | | |
| `watch the slot budget, not just the disk` (does the tool expose it?) | | |
| `no automatic path from a lost WAL position to a snapshot` | | |

**Fill it whichever way it goes.** If OLake clears rows the six could not, that is the result and
it gets said in one plain sentence. If the two rows about the buffer come back unsolved, that gets
said just as plainly, and the reason is structural rather than a defect: a tool with no broker and
no internal state store has nowhere to put a buffer, which is the post's point rather than an
argument against the tool.

## Also record

- Every changed setting, with its default beside it, in one table — including anything touched on
  `postgres-source`, which should be nothing.
- Which arm each number came from: `postgres-source` stock, or `postgres-survival` modified.
- Image digests and versions for everything, and whether anything runs under emulation.
- The config files (`source.json`, `streams.json`, `destination.json`) committed in the branch,
  with credentials stripped.
- The time series themselves, under `docs/notes/data/`, as the other branches do.

## Deliverable

`docs/notes/<date>-olake.md`, same standard as
`docs/notes/2026-08-04-catalog-outage.md` and `docs/notes/2026-08-18-source-survival.md`:
executed output with the commands that produced it, not prose about what should happen.

Plus one addition to `README.md` under the transports table, and one row added to the measurement-1
table of the source-survival note.

## Definition of done

- First-hour check 1 is answered with a curve, not a sentence, and the answer is stated before any
  other number in the note.
- Measurement 1 has OLake's row in the series table, backed by observed `confirmed_flush_lsn`
  behaviour and not by reading source.
- Measurement 3 contains the verbatim error text and the measured recovery, or a statement that
  the slot could not be invalidated with the conditions that prevented it.
- Measurement 5 states plainly whether the "committed but not recorded" window exists here.
- Measurement 8's table has no empty cells. A cell that could not be filled says why.
- Every claim taken from reading OLake's source in the table above is either confirmed by
  behaviour on this stand or explicitly marked as still unconfirmed. **Two of them are load
  bearing and both are read at arm's length: the ack order and the invalidation handling.**
- A negative result with its conditions named is a result. Without conditions it is noise.
- Nothing in the note calls the tool good or bad. Every line is a price and where it lands.

## Credit

The task comes from **Rohan Khameshra**, co-founder of Datazip, in a public comment under the
2026-08-20 post, quoted verbatim at the top. **He builds the tool.** That is not a reason to
discount the pointer and it is not a reason to omit it: any note or post that comes out of this
task states the affiliation in the same breath as the credit, once, plainly, and then goes back to
the numbers.

The measurement design is inherited from **Egor Kuts** (the source-survival dilemma), **Deniz Öz**
(slow is not the same as dead) and **Niyazi Garagashli** (the buffer-in-the-processor line). The
outstanding promise to Niyazi about Fluss is not discharged by this task.
