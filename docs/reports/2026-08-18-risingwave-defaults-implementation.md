# Implementation report: `risingwave-defaults`

**2026-08-18.** What it took to run this experiment, and what that says about
the approach. Companion to
[the measurement note](../notes/2026-08-18-risingwave-defaults.md), which reports
what the two parameters *did*; this reports what it cost to make them do
anything, and how nearly the run reported the wrong thing.

## What the task was

Set two sink parameters that the 2026-08-14 run never set — `enable_compaction`
and `is_exactly_once` — and re-measure. Same source, same load, same catalog,
same four tables, same instruments. On paper the smallest task in the series:
edit a `WITH` clause and re-run a curve.

## Footprint

| | |
|---|---|
| `risingwave/setup-compaction.sql` | 107 lines — the whole change |
| `risingwave/reset.sql` | 29 lines, carried from `flink-maintenance` |
| compose delta | +53 lines (one service, two `cpuset` lines) |
| new long-lived containers | **1** (6 → 7) |
| captured output artifacts | 26 files |
| commits | 6 |

**The change to the pipeline is one `WITH` clause.** Everything else in that
list exists because the clause does not work on its own.

## The three gates, in the order they were hit

The brief's premise was that `enable_compaction` defaults to `false` and nobody
set it. True, and it would not have mattered.

### Gate 1 — a licence, priced in CPU cores

```
3: feature IcebergCompaction is not available due to license error
4: a valid license key is set, but it is currently not effective because the CPU core
   in the cluster (10) exceeds the maximum allowed by the license key (4)
```

**Cost: ~20 minutes**, most of it establishing that this was not a typo in the
parameter name. The tell was `rw_test_paid_tier()` failing identically — the
gate is on *every* licensed feature, not on compaction specifically.

**Why it matters beyond this stand:** the 2026-08-14 run was on the same
10-core host. It could not have enabled compaction whatever `setup.sql` said.
"The parameter was never set" and "the parameter cannot be set here" are
different claims about that run, and only the second is true.

The fix is a `cpuset` on the container, which means **every timing number in
this note was taken on a 4-core machine** while the numbers it is compared
against were not. That is a real caveat and it is why the note compares *rates*
rather than absolute counts.

### Gate 2 — a node the deployment does not provide

`single_node` ships a compactor. `rw_worker_nodes` shows
`is_iceberg_compactor = f` on it: it serves Hummock. The prerequisite in the
documentation — "requires a dedicated compactor node" — is unmet, and nothing on
the stand says so.

Finding the mode took one command:

```
$ risingwave compactor --help
    --compactor-mode <COMPACTOR_MODE>
        [possible values: dedicated, shared, dedicated-iceberg, shared-iceberg]
```

**Cost: ~30 minutes**, mostly deciding how to attach an extra node to a
`single_node` cluster without dismantling it. `network_mode: "service:risingwave"`
was the answer — the cluster advertises `127.0.0.1:5690` for meta, so the new
node has to share the namespace to resolve it.

### Gate 3 — enabled, accepted, stored, and doing nothing

This is the finding, and it cost nothing to hit and an hour to *notice*:

| | |
|---|---|
| DDL | accepted |
| parameters in `rw_sinks.definition` | present |
| meta's Iceberg GC loop | `Starting GC operations for 4 tables` |
| compaction tasks in one hour | **0** |
| errors, warnings, metrics | **none** |

It was caught only because `delete_files.py operations` reported `0 replace of
22 snapshots` on a table that should have been compacting. **Every positive
signal available to an operator said it was working.**

## The trap that repeated four times

The same silhouette appeared four times on this branch, each with a different
cause:

1. **No Iceberg compactor node.** Enabled, accepted, nothing runs.
2. **Compactor died after a cluster restart.** `worker expired Invalid worker: 6`,
   exit 1, no restart. Sinks kept `enable_compaction = 'true'`.
3. **Tasks rejected on parallelism.** `required_parallelism=16 max_parallelism=12`,
   `Enqueued 0 of 1`, repeated forever.
4. **The write-stop gate.** Sink frozen, only signal a growing
   `committing elapsed=1224s`.

In all four the sink's configuration reads correctly and the sink reports
healthy. **The lesson is not about compaction. It is that this product's
Iceberg maintenance has no success signal** — only the absence of an error,
which is also what a dead compactor produces. The note's numbers are trustworthy
only because a manifest counter was watching the *table*, not the *sink*.

## Two things I got wrong and had to undo

Recorded because both would have shipped as findings.

### The freshness numbers were void and I nearly published them

The first B2 window produced `commit gap p50 48.3 s` against a configured 30 —
a clean, quotable, *wrong* result. It overlapped four SIGKILLs from B4 and a
compactor that died at 11:06:52, mid-window.

Caught by adding a watchdog that records the compactor's state at both ends of
the window and counts plans completed inside it. The re-measurement: **30.1 s**,
and compaction costs the writer nothing.

**Generalises:** any "cost of X" measurement needs a check that X was running
for the whole window. This branch had four separate ways for X to stop silently.

### The catch-22 that was not

I attributed the parallelism rejections to the `cpuset` needed for the licence,
and wrote it up as a licence catch-22: pinned enough for the licence, too small
for the compactor. It reads well.

It is wrong. Unpinning the compactor left `max_parallelism` at **12** either
way. What exceeded the budget was the number of sinks — seven during the
experiments, four in the steady stand. Dropping three made tasks fit and plans
resumed immediately.

**The tell that should have come first:** I never measured the unpinned
parallelism before theorising about it. The correction cost ten minutes; the
theory would have cost a wrong sentence in a published note.

## The suspicion that was worth isolating

`risingwave.customers` carried **34 088 duplicate live rows**, and the tables
held 264 equality-delete files containing 668 records against 47 706 keys. The
obvious reading — compaction dropping equality deletes it still needed — would
have been the most serious finding in the series.

Two sinks, same `rw_customers` source, byte-identical input, differing only in
`enable_compaction`:

```
compaction ON : rows=42253  distinct=42253  dup=0
compaction OFF: rows=42257  distinct=42257  dup=0
```

**Compaction is clean.** The duplicates come from re-snapshotting into an
existing Iceberg table: backfill writes inserts with no equality deletes, so
each reset appends a full copy. Copies-per-key maxes at three against exactly
three snapshot generations.

**Cost: ~25 minutes.** Worth every one. The paired design — same input, one
variable — is the only thing that separates "compaction is broken" from "the
table has history".

## Effort accounting

| phase | share |
|---|---|
| the three gates (A0) | ~35% |
| the duplicate isolation | ~10% |
| B1, B2 including the void re-measurement | ~20% |
| B3, the write-stop gate | ~15% |
| B4, B5 | ~10% |
| correcting the 2026-08-14 note and writing this one | ~10% |

**A0 dominated.** The task was "change two parameters"; a third of the effort
went to making one of them have any effect at all, and that ratio *is* the
result.

## What the approach demands of an operator

1. **A licence whose limit is CPU cores**, checked at DDL time. Adding the very
   node compaction requires puts the cluster back over the limit unless it too
   is pinned.
2. **A seventh container**, in a product whose appeal in this series was six.
3. **Monitoring the table, not the sink.** Four independent failure modes, zero
   sink-side signals. `delete_files.py operations` — a manifest read — is the
   only thing that told the truth throughout.
4. **Knowing that `max_snapshots_num` is a write stop**, that it deadlocks when
   expiration does not run, and that `DROP SINK` on a blocked sink hangs for
   minutes and leaks its coordinator.
5. **Never resetting a CDC source into a live Iceberg table** without expecting
   a duplicate copy of every row.

## What went right

- **The two `dq/` instruments transferred unchanged** from `flink-maintenance`
  and produced the third row of a three-way comparison that is directly
  comparable because one piece of code made all three.
- **Once a compactor node existed, compaction itself was solid**: 108 plans of
  109, p50 1727 ms, zero conflict aborts. The *feature* works. The
  *operability* is the problem.
- **The freshness ratio came out 1.89×**, against 2.02× and 2.12× on the two
  Flink branches — three tools, one instrument, all near the sawtooth's 2×.

## How this compares to the Flink branches

| | this branch | `flink-maintenance` |
|---|---|---|
| maintenance is | a **sink parameter** | a **separate Java job** |
| to enable it | edit a `WITH` clause | write and build a jar |
| what it costs | 1 container, a licence, a CPU pin | 3 containers |
| result | −0.1 files/min: holds the line | −6.9 files/min: clears |
| failure signal | **none, four ways** | task-level `TaskResult` |

The built-in path is far cheaper to *express* and far harder to *trust*. The
external job is the opposite: expensive to build, loud when it breaks, and it
actually cleared the backlog. On the evidence of these two branches, a
production stand wants the external job and can treat the built-in parameter as
a way to stop things getting worse between runs.

## What I would do differently

- **Verify the feature is running before measuring its effect**, with a
  positive signal, not the absence of errors. The watchdog should have existed
  from the first measurement, not the fifth.
- **Measure before theorising.** The parallelism explanation cost a correction
  that a single `rw_worker_nodes` query would have prevented.
- **Isolate a suspicion before writing it down.** The duplicate scare was
  resolved correctly only because the paired sink was cheap; if it had been
  expensive I might have shipped the accusation.
