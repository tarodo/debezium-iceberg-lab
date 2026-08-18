# Lab task: the two RisingWave defaults we never set

## Why

The RisingWave note (`docs/notes/2026-08-14-risingwave.md`) says this, twice:

> RisingWave documents no automatic Iceberg compaction.
> RisingWave exposes none for the Iceberg sink, which is the finding.

**Both statements are wrong for the version that run used.** Checked 2026-08-18 against the
vendor changelog and docs:

- **v2.4.0** (2025-05-21) — «Supports exactly once consistency semantics for Iceberg sink.»
- **v2.7.0** (2025-12-13) — «Technical preview: Supports **files-with-delete Iceberg compaction**
  and introduces additional compaction parameters.» Same release: «Supports `is_exactly_once` for
  Iceberg sink **by default**.»
- **v3.0.1** (2026-06-30) — «Adds a write-stop snapshot gate for Iceberg sinks through
  `compaction.max_snapshots_num`. When compaction is enabled, the default threshold is `1000`.»

The stand ran **`risingwavelabs/risingwave:v3.0.2`**. Both features were in the image.

`risingwave/setup.sql` contains neither `enable_compaction` nor `is_exactly_once` — confirmed by
grep across the whole branch. `enable_compaction` defaults to **`false`**, so it was off.
`is_exactly_once` defaults to **`true`**, so it was on and nobody attributed the result to it.

**So the measurement stands and the explanation does not.** The run measured RisingWave *with its
maintenance switched off* and the note reported that RisingWave *has no maintenance*. Those are
different claims and the second one is false.

Two consequences, and they point in opposite directions:

- **Compaction.** The published growth curve (equality-delete files 153 → 300 in eighteen minutes)
  may be an artefact of a default rather than a property of the product. Until this is re-run, the
  series cannot say whether a transport needs an external rewrite job or not — which is the
  conclusion the 2026-08-20 post rests on.
- **Exactly-once.** The «0 duplicate live rows after SIGKILL» result has a documented mechanism
  that the note never names. Good news, but unattributed evidence is not evidence: nothing in that
  run distinguishes «exactly-once worked» from «the kill happened at a harmless moment».

## Scope, and what this task is not

**This task changes exactly two sink parameters and re-measures.** Same source, same load
(`DATAGEN_INTERVAL_SECONDS=2`), same catalog, same object store, same four tables, same
instruments. Nothing else moves. If anything else moves, the comparison against the 2026-08-14 run
is void.

It does **not** cover: the source-side survival questions (separate task,
`docs/plans/*-source-survival.md`), the ingestr table (a different tool's namespace; RisingWave
compacts only its own sink targets), or Iceberg's Flink `TableMaintenance`, already measured at
11 commits of 11 on branch `flink-maintenance`.

**Branch:** `risingwave-defaults`. Do not merge to `main` until the note exists.

---

# Phase A — the two-hour answer

**Phase A exists because a post depends on it.** Run it first, report it on its own, and do not
wait for Phase B to write it down. Four steps, nothing else.

### A0. First hour: does `enable_compaction = true` even start here?

The docs state a prerequisite:

> Automatic Iceberg maintenance requires a **dedicated compactor node**. Before enabling
> `enable_compaction = true`, ensure your cluster has at least one compactor node deployed.

The stand runs `single_node`, which the existing note describes as packing meta, compute, frontend
and compactor into one container. **Whether that satisfies the requirement is unknown.** Settle it
with output before building anything on top:

- create one sink with `enable_compaction = 'true'` and see whether it is accepted
- confirm from the logs that a compaction task actually runs, not merely that DDL succeeded
- if it needs a real compactor node, deploy one and **record the new service count** — that number
  goes straight into the price list, because the whole appeal of this tool was 6 services

**If it cannot run at all in this deployment mode, that is the Phase A answer**, and it is a
publishable one: the feature exists, and not in the shape this stand can use. Say so and stop.

### A1. Turn it on, with the mode that matches the problem

```
enable_compaction = 'true'
compaction_interval_sec = <short enough to observe inside the window>
compaction.type = 'files-with-delete'
```

`compaction.type` defaults to `full`. The `files-with-delete` mode is the one that targets data
files carrying delete files, which is the entire problem in this series. **Run both if time
allows, and say which produced which number** — do not silently pick one and report it as
«compaction».

Record every parameter used, with its default beside it.

### A2. The curve, same instrument, same window

`dq/delete_files.py curve`, **18 minutes, 30-second interval, counted from manifests**, exactly as
the two existing runs did. Any deviation in window or instrument makes the three-way comparison
worthless.

The comparison table this produces is the deliverable of Phase A:

| | equality-delete files | rate |
|---|---|---|
| RisingWave, untreated (2026-08-14) | 153 → 300 | **+8.2 / min** |
| Iceberg `RewriteDataFiles` (2026-08-17) | 235 → 110 | **−6.9 / min** |
| **RisingWave `enable_compaction` (this run)** | ? | **?** |

Report data files, equality-delete files, position-delete files, deletion vectors and records —
all five, all from manifests. **Not from the snapshot summary:** that instrument was already shown
to report `total-delete-files = 0` on a table carrying 314.

### A3. Both readers, verbatim, before and after

The binary outcome. Same versions as every other run in the series, PyIceberg 0.11.1 and
DuckDB 1.5.5, against `risingwave.customers`:

- before: known to raise `ValueError: PyIceberg does not yet support equality deletes`
- after: paste whatever comes out, rows or traceback

**Then say which of three things happened**, because they are not the same result:

1. equality deletes went to zero and PyIceberg reads the table
2. equality deletes fell but did not reach zero, and PyIceberg still refuses (this is what
   `RewriteDataFiles` did on the Fluss table: 25 → 15, correct behaviour, still unreadable)
3. equality deletes were converted to position deletes or deletion vectors, and PyIceberg reads it

Outcome 3 would be the strongest result in the whole series, because `ConvertEqualityDeletes` does
not exist in any released Iceberg version and this would be a shipping product doing it anyway.
**Do not assume it. Report the file contents.**

### A4. Fix the note

Correct the two wrong sentences in `docs/notes/2026-08-14-risingwave.md`. Replacement of the form:
compaction exists in this version, ships disabled by default, and this run did not enable it.
Keep the original measurement and label it as «untreated».

The «Unanswered» section of that note gets the same correction: the open question was never «does
RisingWave have compaction» but «does its compaction resolve equality deletes».

---

# Phase B — the full measurement

### B1. Does it win against a live stream?

The question Niyazi Garagashli asked, now with two answers to compare against: Fluss's built-in
compaction committed **6 rewrites of 45** and **zero across 22 snapshots on the hot table**;
Iceberg's `RewriteDataFiles` committed **11 of 11 with zero aborts**.

Run with the generator going, on `customers` (8 of the generator's 11 operations). Report
attempts, commits, aborts, and the verbatim exception on each abort. If it conflicts, is it the
same `ValidationException: Cannot commit, found new delete for replaced data file` that Fluss hit,
or something else?

### B2. What does it cost the writer?

While compaction runs:

- freshness, **both definitions**, via `dq/freshness.py both` — against the untreated 2026-08-14
  numbers (sentinel p50 29.72 s) and the `flink-maintenance` numbers (age p50 14.2 s, sentinel p50
  30.2 s, ratio 2.12×)
- the observed commit interval, against the configured `commit_checkpoint_interval = 30`, which
  told the truth in both previous runs
- CPU and memory of the container, since in `single_node` the compactor shares one process with
  compute and frontend. **This is the interesting one:** a compactor packed into the same
  container as the stream processor is a different risk from a separately scalable node, and the
  vendor documents the split precisely because it «will not interfere with your streaming
  workloads».

### B3. The write-stop snapshot gate

v3.0.1 added `compaction.max_snapshots_num`, default `1000`, described as a **write-stop** gate
for Iceberg sinks when compaction is enabled.

**Turning compaction on appears to introduce a new failure mode**, and this series has been burned
by exactly that shape before: Fluss's tiering committed once and then died silently while looking
healthy. Settle the semantics with output, not with reading:

- what the gate actually does at the threshold — blocks the sink, drops writes, or something else
- how it surfaces: an error, a log line, a metric, or silence
- whether a stalled compactor can drive a healthy sink into it

Lower the threshold to reach it inside a lab window rather than waiting for 1000 snapshots, and
say what value was used.

### B4. Attribute the exactly-once result

The SIGKILL result stands unattributed. Prove the mechanism by removing it:

- re-run the SIGKILL test with `is_exactly_once = 'false'`, everything else unchanged
- report duplicate live rows by key count

If duplicates appear, exactly-once is what prevented them and the original result is explained. If
they do not, the kill is landing somewhere harmless and **the original test never had the power to
detect a duplicate** — which is worth knowing, because that same test is quoted for five other
tools in this series.

Also record what the vendor's condition costs: exactly-once «requires sink decoupling to be
enabled (the default behavior). If you `SET sink_decouple = false;`, exactly-once semantics will
be automatically disabled for the sink.» If sink decoupling turns out to matter for the
source-survival task as an internal buffer, then **exactly-once and source protection are the same
switch**, and that tradeoff belongs in the note.

### B5. Snapshot expiration and manifest rewrite

Two more parameters left at their defaults, both cheap to include now that the job runs:

- `enable_snapshot_expiration`, default `false`
- `enable_manifest_rewrite`, default `false` for external sinks

The `flink-maintenance` branch found that `ExpireSnapshots` released 199 objects, while
`DeleteOrphanFiles` found 199 orphans, deleted **0**, and reported `success=true` — because
Lakekeeper's storage profile sets `push-s3-delete-disabled: true`. **Check whether RisingWave's
expiration hits the same wall**, and whether it reports the failure any better than Iceberg's own
task did. If it also reports success while deleting nothing, that is a finding about the catalog,
not about either tool, and it is worth stating once and clearly.

## Also record

- Every parameter set, with its default beside it, in one table.
- Service count before and after, and whether a dedicated compactor node was needed.
- Versions: RisingWave, Iceberg, PyIceberg, DuckDB, Lakekeeper.
- Whether anything runs under emulation.
- The time-series files under `docs/notes/data/`, as the other branches do.

## Deliverable

`docs/notes/<date>-risingwave-defaults.md`. **Phase A may be reported first, as its own section,
before Phase B is finished** — a post depends on it.

## Definition of done

- The first-hour question is settled with output: compaction either runs in this deployment mode
  or it does not.
- The three-way curve table is complete, all counts from manifests.
- Both readers reported verbatim, before and after, and the outcome is classified as one of the
  three cases in A3.
- The two wrong sentences in the 2026-08-14 note are corrected, and the original measurement is
  kept and relabelled rather than deleted.
- B4 states plainly whether the exactly-once test has the power to detect a duplicate at all.
- Every claim is something this run produced. A question that could not be answered is listed as
  unanswered with its conditions named.
- A negative result with its conditions named is a result. **A negative result here is fully
  publishable**: «the vendor ships compaction, it runs, and the table is still unreadable» is a
  stronger sentence than the one the series currently has.

## Credit

Compaction against a live stream — **Niyazi Garagashli**, in the public thread under the
2026-08-06 post. The equality-delete framing and the hybrid this series confirmed —
**Yingjun Wu (RisingWave)**.

The error itself was found by a reader question about whether the commenters' problems recur on
RisingWave. Nobody would have looked otherwise: the note asserted the absence of a feature, and an
assertion of absence is the one kind of claim a measurement never contradicts on its own.
