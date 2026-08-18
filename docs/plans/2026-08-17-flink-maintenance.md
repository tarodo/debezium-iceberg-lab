# Design: `flink-maintenance`

Iceberg's own `TableMaintenance` for Flink, run against the tables the other
four tools in this series already wrote.

This branch adds **no transport**. The variable is maintenance, not ingestion.
Every table under test was written by a tool that is already measured and
already published; what changes is that something now rewrites those tables
while a writer keeps writing.

## Why this branch exists

Four tool runs produced one shared diagnosis: compaction is the load-bearing
component nobody advertises. Fluss committed 6 rewrite attempts out of 45 and
**zero** on the hot table across 22 consecutive snapshots. ingestr left 1.25 M
records behind 161 equality-delete files and neither reader would open the
table. RisingWave grew delete files 153 → 300 in eighteen minutes.

> **Correction, 2026-08-18.** The clause that stood here — "RisingWave has no
> compaction path at all" — is false, and it was inherited from two sentences in
> `docs/notes/2026-08-14-risingwave.md` rather than from anything this branch
> measured. RisingWave v2.7.0 shipped `files-with-delete` Iceberg compaction and
> the stand ran v3.0.2, so the feature was in the image. It defaults to
> `enable_compaction = false` and `risingwave/setup.sql` never set it, so the
> 153 → 300 curve is RisingWave **with its maintenance switched off**, not
> RisingWave without maintenance. The measurement stands; the explanation did
> not. Re-measured on branch `risingwave-defaults`.

Not one of the four labs ran an external compaction. The diagnosis is measured;
the treatment is untested. This branch tests the treatment.

## Baseline, measured 2026-08-17 before any work

The four labs' tables survive in the shared warehouse. Counters below are from
snapshot summary properties — **the note must not quote them**, they exist here
only to establish that the targets are in the state the briefs describe.

| table | format | snapshots | records | data files | delete files (summary) |
|---|---|---|---|---|---|
| `ingestr.customers` | v2 | 200 | 1 595 598 | 200 | 199 (eq 1 588 266) |
| `risingwave.customers` | v2 | 81 | 8 795 | 529 | **0** |
| `fluss.dbz_inventory_customers` | v2 | 26 | 6 356 | 26 | 27 (eq 617 / pos 70) |
| `cdc.dbz_inventory_customers` | v2 | 25 | 5 766 | 25 | 25 (eq 5 645) |

`risingwave.customers` reporting `total-delete-files = 0` on a table that
carries hundreds of them is the summary defect the RisingWave run found. It is
reproduced here on the first read, before anything was changed, which makes it a
property of the writer rather than of this branch's tooling.

Every target table is **v2**. Deletion vectors require v3. The upgrade is
metadata-only but it is a step, and it belongs in Deviations.

## First-hour checks — both settled with output, before the spec was written

### 1. `ConvertEqualityDeletes` does not exist in any released Iceberg version

```
$ unzip -l iceberg-flink-runtime-1.20-1.11.0.jar | grep -i ConvertEqualityDeletes
   org/apache/iceberg/actions/ConvertEqualityDeleteStrategy.class
$ unzip -l iceberg-flink-runtime-1.20-1.10.2.jar | grep -i ConvertEqualityDeletes
   org/apache/iceberg/actions/ConvertEqualityDeleteStrategy.class
```

The single match is `org.apache.iceberg.actions.ConvertEqualityDeleteStrategy`,
a long-standing strategy interface in the `actions` package. It is **not** a
`TableMaintenance` task: the `org/apache/iceberg/flink/maintenance/api/`
listing contains no such class in either version.

Checked releases: 1.10.2 and 1.11.0, the two most recent with an
`iceberg-flink-runtime-1.20` artifact. The task appears in nightly documentation
only.

**Consequence:** measurement 3 reduces to `RewriteDataFiles`, which is the
contingency the brief names. The note reports this as the answer to the check,
not as a failure of the run.

### 2. Deletion vectors exist only in 1.11.0

```
$ unzip -l iceberg-flink-runtime-1.20-1.11.0.jar | grep -i DeletionVector
   org/apache/iceberg/DeletionVector.class
   org/apache/iceberg/DeletionVectorStruct$Builder.class
   org/apache/iceberg/DeletionVectorStruct.class
$ unzip -l iceberg-flink-runtime-1.20-1.10.2.jar | grep -i DeletionVector
   (no matches)
```

**Consequence:** pin **Iceberg 1.11.0**. It is the only release that can produce
a deletion vector at all, which is what keeps the "can PyIceberg 0.11.1 read a
DV" question answerable on this stand. With 1.10.2 the question could not be
asked, only speculated about.

### 3. Still open, to be settled during the run

- Whether PyIceberg 0.11.1 reads a deletion vector. Settled by building the
  smallest possible v3 table carrying one — upgrade a small table to
  `format-version=3`, produce a DV through `RewriteDataFiles` on a table with
  position deletes, read it. Executed, not reasoned about.
- Which of the Fluss branch's six jars are unnecessary once Fluss is out of the
  chain. That is a subtraction worth reporting.

## Decisions

### Iceberg 1.11.0, Flink 1.20, `flink:1.20-java17`

`flink:1.20-java17` publishes `linux/arm64`. Nothing in this branch runs under
emulation, which is stated once and then not repeated next to every timing
number. This is the first branch in the series where that is true.

### Lock factory: JDBC against `postgres-meta`

`TableMaintenance` ships `JdbcLockFactory` and `ZkLockFactory`. The stand has
`postgres-meta` already; ZooKeeper existed only for Fluss and this branch drops
it. Running ZooKeeper solely for a lock would add a service to answer a question
about service count.

The factory takes `(String uri, String lockId, Map<String,String> properties)`
and honours `INIT_LOCK_TABLES_PROPERTY`, so it creates its own tables. It gets
its own database on `postgres-meta`, not Lakekeeper's — a maintenance job that
can write to the catalog's own database is a different blast radius than the
one being measured.

Concurrent commits are precisely what this run is about, so the lock choice is
reported with its reason rather than mentioned.

### Live writer: RisingWave

Measurements 1, 3, 4 and 5 need a writer that keeps writing. RisingWave is it:

- measurement 4 must re-run the RisingWave growth curve with maintenance on,
  using the **identical** writer, interval and window, or the two curves are not
  comparable;
- measurement 3's targets are the RisingWave and ingestr namespaces;
- RisingWave's own compaction was off in this stand (`enable_compaction`
  defaults to false and `setup.sql` never set it), so its tables accumulate
  delete files untreated, which makes them an honest target for an external
  rewrite. **This is not the same as the product having no compaction** — see
  the correction above;
- it costs one container.

The brief explicitly drops ZooKeeper, the Fluss coordinator, the tablet server
and the tiering submitter, so the Fluss chain is not available as the live
writer even though `fluss.dbz_inventory_customers` is the table Fluss's own
compactor failed on.

**Measurement 1 therefore runs twice**: against `risingwave.customers` with the
writer running, and against `fluss.dbz_inventory_customers` static. Fluss's
compactor did not fail on a static table — it failed on a moving one. Running
both isolates the concurrency question from the implementation question, and the
static pass is the control that makes the live number mean something.

### The job is a job, not a service

`TableMaintenance.forTable(env, tableLoader, lockFactory)` builds a Flink
streaming graph that is submitted, runs, and is supervised. Measurement 6 asks
whether maintenance is a service or a job; the answer is written into the
architecture rather than asserted, and the submitter container is counted.

## Architecture

Service count: **9**. Lab 1 was 6, the Fluss chain 12; this lands between, as
the brief predicts.

```
postgres-source --WAL--> risingwave --REST--> lakekeeper --> postgres-meta
      ^                      |                    ^              ^
   datagen                   +--S3--> minio       |              | JDBC lock
                                        ^         |              |
        flink-jobmanager + flink-taskmanager ------+--------------+
                    ^
          maintenance-submitter (one-shot per run, supervised)
```

| container | why it is here |
|---|---|
| `postgres-meta` | Lakekeeper's catalog store; also the JDBC lock store |
| `minio` | object store |
| `lakekeeper` | REST catalog |
| `postgres-source` | the unchanged source |
| `datagen` | the unchanged load, `DATAGEN_INTERVAL_SECONDS=2` |
| `risingwave` | the live writer under measurement |
| `flink-jobmanager` | runs the maintenance graph |
| `flink-taskmanager` | executes rewrite tasks |
| `maintenance-submitter` | submits and supervises; the service-or-job answer |

### New directory `flink/`

```
flink/
  Dockerfile            multi-stage: maven build -> flink runtime
  pom.xml               iceberg-flink-runtime-1.20:1.11.0, provided-scope Flink
  src/main/java/lab/MaintenanceJob.java
  submit-maintenance.sh submit + supervise, mirrors fluss/submit-tiering.sh
```

**Build stage** `maven:3.9-eclipse-temurin-17` compiles the job. **Runtime
stage** `flink:1.20-java17` plus the jar set inherited from the Fluss branch,
each carried for a reason that this branch re-tests:

| jar | inherited reason | re-tested here |
|---|---|---|
| `iceberg-aws-bundle` | S3FileIO's shaded AWS SDK v2 | expected necessary |
| `failsafe` | `iceberg-aws` declares it at runtime scope | expected necessary |
| `avro-1.12` | sorts ahead of the Hadoop uber jar's Avro 1.7 | only if the uber jar is kept |
| `flink-shaded-hadoop-2-uber` | Fluss's fetcher needed `HdfsConfiguration` | **suspected unnecessary** without Fluss |
| `flink-metrics-prometheus` | commit duration as a metric, not a log grep | necessary for measurement 5 |
| `--add-opens=java.base/java.nio=ALL-UNNAMED` | Fluss's shaded Arrow reflection | **suspected unnecessary** without Fluss |

The two suspected-unnecessary entries are removed first and added back only if
something breaks. Whichever way it goes is the subtraction the brief asks for,
and it is reported with the error that forced it.

### The job, against the verified 1.11.0 API

Every method below was confirmed by `javap` against the release jar, not read
from documentation. The full dump is committed with the note.

```java
TableMaintenance.forTable(env, tableLoader, lockFactory)
    .rateLimit(Duration.ofMinutes(rateLimitMinutes))
    .lockCheckDelay(Duration.ofSeconds(lockCheckDelaySeconds))
    .parallelism(parallelism)
    .add(RewriteDataFiles.builder()
        .partialProgressEnabled(partialProgress)
        .partialProgressMaxCommits(maxCommits)
        .deleteFileThreshold(deleteFileThreshold)
        .minInputFiles(minInputFiles)
        .targetFileSizeBytes(targetFileSize)
        .maxFilesToRewrite(maxFilesToRewrite)
        .rewriteAll(rewriteAll)
        .scheduleOnInterval(Duration.ofSeconds(intervalSeconds)))
    .append();
```

Two notes the brief's own wording makes necessary:

- The brief asks for `max-concurrent-file-group-rewrites` to be quoted if it
  made the difference. **That option does not exist in the Flink builder** — it
  is a Spark action option. The Flink surface offers `parallelism(int)` on both
  `TableMaintenance` and the task builder, plus `maxFileGroupSizeBytes` and
  `maxFileGroupInputFiles`. The note says so rather than quoting an option that
  is not there.
- `MaintenanceTaskBuilder` exposes `scheduleOnEqDeleteFileCount(int)` and
  `scheduleOnEqDeleteRecordCount(long)`. These are the natural triggers for
  equality-delete-driven maintenance and are used for measurement 4, where the
  question is whether maintenance can keep up with a writer that produces
  ~12 delete files per minute.

`ExpireSnapshots.builder()` (`maxSnapshotAge`, `retainLast`,
`cleanExpiredMetadata`) and `DeleteOrphanFiles.builder()` (`location`, `minAge`,
`prefixMismatchMode`, `usePrefixListing`) cover measurement 7.

Every knob is an environment variable so a run is reproducible from the note
without editing Java.

### `DeleteOrphanFiles` is scoped per table, never warehouse-wide

`location()` is set to the table's own location and `minAge` to a conservative
value. The warehouse is shared with six other labs' tables; a warehouse-wide
orphan sweep could delete files belonging to tables this branch is not
measuring. The scoping is a safety decision and is stated in the note.

## Shared instruments, committed to `dq/`

Four labs produced delete-file counts by four methods: `dq/fluss_measure.py`
read snapshot summary properties, and the dlt, ingestr and RisingWave numbers
came from ad-hoc code that is not in the repository at all. One number, four
methods, no shared instrument. This branch ends that.

### `dq/delete_files.py` — the manifest-reading counter

The single source of every delete-file count in both notes. Reads **manifests**,
never summary properties.

| subcommand | output |
|---|---|
| `count <ns.table>` | data files, equality-delete files, position-delete files, deletion vectors, bytes, record counts — all from manifest entries |
| `curve <ns.table> --minutes N --interval S` | the same counts sampled over time, for growth curves |
| `compare --before A.json --after B.json` | before/after diff for rewrite measurements |
| `summary-vs-manifest <ns.table>` | the summary number printed next to the manifest number |

`summary-vs-manifest` exists so the RisingWave discrepancy is reproducible on
demand rather than described. A note that claims the summary lies should be able
to show it in one command.

Counting is by `content` on the manifest entry: `0` data, `1` position deletes,
`2` equality deletes; a position-delete entry carrying deletion-vector fields is
counted as a DV and reported on its own line. The v3 distinction matters because
this branch is the first in the series that can create one.

### `dq/freshness.py` — both definitions in one instrument

The series mixes snapshot age with end-to-end sentinel latency, so its
comparison table is wrong by roughly 2×. Snapshot age lands near half the commit
interval for a sawtooth; sentinel latency lands near the full interval. This
branch is the one that fixes it.

| subcommand | definition |
|---|---|
| `snapshot-age <ns.table> --minutes N` | age of the latest snapshot, sampled; plus observed commit interval |
| `sentinel <ns.table> --keys N` | write a tagged row to Postgres, poll the lake until it lands, report the distribution |
| `both <ns.table> --minutes N` | runs the two together and prints them side by side |

Both instruments are carried to `flink-cdc` by cherry-pick, so the two branches
report the same numbers by the same method.

## Measurements

| # | question | procedure | writer |
|---|---|---|---|
| 1 | does an external rewrite win where Fluss lost? | `RewriteDataFiles` on `risingwave.customers`; attempts / commits / aborts with the **verbatim** exception per abort; manifest counts before and after; ratio stated so it reads next to Fluss's 6 of 45. Repeated static on `fluss.dbz_inventory_customers` as control. | live + static |
| 2 | does the ingestr table come back? | writer **stopped** and said so. Wall clock, bytes read/written, files before/after; PyIceberg 0.11.1 and DuckDB **verbatim** before and after; cost as a ratio against 9 000 logical rows. | stopped |
| 3 | `ConvertEqualityDeletes` | already answered: absent from every released version. Reduces to `RewriteDataFiles` against the RisingWave and ingestr namespaces, plus the v3/DV probe for the PyIceberg question. | live |
| 4 | growth curve, maintenance on vs off | `dq/delete_files.py curve`, identical interval and identical 18-minute window, maintenance running. Reported beside RisingWave's untreated 153 → 300. | live |
| 5 | what maintenance costs the writer | commit success rate from Iceberg's `CommitReport` in the TaskManager log; **both** freshness definitions; source-side slot lag, `catalog_xmin`, walsender count via `dq/source_metrics.py` | live |
| 6 | what is running now | `docker compose ps` with the count; what each container is for; service or job, answered plainly | — |
| 7 | snapshot and orphan bookkeeping | `ExpireSnapshots` and `DeleteOrphanFiles`; the orphan count is a finding — the dlt run left 143 objects in S3 after a "clean" drop; what a real maintenance layer changes about `dq/maintenance.py` | — |

Measurements 1, 3, 4 and 5 run with the writer live. Measurement 2 stops it and
labels itself as measuring a different thing.

## Deviations register

Kept in the note, appended to as the run proceeds. Already known:

1. `ConvertEqualityDeletes` unavailable in every released version; measurement 3
   reduces to `RewriteDataFiles`.
2. Every target table is v2; a v3 upgrade is required before a deletion vector
   can exist, and is metadata-only.
3. The live writer is RisingWave rather than the Fluss chain, because the brief
   drops the Fluss services. The static Fluss pass is the compensating control.
4. `DeleteOrphanFiles` is table-scoped, not warehouse-scoped, because the
   warehouse is shared with six other labs.

## Deliverable

`docs/notes/2026-08-17-flink-maintenance.md`, to the standard of
`docs/notes/2026-08-04-catalog-outage.md`: executed output with the commands
that produced it, not prose about what should happen.

## Definition of done

- All seven measurements have an answer, or an explicit "unanswered" **with its
  conditions named**.
- Both first-hour premise checks are settled with output. Neither is settled by
  reasoning about documentation. *(Both already are, above.)*
- Measurement 1 reports a ratio that can be read directly against Fluss's 6 of 45.
- Measurement 2 reports both readers, verbatim, before and after.
- **Every delete-file count in the note comes from manifests, and the note says
  so explicitly.**
- Both freshness definitions appear wherever freshness appears.
- A negative result with its conditions named is a result. Without conditions it
  is noise.
- `dq/delete_files.py` and `dq/freshness.py` are committed and are the only
  source of their respective numbers.

## Implementation plan

Ten phases. Each ends in a commit; each measurement phase ends with its output
captured into the note before the next begins, so a run that has to stop early
still leaves everything it proved.

### Phase 1 — shared instruments, before any infrastructure

`dq/delete_files.py` and `dq/freshness.py`, with unit tests for the pure parts
(`tests/test_delete_files_unit.py`) runnable via `make verify-unit` without a
stand. Validate `count` against the four baseline tables and confirm
`summary-vs-manifest` reproduces the RisingWave discrepancy on `risingwave.customers`.

Written first on purpose: every later measurement quotes these numbers, and an
instrument built after the thing it measures tends to be built to agree with it.

*Done when:* `count` and `summary-vs-manifest` produce output for all four
baseline tables, and the RisingWave summary/manifest disagreement is reproduced
in one command.

### Phase 2 — capture the before-state

Full manifest-level before-state for every table this branch will touch, into
`docs/notes/data/2026-08-17-before/*.json`, plus verbatim PyIceberg 0.11.1 and
DuckDB reads of `ingestr.customers` (traceback or exit code, whichever comes).

This is the irreversible boundary: after phase 6 the ingestr table's original
state is gone. The evidence behind the published ingestr and RisingWave notes
must be preserved before that, as a JSON artifact and as quoted output.

*Done when:* before-state JSON exists for all targets and both readers'
verbatim behaviour on `ingestr.customers` is recorded.

### Phase 3 — Flink infrastructure, minimal jar set

`flink/Dockerfile`, `flink/pom.xml`, `MaintenanceJob.java`, compose services
`flink-jobmanager` / `flink-taskmanager`, `make up-maint`. Start **without**
`flink-shaded-hadoop-2-uber`, without `avro-1.12` and without the `--add-opens`
flag; add back only what an actual error demands, recording the error.

*Done when:* the JobManager is healthy, a trivial job reads an Iceberg table
through Lakekeeper with S3FileIO, and the jar subtraction is recorded with the
errors that decided it.

### Phase 4 — the maintenance job and the JDBC lock

Full `MaintenanceJob.java` against the verified API; `JdbcLockFactory` on its
own database in `postgres-meta`; `submit-maintenance.sh` submits and supervises;
every knob an environment variable.

*Done when:* a `RewriteDataFiles` run commits against a quiet table and the lock
table is visible in `postgres-meta`.

### Phase 5 — RisingWave as the live writer

Port `risingwave/setup.sql` and the compose service from the `risingwave`
branch; `make rw-sql`. Confirm it is writing and that the source-side slot is
where `dq/source_metrics.py` expects it.

*Done when:* `docker compose ps` shows the 9 services and `risingwave.customers`
is gaining snapshots.

### Phase 6 — measurements 1, 3, 4, 5 (live writer)

In order, capturing output as each completes:

1. **M1 live** — `RewriteDataFiles` on `risingwave.customers`, writer running.
   Attempts / commits / aborts, verbatim exception per abort, manifest counts
   before and after, the ratio against Fluss's 6 of 45.
2. **M1 static** — the same against `fluss.dbz_inventory_customers`, writer
   absent. The control.
3. **M4** — 18-minute curve, identical interval and window to the RisingWave
   run, maintenance on. Reported beside the untreated 153 → 300.
4. **M5** — `CommitReport` from the TaskManager log, both freshness definitions,
   source-side metrics throughout.
5. **M3** — the v3 upgrade and DV probe: upgrade a small table to
   `format-version=3`, produce a deletion vector, read it with PyIceberg 0.11.1
   and DuckDB. This settles the second first-hour check with output.

*Done when:* each has a number or an explicit unanswered-with-conditions.

### Phase 7 — measurement 2, the ingestr repair

Writer stopped, and the note says so. `RewriteDataFiles` against
`ingestr.customers` — 200 snapshots, 1.6 M records, 199 delete files. Wall
clock, bytes read and written, files before and after, both readers verbatim
again, and the cost as a ratio against 9 000 logical rows.

The most likely failure is memory: DuckDB was `OOMKilled` at 8 GB on this table
and the TaskManager has less. If the rewrite cannot complete, **that is the
result** — reported with the stage it failed at and the configuration it failed
under, not retried until it flatters the tool.

*Done when:* the table is repaired and both readers are re-run, or the failure
is recorded with its stage and conditions.

### Phase 8 — measurement 7, bookkeeping

`ExpireSnapshots` and `DeleteOrphanFiles`, the latter table-scoped with a
conservative `minAge`. Report the orphan count — the dlt run left 143 objects in
S3 after a "clean" `drop_table`, so this stand should have orphans and the count
is a finding. Say what a real maintenance layer changes about `dq/maintenance.py`,
which today can only expire snapshots.

*Done when:* both tasks have run and the orphan count is recorded.

### Phase 9 — measurement 6 and the note

`docker compose ps` with the count and the service-or-job answer. Then
`docs/notes/2026-08-17-flink-maintenance.md` assembled from captured output.

*Done when:* the note covers all seven measurements against the definition of
done above.

### Phase 10 — verification

Re-read the note against its definition of done: every delete-file count traced
to `dq/delete_files.py`, both freshness definitions present wherever freshness
appears, measurement 1's ratio directly comparable to 6 of 45, measurement 2's
readers verbatim before and after, every unanswered question carrying its
conditions.

*Done when:* `make verify-unit` passes and each definition-of-done bullet is
checked against the note.

### Risk register

| risk | signal | response |
|---|---|---|
| ingestr rewrite exceeds container memory | TaskManager OOM / job failure | report as measurement 2's result with stage and config; try `maxFilesToRewrite` and `partialProgressEnabled` and report what changed |
| Maven build cannot resolve dependencies offline | build stage fails | vendor a `.m2` cache layer; record as a Deviation |
| the rewrite never triggers | no `RewriteDataFiles` task in the Flink UI | the schedule predicate is unmet — lower `scheduleOnInterval` / `minInputFiles`, and quote the option that made it fire |
| RisingWave commits and rewrite commits deadlock | both stall on the JDBC lock | this is a measurement-1 finding, not a bug to hide; record the lock wait and the `lockCheckDelay` in force |

## Credit

- Compaction against a live stream — **Niyazi Garagashli**, in the public thread
  under the 2026-08-06 post: "or until maintenance starts rewriting hot partition."
- The equality-delete framing — **Yingjun Wu (RisingWave)**, whose warning "if
  delete files accumulate, read amplification becomes severe" this branch tries
  to treat rather than restate.
- The V4 deprecation thread — proposed by **Russell Spitzer** (October 2024),
  stalled on the absence of an alternative for streaming, revived by
  **Huaxin Gao** (July 2026). "V4 is discussing deprecation" is accurate;
  "V4 removes equality deletes" is not.
