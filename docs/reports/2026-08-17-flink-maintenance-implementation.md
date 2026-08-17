# Implementation report: `flink-maintenance`

**2026-08-17.** What it took to build this stand, and what that says about the
approach. Companion to
[the measurement note](../notes/2026-08-17-flink-maintenance.md), which reports
what the tool *did*; this reports what it cost to make it do anything.

Written because the measurement notes in this series describe steady state, and
steady state is where a tool looks its best. Most of the cost of a maintenance
layer is paid before the first successful rewrite.

## What the approach is

Iceberg's own `TableMaintenance` for Flink, running as a long-lived streaming
job against tables four other tools already wrote. **No transport is added** —
the variable is maintenance, not ingestion. A live RisingWave writer keeps
committing while `RewriteDataFiles` rewrites underneath it.

## Footprint

| | |
|---|---|
| `MaintenanceJob.java` | 224 lines — **the only entry point that exists** |
| `flink/Dockerfile` | 84 lines (multi-stage: Maven build → Flink runtime) |
| `flink/pom.xml` | 65 lines |
| `flink/submit-maintenance.sh` | 61 lines |
| `flink/dv-probe.sql` | 61 lines |
| `risingwave/setup.sql` + `reset.sql` | 129 lines (the writer, ported) |
| compose + Makefile + env delta | +267 lines |
| **total new code** | **~890 lines, 224 of it compiled Java** |
| shared `dq/` instruments (also on `flink-cdc`) | 638 lines + 207 lines of tests |
| long-lived containers | 3 (JobManager, TaskManager, submitter) |

**The Java is not optional and that is the single most important fact about this
approach.** `TableMaintenance` has no SQL surface. There is no `CALL
system.rewrite_data_files(...)` in the Flink connector the way Spark has one.
Anyone who wants Iceberg's own maintenance on Flink writes and builds a Java
job, or does not use it.

That is a materially higher barrier than the `flink-cdc` branch, where the
entire transport is declarative SQL and a change costs a job restart rather than
an image rebuild.

## The first hour, and why it mattered

The brief demanded two premise checks be settled with output rather than by
reading documentation. Both were settled before any infrastructure existed, and
**both changed the plan**:

1. **`ConvertEqualityDeletes` exists in no released version.** Checked by
   unzipping the 1.10.2 and 1.11.0 `iceberg-flink-runtime-1.20` jars. The only
   match is `org.apache.iceberg.actions.ConvertEqualityDeleteStrategy`, an
   unrelated interface absent from the `maintenance/api` package. Had this been
   taken from the nightly docs, an entire measurement would have been designed
   around a task that cannot be run.
2. **Deletion vectors exist only in 1.11.0.** This decided the version pin. On
   1.10.2 the "can PyIceberg read a DV" question could not have been asked at
   all, only speculated about.

The whole API surface was then read with `javap` against the release jar rather
than from documentation, which is how the note can quote `partialProgressEnabled`
and state — correctly — that `max-concurrent-file-group-rewrites` **does not
exist** on the Flink builder. The brief had asked for that option to be quoted
if it made the difference; it is a Spark option. Reading the docs would have
produced a confident sentence about a knob that is not there.

**Cost: ~45 minutes. Highest-value time spent on the branch.**

## Every trap, in the order hit

### 1. The reference connector cannot reach a REST catalog without Hadoop

Not an error so much as a discovery, and it shaped the image. Every
`CatalogLoader` factory — including `CatalogLoader.rest` — takes an
`org.apache.hadoop.conf.Configuration`. A REST catalog never reads a Hadoop
config file, but the type has to load, so a Hadoop jar is mandatory on the
classpath.

And once `flink-shaded-hadoop-2-uber` is there it drags in Avro 1.7, which
shadows the Avro bundled inside `iceberg-flink-runtime`, because Flink builds
its classpath from a sorted `lib/` glob and `flink-shaded` sorts before
`iceberg-flink`. A jar starting with `a` sorts ahead of both and wins — hence
`avro-1.12.0.jar`, present as a *consequence of the Hadoop jar*, not as an
independent requirement.

### 2. The jar subtraction, done by measurement rather than by copying

The Fluss branch paid for six jars. Rather than copy the list, each was tested
against what `iceberg-flink-runtime-1.20-1.11.0.jar` already bundles:

```
S3FileIO      present  -> iceberg-aws          NOT needed
dev/failsafe  present  -> failsafe             NOT needed
avro          present  -> needed anyway (see trap 1)
aws sdk v2    ABSENT   -> iceberg-aws-bundle   needed
hadoop conf   ABSENT   -> hadoop uber          needed
```

`--add-opens=java.base/java.nio=ALL-UNNAMED` also turned out unnecessary — it
existed for Fluss's shaded Arrow reflection, and without Fluss in the chain
nothing needs it.

**Two jars and one JVM flag dropped, verified by running without them.** This
subtraction then transferred to the `flink-cdc` branch and worked first time
there, with zero classpath debugging on that branch.

### 3. Checkpoint directory ownership

```
java.io.IOException: Failed to create directory for shared state:
file:/flink-checkpoints/<job-id>/shared
```

**Cause:** Docker invents an unmounted volume's mount point as `root:root 0755`;
Flink runs as `flink`. **The error reads like a checkpointing misconfiguration
and is a file mode.** The Fluss branch hit the identical shape on `/tmp/fluss`.

**Fix:** create the directory with the right ownership in the image, before the
volume is mounted over it.

### 4. The live writer looked healthy and was not advancing

The most instructive failure on the branch, and it is a *finding* rather than a
setup problem.

```
io.debezium.DebeziumException: The connector is trying to read change stream
starting at ... lsn=LSN{0/AC30F58} ... timestamp=2026-08-14T10:02:02Z ...,
but this is no longer available on the server.
```

RisingWave's stored offset pointed at WAL from three days earlier; the slot was
gone and Postgres had recycled the segments. It resumes with
`snapshot.mode=no_data` so it cannot fall back to a re-snapshot, and runs with
`errors.max.retries = -1` so it retries that failure **forever instead of
failing**.

The container was up, no restart loop, nothing red. It was caught only because
the manifest counter showed the same snapshot id twice forty seconds apart.

**Generalises past this stand:** a writer whose failure mode is an infinite
retry is indistinguishable from a healthy idle writer unless you are watching
the thing it is supposed to produce. Liveness checks on the *process* would have
reported green throughout.

### 5. `docker compose run` recreated the JobManager and killed a running job

Submitting a second maintenance job via `docker compose run flink-maintenance`
restarted the JobManager, because the submitter declares it as a dependency. The
running RisingWave maintenance job died and was resubmitted
(`Connection refused: flink-jobmanager/172.19.0.8:6123`).

Measurement 1's tally had already been captured from the pre-restart job, so
nothing was lost, but it was luck rather than design. Later submissions use
`docker compose exec flink-jobmanager flink run`, which does not disturb running
jobs.

### 6. Two bugs in my own instrument, both of which would have produced a confidently wrong note

The `dq/delete_files.py` `operations` subcommand exists to report "N replace of
M snapshots" against Fluss's 0 of 22 — the branch's headline claim. It had two
defects:

- **`table.metadata.snapshots` is in table order, not clock order.** Taking a
  tail of it mixed hour-old snapshots into "the last 30".
- **`snapshot.summary.operation` is an enum whose `str()` is
  `'Operation.REPLACE'`.** Comparing it to `'replace'` reported **zero rewrite
  commits on a table that visibly had them** — the exact opposite of the claim
  the branch makes, on the exact number the branch rests on.

Both were caught because the printed listing showed a `replace` row while the
summary line said `0`, i.e. the tool contradicted itself on screen. Both are now
pinned by tests in `tests/test_operations_unit.py`.

**This is why the instruments were written before the measurements**, and why
they are committed rather than ad-hoc. An instrument built after the thing it
measures tends to be built to agree with it.

### 7. `DeleteOrphanFiles` reports success and deletes nothing

```
DeleteFilesProcessor  Deleted 0 files from table lakekeeper.ingestr.customers using bulk deletes
DeleteFilesProcessor  WARN  Deleted only 0 of 199 files ... using bulk deletes
LockRemover  Processing result TaskResult{taskIndex=1, ..., success=true, exceptions=[]}
```

It found 199 orphans, deleted 0, and reported `success=true, exceptions=[]`. Only
a WARN line dissents. It then repeated on every trigger, finding the same 199 and
deleting the same zero.

**Root cause is in the catalog, not the tool:** Lakekeeper's storage profile sets
`push-s3-delete-disabled: true`, so the vended credentials cannot delete objects.

**This also explains an older, previously-misattributed finding.** The dlt note
recorded that `drop_table` through the REST catalog left 143 objects in S3 and
filed it as a property of REST `drop_table`. It is not — it is this flag, and
every deletion path through this catalog behaves the same way, including
Iceberg's own orphan cleaner.

An operator watching `TaskResult` — which is what the API gives you, and what a
metric would be built on — would see a clean maintenance run forever.

## What the approach demands of an operator

1. **A Java build.** No SQL entry point exists. This is the barrier.
2. **A lock store.** `JdbcLockFactory` needs a database; the alternative is
   ZooKeeper. Chose JDBC on `postgres-meta` because this branch exists partly to
   *remove* ZooKeeper. Its own database, not the catalog's — a maintenance job
   able to write to the catalog's store is a different blast radius.
3. **Three long-lived containers to keep file counts bounded.** Maintenance is
   not a cron: `TableMaintenance` builds a continuous streaming graph that holds
   a task slot for its whole life whether or not it is rewriting anything.
4. **Scoping discipline on `DeleteOrphanFiles`.** It was scoped per table, never
   warehouse-wide, because the warehouse holds seven other labs' tables and a
   wide sweep is free to delete files it was not asked about.
5. **Verification that deletes actually happen.** See trap 7. Success is not
   evidence of deletion.

## What went right

- **The measurements themselves were almost frictionless once the job ran.**
  11 rewrite commits of 11 attempts, zero aborts, no tuning, defaults mostly
  untouched.
- **The headline was decisive rather than marginal.** Fluss: 6 of 45 and 0 of 22
  on the hot table. Here: 11 of 11, 6 `replace` of 40 snapshots, and zero
  `ValidationException` anywhere in the log. That is not a result that needed
  careful reading to interpret.
- **The repair worked and was cheap.** 200 data files and 199 equality-delete
  files holding 1.6 M stored records → one 230 KB file with 9 816 real rows, in
  5 min 42 s, taking PyIceberg from raising to 9 816 rows in 0.4 s.
- **The JDBC lock behaved exactly as documented.** Three concurrent maintenance
  jobs on three different tables ran without interfering; repeat triggers on a
  busy table logged `Lock is already held` and skipped.
- **Native arm64 throughout.** No emulation caveat on any timing number.

## Effort accounting

| phase | share |
|---|---|
| first-hour premise checks + `javap` API reading | ~15% |
| shared `dq/` instruments and their tests | ~20% |
| image, Java job, lock, writer (traps 1–5) | ~30% |
| measurements 1, 3, 4, 5 | ~15% |
| measurement 2, the ingestr repair | ~10% |
| measurement 7 and chasing trap 7 to its cause | ~10% |

**Instrument-building was the second-largest line and was worth every minute.**
It caught two bugs that would have inverted the branch's headline, and it is the
reason the `flink-cdc` branch's numbers are comparable to these — the freshness
ratio came out 2.12× here and 2.02× there, a mutual confirmation only because
one piece of code produced both.

## How this approach compares

Against the transport built on the `flink-cdc` branch, which shares this
infrastructure:

| | this branch | `flink-cdc` |
|---|---|---|
| entry point | **Java only** | Flink SQL |
| build step | Maven, multi-stage image | none |
| new code | 224 lines Java + ~660 config | ~530 lines, all declarative |
| iterate on a change | rebuild an image | restart a job |
| what broke | file modes, catalog permissions, my own instrument | source-side (slots, publication race) |
| failure visibility | **poor** — `success=true` on a no-op | good — jobs fail loudly |

The two are complements, not alternatives, and that is the most useful
cross-branch conclusion. The `flink-cdc` transport writes one equality-delete
file per data file on every table, making all four unreadable to PyIceberg
including the insert-only one. This branch repairs exactly that shape of table
back to readable in minutes. **Running that transport without this kind of
maintenance job is a decision to accumulate unreadable tables** — and the
untreated RisingWave curve (+8.2 delete files/min against this branch's
−6.9/min) is what that decision looks like over eighteen minutes.

## What I would do differently

- Verify the writer is actually advancing **before** starting a measurement
  window, not by noticing a repeated snapshot id partway through. A one-line
  precondition check would have saved the false start.
- Submit ad-hoc jobs with `exec` from the first one, never `compose run`, so a
  measurement in flight is never at the mercy of a dependency restart.
- Treat `success=true` from any deletion task as unverified until an object count
  confirms it. Trap 7 was found by counting S3 objects, not by reading results.
- Keep the instrument's self-consistency checks — the `operations` bug was caught
  only because the listing and the summary disagreed on screen. That was
  accidental; it should be deliberate.
