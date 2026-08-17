# Implementation report: `flink-cdc`

**2026-08-17.** What it took to build this stand, and what that says about the
approach. Companion to
[the measurement note](../notes/2026-08-17-flink-cdc.md), which reports what the
tool *did*; this reports what it cost to make it do anything.

Written because the measurement notes in this series describe steady state, and
steady state is where a tool looks its best. Most of the cost of a transport is
paid before the first correct number.

## What the approach is

Postgres → Flink CDC (Debezium Embedded Engine, in-process) → Iceberg's own
Flink sink → Lakekeeper → MinIO. One SQL job, submitted through the SQL client,
supervised by a shell script. No Java, no build step.

## Footprint

| | |
|---|---|
| `flink-cdc/job.sql` | 187 lines — the entire transport |
| `flink-cdc/Dockerfile` | 67 lines |
| `flink-cdc/submit-job.sh` | 106 lines |
| `flink-cdc/setup-source.sql` | 28 lines |
| compose + Makefile delta | +144 lines |
| **total new code** | **~530 lines, none of it compiled** |
| jars added to the image | 6 (19 total on the classpath) |
| image size | 0.82 GB |
| long-lived containers | 3 (JobManager, TaskManager, submitter) |

The 187-line job is the honest headline. ingestr's transport was one command;
RisingWave's was three SQL statements. This is 187 lines, of which ~90 are four
near-identical source declarations and ~45 are four near-identical sink tables.
There is no macro, no loop, no templating — Flink SQL has no way to say "these
four tables, same options". Adding a fifth table means pasting a fifth block.

**No compilation step is the real ergonomic win.** Everything is declarative and
editable in place; a change is a job restart, not a rebuild. That is a genuine
advantage over the maintenance branch's approach, which needs Maven.

## Every trap, in the order hit

None of these appear in the documentation path I followed. All were found by
running it.

### 1. The SQL client silently dials `localhost`

```
[ERROR] Could not execute SQL statement. Reason:
java.net.ConnectException: Connection refused
```

**Cause:** a custom container entrypoint bypasses the Flink image's
`docker-entrypoint.sh`, which is the thing that turns `FLINK_PROPERTIES` into
`conf/config.yaml`. The submitter's config still said `rest.address: 0.0.0.0`.

**Why it is nasty:** the error names a connection failure, so the instinct is to
check whether the JobManager is up — and it is, and healthy, and serving its UI
on the port you just curled. Nothing points at the client's own configuration.

**Fix:** pass `-Drest.address` / `-Drest.port` explicitly. Note that
`flink run -m <host>` takes the address on the command line, which is why the
`flink-maintenance` branch's submitter never hit this — the same custom-entrypoint
mistake was present there and was invisible.

**Cost:** ~20 minutes, one wrong hypothesis.

### 2. Four CDC sources race to create one publication

```
io.debezium.jdbc.JdbcConnectionException: ERROR: duplicate key value violates
unique constraint "pg_publication_pubname_index"
```

**Cause:** every `postgres-cdc` source auto-creates the publication under the
same default name, and four of them in one `STATEMENT SET` start simultaneously.

**Why it matters beyond this stand:** four tables in one job is the *obvious*
shape — it is what the documentation's examples lead to, and it is what you want
for a single recovery story. The race is not an edge case; it is the default
path for any multi-table job.

**Fix:** pre-create one publication, `debezium.publication.autocreate.mode = disabled`.
RisingWave does the same thing with `rw_pub`, so this also keeps the stands
comparable.

**Cost:** ~25 minutes. The symptom is a job stuck in `RESTARTING` with a
`restart-strategy` retrying forever, so it never fails loudly.

### 3. `max_replication_slots` exhausted

```
Caused by: org.postgresql.util.PSQLException: ERROR: all replication slots are in use
```

**Cause:** Flink CDC takes **one slot per table**. The stock source image ships
`max_replication_slots = 4`, and a leftover `rw_slot` from a previous lab meant
only three were free.

**Why it is an approach-level finding, not a stand quirk:** every other tool in
this series uses one slot for all four tables. This one uses four, so a
four-table job saturates a default Postgres exactly, with zero headroom for a
second consumer, a monitoring slot, or a fifth table. It is a real capacity
constraint that has to be planned for before the first job runs.

**Fix here:** dropped the stale slot. No Postgres setting was changed, per the
unchanged-source contract.

**Cost:** ~15 minutes, and it produced one of the note's better findings.

### 4. My own supervisor submitted the job twice

The submit guard counted only `RUNNING` jobs. A job in `RESTARTING` is not
`RUNNING`, so while trap 2 had the first copy cycling, the supervisor cheerfully
started a second one. Two jobs writing the same four Iceberg tables.

**Why it is worth recording:** a minute later both reported `RUNNING` and the
stand looked healthy. Every delete-file count in the note would have been
silently doubled. It was caught only because `/jobs/overview` listed two entries
with the same name.

**Fix:** count every non-terminal state (`RUNNING|CREATED|INITIALIZING|RESTARTING|SUSPENDED|RECONCILING`).

This is my bug, not Flink's, but the shape generalises: **any supervisor that
resubmits on "no running job" needs to distinguish "not running yet" from "not
running any more".**

### 5. `kill -9 1` inside a container does nothing

Attempting a realistic TaskManager crash from inside the container:

```
docker exec flink-taskmanager sh -c 'kill -9 1'
→ container still running, exit=0, restartcount=0
```

**Cause:** the kernel drops signals sent to PID 1 from within its own PID
namespace unless the process installed a handler, and SIGKILL cannot be handled.
PID 1 in this image *is* the JVM.

The first recovery number produced this way was 13 s, which was purely my
polling loop's floor — the job had never left `RUNNING`. **That figure was
discarded rather than reported.** The real answer, once measured properly, was
47 s to detection (the 50 s `heartbeat.timeout`) and 80 s to recovery.

### 6. `docker kill` does not trigger `restart: unless-stopped`

Docker treats an explicit kill as a *manual* stop, so the restart policy never
fires (`restartcount=0`). Containers were restarted by hand and the timings say
so. A stand detail, but one that will quietly corrupt any resilience measurement
that assumes the orchestrator is restarting things.

### 7. A missing tool produced a confidently wrong answer

The first Debezium-embedding check ran `unzip` inside the TaskManager and
reported **0** `io/debezium/` classes. The Flink image has no `unzip`, no `jar`
and no `python3`; `2>/dev/null` on the command swallowed the failure.

The answer it produced pointed *the opposite way from the truth* — "Debezium is
not in there" when 877 classes are. It was caught only because it contradicted a
count already taken on the host.

**The lesson is about method, not about Flink:** a classpath check whose
negative result is indistinguishable from a missing tool is not a check. The
replacement uses the JVM's own classloader, which cannot produce a false
negative for a reason unrelated to the classpath:

```
docker compose exec flink-taskmanager java -cp "/opt/flink/lib/*" io.debezium.embedded.EmbeddedEngine
→ Error: Main method not found in class io.debezium.embedded.EmbeddedEngine
```

"Main method not found" proves the class loaded. It is also a stronger claim
than listing an archive: it tests the *running* classpath, which is what the
brief asked for.

## What the approach demands of an operator

Ordered by how much they would surprise someone coming from lab 1.

1. **Four replication slots and four walsenders**, against a Postgres default of
   four of each. This is the first thing to check before adopting it.
2. **A supervisor process.** Flink 1.20 has ZooKeeper and Kubernetes HA and
   nothing filesystem-only. Without HA the JobManager holds the only copy of the
   running job, so a JobManager loss ends the pipeline permanently unless
   something external resubmits from a retained checkpoint. The 2PC guarantee
   keeps the *data* correct; it does nothing to keep the pipeline *running*.
3. **Three containers to run one SQL job.** Deployment shape, not compute.
4. **No serving layer.** Reading what it wrote needed a separate engine in a
   separate container. Flink's SQL client only talks to a running cluster about
   its own jobs.
5. **Upsert mode makes every table unreadable to PyIceberg**, including
   insert-only ones, because the writer emits an equality-delete file per data
   file unconditionally. This is the measurement note's headline and it is an
   operational decision, not a tuning detail: it determines which readers can
   ever open the output.

## What went right

Worth stating, because a report that is only traps reads as a hit piece.

- **The jar set transferred exactly.** The `flink-maintenance` branch had already
  established which of the Fluss chain's six jars were necessary; reusing that
  list worked first time, with no classpath debugging on this branch at all.
  Six jars, no `--add-opens`, no `iceberg-aws`, no `failsafe`.
- **Native arm64 throughout.** No emulation caveat on any timing number, a first
  for this series.
- **Checkpointing is genuinely cheap** — 490 ms max against a 30 s interval, zero
  alignment, 27 KB of state that does not grow with table size.
- **The knob tells the truth.** 30 s configured, 30.0 s observed.
- **Both kills produced zero duplicates.** The correctness story is clean.
- **Once running, it stayed running.** Every failure above was a startup failure;
  nothing degraded during the measurement windows.

## Effort accounting

Rough, and honest about what dominated.

| phase | share |
|---|---|
| standing the stand up (traps 1–3) | ~40% |
| measurements 1, 4, 5, 7 | ~15% |
| measurement 2, the two kills (traps 5–6) | ~25% |
| measurement 3 | ~10% |
| measurement 6 | ~10% |

**Startup and kill-methodology dominated; the measurements themselves were
cheap.** Two of the seven measurements consumed two thirds of the effort, and in
both cases the cost was in establishing that the measurement was measuring what
it claimed — not in taking the reading.

## How this approach compares

Against the other transport in flight on this stand — Iceberg's `TableMaintenance`
on the `flink-maintenance` branch — the split is clean:

| | this branch | `flink-maintenance` |
|---|---|---|
| entry point | Flink SQL | **Java only**, no SQL surface |
| build step | none | Maven, multi-stage image |
| new code | ~530 lines, declarative | ~200 lines Java + ~330 config |
| iterate on a change | restart a job | rebuild an image |
| what broke | source-side (slots, publication) | file modes, catalog permissions |

They share infrastructure and share the two `dq/` instruments, and their numbers
are directly comparable because of it. The shared-instrument decision paid for
itself: the freshness ratio came out 2.02× here and 2.12× there, which is a
mutual confirmation only because the same code produced both.

The approaches are complements rather than alternatives, and the measurement
notes make that concrete: this branch produces tables no PyIceberg can read, and
that branch repairs exactly such a table back to readable in under six minutes.
**Running this transport without something like that maintenance job is a
decision to accumulate unreadable tables.**

## What I would do differently

- Check `max_replication_slots` **before** writing the job, not after the fourth
  source failed to start.
- Write the supervisor's liveness predicate against the full state machine from
  the start; "is it RUNNING" is not the same question as "does it exist".
- Establish the kill methodology on a throwaway job before using it on the one
  being measured. Two recovery figures were produced and discarded before the
  method was right.
- Never redirect stderr to `/dev/null` in a check whose whole purpose is to
  distinguish present from absent.
