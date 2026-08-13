# Fluss phase 1: swapping one link, and what it cost

**Run:** 2026-08-13, Apple Silicon (arm64), Docker Desktop 27.3.1
**Change:** `postgres -> debezium server -> [memiiso iceberg sink] -> iceberg`
became `postgres -> debezium server -> [fluss sink] -> fluss -> tiering -> iceberg`
**Status:** executed. Every number, log line and stack trace below came out of
this run; nothing is an expectation. Questions the run could not answer are
listed under "Unanswered" rather than filled in.

**Load, unchanged from lab 1:** `DATAGEN_INTERVAL_SECONDS=2`, one operation
every two seconds, the same four tables and the same operation mix.

## Versions pinned

| Component | Version | Source |
|---|---|---|
| Fluss | `0.9.1-incubating` | `apache/fluss:0.9.1-incubating`, linux/arm64 |
| `debezium-server-fluss` | `3.6.1.Final` | bundled in `quay.io/debezium/server:3.6.1.Final` |
| `fluss-client` (inside the sink) | `0.9.0-incubating` | `/debezium/lib/fluss-client-0.9.0-incubating.jar` |
| Debezium Server | `3.6.1.Final` | linux/arm64 |
| Flink | `1.20.0` | `apache/fluss-quickstart-flink:1.20-0.9.1-incubating`, linux/arm64 |
| Iceberg (inside `fluss-lake-iceberg`) | `1.10.1` | `iceberg-build.properties` in the jar |
| Lakekeeper | `v0.13.1` | unchanged from lab 1 |
| MinIO | `RELEASE.2025-07-23T15-54-02Z` | unchanged from lab 1 |
| PyIceberg | `0.11.1` | latest on PyPI as of this run; 0.12 has **not** shipped |
| ZooKeeper | `3.9.2` | required by Fluss 0.9.1 |

Two corrections to the brief, both checked against Maven Central and Docker Hub:

- `debezium-server-fluss` is **not Beta1 any more**. Released versions are
  `3.6.0.Beta1, 3.6.0.Beta2, 3.6.0.CR1, 3.6.0.Final, 3.6.1.Final, 3.7.0.Alpha1,
  3.7.0.Alpha2`. This run uses `3.6.1.Final`.
- **Nothing in the new chain runs under emulation.** `apache/fluss`,
  `apache/fluss-quickstart-flink` and `quay.io/debezium/server` all publish
  linux/arm64. The legacy sink cannot match that:
  `ghcr.io/memiiso/debezium-server-iceberg:1.0.0.Final` is a single-architecture
  amd64 manifest, so lab 1 was and remains emulated. That difference cannot be
  removed from the comparison, only named.

## Deviation: phase 1 needs Flink

The brief has phase 1 as "no Flink". That is not achievable in Fluss 0.9.1:
Iceberg tiering ships **only** as a Flink job. From the 0.9 documentation:

```
<FLINK_HOME>/bin/flink run /path/to/fluss-flink-tiering-0.9.1-incubating.jar \
    --fluss.bootstrap.servers localhost:9123 \
    --datalake.format iceberg
```

There is no standalone tiering runner. Flink is therefore present as
infrastructure for tiering, not as a query engine — union read and everything
else needing a compute engine remain out of scope. The service count in
measurement 6 counts it honestly.

## What it took to run at all

Five failures stood between "images pulled" and "the chain moves data". None of
them is documented; each was found by running it and reading the stack trace.

### 1. The sink does not start on the image's own JDK

```
Caused by: java.lang.reflect.InaccessibleObjectException: Unable to make field
long java.nio.Buffer.address accessible: module java.base does not "opens
java.nio" to unnamed module @3918c187
	at org.apache.fluss.shaded.arrow.org.apache.arrow.memory.util.MemoryUtil.<clinit>(MemoryUtil.java:88)
```

`fluss-client` writes through shaded Arrow, which reflects into
`java.nio.Buffer`. The image runs OpenJDK 21, and `/debezium/run.sh` adds
`--add-opens` only when Chronicle Queue is enabled — and `java.nio` is not in
that list at all:

```
if [[ "${ENABLE_CHRONICLE_QUEUE}" == "true" ]]; then
  JAVA_OPTS="${JAVA_OPTS} --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
  JAVA_OPTS="${JAVA_OPTS} --add-opens=java.base/java.lang=ALL-UNNAMED"
  ...
```

Fix, now in `docker-compose.yaml`:
`JAVA_OPTS: --add-opens=java.base/java.nio=ALL-UNNAMED`.

### 2. Auto-created Fluss tables have no primary key

`debezium.sink.fluss.table.auto.create=true` was pointed at a throwaway database
`fluss_probe` to see what the sink builds. Read back through the Flink SQL
client:

```
Flink SQL> DESCRIBE dbz_inventory_customers;
+----------------+--------+------+-----+--------+-----------+
|           name |   type | null | key | extras | watermark |
+----------------+--------+------+-----+--------+-----------+
|             id |    INT | TRUE |     |        |           |
|     first_name | STRING | TRUE |     |        |           |
|      last_name | STRING | TRUE |     |        |           |
|          email | STRING | TRUE |     |        |           |
|      __deleted | STRING | TRUE |     |        |           |
|           __op | STRING | TRUE |     |        |           |
|        __table | STRING | TRUE |     |        |           |
| __source_ts_ms | BIGINT | TRUE |     |        |           |
| __source_ts_ns | BIGINT | TRUE |     |        |           |
|           __db | STRING | TRUE |     |        |           |
+----------------+--------+------+-----+--------+-----------+
```

The `key` column is empty for all four tables. With `primary.key.mode=auto` that
resolves to **append**, not upsert — no native upsert, no deletes, and a
comparison against lab 1's upsert table that would have measured nothing.

The sink also has no property for Fluss table properties, and
`table.datalake.enabled` is one — a table without it never tiers into Iceberg at
all. Both facts force the same conclusion: the tables must be created before the
sink starts. `fluss/create-tables.sql` does that, with the column list taken
from the DESCRIBE above rather than guessed, `PRIMARY KEY ... NOT ENFORCED`, and
`table.datalake.enabled=true`, `table.datalake.freshness=30s` (chosen to match
lab 1's `MaxBatchSizeWait=30000ms`), `table.datalake.auto-compaction=true`.

With `table.auto.create=false` and no tables, the sink does not warn — it dies:

```
Caused by: io.debezium.DebeziumException: Failed to fetch table descriptor for fluss.dbz_inventory_customers
Caused by: org.apache.fluss.exception.TableNotExistException: Table 'fluss.dbz_inventory_customers' does not exist.
```

It also does not create the *database*, only tables:

```
Caused by: org.apache.fluss.exception.DatabaseNotExistException: Database fluss_probe does not exist.
```

### 3. The tiering job cannot write Iceberg out of the box

`fluss-lake-iceberg-0.9.1-incubating.jar` bundles Iceberg 1.10.1 including
`RESTCatalog`, but not `org.apache.iceberg.aws`:

```
Caused by: java.lang.ClassNotFoundException: org.apache.iceberg.aws.s3.S3FileIO
	at org.apache.fluss.classloading.ComponentClassLoader.loadClassFromComponentOnly(ComponentClassLoader.java:153)
```

Lakekeeper hands out `s3://` locations, so without `S3FileIO` the coordinator
cannot even start. Adding `iceberg-aws-bundle` alone does not fix it: that
artifact carries only the shaded AWS SDK. `S3FileIO` lives in `iceberg-aws`.
Both are needed, on the Fluss servers and on Flink.

### 4. Hadoop, and then Avro

With the FileIO resolved, the tiering job's source fetcher failed on:

```
Caused by: java.lang.NoClassDefFoundError: org/apache/hadoop/hdfs/HdfsConfiguration
```

Adding `flink-shaded-hadoop-2-uber-2.8.3-10.0.jar` — the same uber jar Fluss
ships inside `plugins/paimon` — moved the failure one layer on:

```
Caused by: java.lang.NoClassDefFoundError: Could not initialize class org.apache.iceberg.avro.TypeToSchema$WithTypeToName
Caused by: java.lang.ExceptionInInitializerError: Exception java.lang.NoSuchMethodError:
  'org.apache.avro.LogicalTypes$TimestampNanos org.apache.avro.LogicalTypes.timestampNanos()'
```

That uber jar carries Avro 1.7. Iceberg 1.10.1 declares Avro 1.12.0 and calls
`LogicalTypes.timestampNanos()`, added in 1.12. Flink builds its classpath from
a sorted `lib/` glob, so `flink-shaded-hadoop-…` wins over
`fluss-lake-iceberg-…`. Adding `avro-1.12.0.jar` — which sorts ahead of both —
resolves it.

### 5. The tiering job needs the Fluss servers' storage

```
Caused by: java.io.FileNotFoundException: /tmp/fluss/remote-data/kv/fluss/dbz_inventory_orders-7/0/snap-0/… (No such file or directory)
```

The job reads Fluss KV snapshots directly from `remote.data.dir`. In a real
deployment that is object storage shared by every node; on this stand it is a
docker volume, now mounted into the Flink containers as well. **Recorded as a
deviation of deployment shape.** It then failed once more on permissions —

```
Caused by: java.io.IOException: Failed to create directory /tmp/fluss/kv-snapshots-9ea0b549-… for storing kv snapshot files.
```

— because Docker creates `/tmp/fluss` as `root:root 0755` when the volume is
mounted below it, while Flink runs as `flink`. Fixed by creating `/tmp/fluss`
`1777` in the image.

### 6. Tiering commits once, then stops

The most misleading failure of the five, because the stand looks healthy: the
first tiering cycle succeeds and four Iceberg tables appear with data. Every
cycle after it dies in about six seconds:

```
Caused by: java.io.IOException: Failed to complete Iceberg write.
Caused by: java.lang.NoClassDefFoundError: dev/failsafe/FailsafeException
Caused by: java.lang.ClassNotFoundException: dev.failsafe.FailsafeException
```

`iceberg-aws` declares `dev.failsafe:failsafe:3.3.2` at runtime scope, and
neither `fluss-lake-iceberg` nor `iceberg-aws-bundle` carries it. Read from the
outside this is indistinguishable from "Fluss tiered the snapshot and then
never updated it again" — the tables exist, the row counts are plausible, and
only the Flink job history shows the truth.

Two consequences worth keeping:

- `make verify-fluss` failed exactly here, on `test_rowcounts_reconcile` and
  `test_insert_propagates` (16 passed, 6 skipped, 2 failed). The failures were
  correct: no new data was reaching Iceberg.
- The tiering supervisor now backs off 30s before letting the restart policy
  resubmit. Without that, a six-second failure is resubmitted four times a
  minute and the real cause is buried under a hundred identical entries.

## The chain, once it runs

```
$ make verify-fluss
18 passed, 6 skipped in 25.58s
```

Six skips are the checks that only apply to the legacy chain (offset storage in
Iceberg) plus the unit-only cases.

## 1. Freshness and commit duration, as two separate numbers

Sampled every 5s for 10 minutes against the tiered Iceberg table, freshness by
the DQ runner's definition (age of the current snapshot):

```
$ DQ_ICEBERG_NAMESPACE=fluss docker compose run --rm verify \
      python fluss_measure.py freshness --minutes 10 --interval 5

freshness_seconds:       n=119 min=0.5s  p50=29.9s p90=54.3s max=60.1s mean=29.8s
commit_interval_seconds: n=10  min=59.6s p50=60.0s p90=60.6s max=60.6s mean=60.0s
snapshots observed: 11
```

**The configured tiering freshness is `table.datalake.freshness=30s`, and the
observed commit interval is 60s.** Freshness lands at half the interval, which
is what uniform sampling of a sawtooth gives. Against lab 1 — `MaxBatchSizeWait`
= 30000 ms, measured `dq_freshness_seconds` = 15.2 — the relationship is the
same and the number is exactly **twice as large**: same configured value, half
the freshness. The vendor's "sub-second data freshness for Iceberg tables" is
claimed for **Union Read from Fluss and Iceberg**, which needs Flink as a query
engine and is phase 2; it is not a property of the tiered table, and this run
does not contradict the claim so much as show it does not apply here.

This is freshness **in the tiered Iceberg table**. Freshness inside Fluss itself
was not measured — see "unanswered" below.

**Commit duration is the other number, and it is not the same thing.** Iceberg's
`LoggingMetricsReporter` emits a `CommitReport` per commit; parsed from the
TaskManager log over the same window:

```
$ docker compose logs --no-log-prefix flink-taskmanager | grep CommitReport
commit_duration_seconds: n=65 min=0.089 p50=0.157 p90=0.200 p99=0.300 max=0.300 mean=0.160

  dbz_inventory_customers          n=15 p50=0.185s max=0.257s
  dbz_inventory_orders             n=20 p50=0.121s max=0.300s
  dbz_inventory_products           n=15 p50=0.166s max=0.273s
  dbz_inventory_products_on_hand   n=15 p50=0.157s max=0.199s
```

A commit takes ~160 ms; the cadence between commits is 60 s. Deniz Öz's point
was that the failure is a ratio, not a level: here the two numbers are **375×
apart**, so nothing on this stand is anywhere near the slow-commit cascade.
That is the honest answer to "are the phase-3 failures reachable at this load" —
not yet, and now there is a measured gap saying by how much.

*Method note: there is no Flink or Fluss metric for tiering commit duration.
`fluss_tabletserver_table_bucket_lakeTiering_pendingRecords` exposes the backlog,
not the commit. The numbers above come from Iceberg's own commit reports in the
log, which is the documented fallback in this task's brief.*

### The lab-1 baseline, re-measured today on this machine

The 15.2 s in the brief was recorded weeks ago, on a different day, with a
different instrument. To make the comparison a fair one the legacy chain was
brought back up on the same machine and sampled with the same code:

```
$ make up-core
$ DQ_ICEBERG_NAMESPACE=cdc docker compose run --rm verify \
      python fluss_measure.py freshness --minutes 10 --interval 5

freshness_seconds:       n=119 min=0.3s  p50=16.5s p90=29.4s max=32.9s mean=16.5s
commit_interval_seconds: n=18  min=31.6s p50=32.2s p90=33.2s max=33.4s mean=32.4s
snapshots observed: 19
```

**The recorded baseline reproduces**: 16.5 s today against 15.2 s in the note
from the catalog-outage run. So the three numbers that matter, all by the same
definition and the same code:

| | lab 1, recorded | lab 1, re-run today | Fluss, today |
|---|---|---|---|
| configured batching knob | `MaxBatchSizeWait` 30 s | `MaxBatchSizeWait` 30 s | `table.datalake.freshness` 30 s |
| commit interval, p50 | — | **32.2 s** | **60.0 s** |
| freshness, p50 | **15.2 s** | **16.5 s** | **29.9 s** |

Same configured value on both chains, and the tiered Iceberg table is **1.8×
staler**. The legacy chain is emulated amd64 and the Fluss chain is native
arm64, so if anything the comparison flatters Fluss.

### Commit duration on the legacy chain

`CommitReport` is not available on the legacy side — the memiiso sink logs
`Committed N events to table!` with no duration and does not enable Iceberg's
metrics reporter. **Per-commit duration for lab 1 is therefore unanswered**, and
the 0.157 s above has nothing to be compared against directly.

What *is* comparable is the same instrument on both sides: the wall-clock span
of one flush cycle's per-table commit log lines, and the gap between cycles.

```
legacy (memiiso, emulated amd64), n=4 cycles
  cycle_span_seconds:         p50 1.33  max 4.35
  gap_between_cycles_seconds: p50 31.4  max 31.5

fluss tiering (native arm64), n=15 cycles
  cycle_span_seconds:         p50 2.35  max 3.05
  gap_between_cycles_seconds: p50 57.7  max 58.5
```

The legacy gap of 31.4 s is `MaxBatchSizeWait`=30000 ms plus overhead, exactly
as configured. The Fluss gap is 57.7 s against a configured
`table.datalake.freshness` of 30 s — **the knob and the observed cadence do not
agree on the Fluss side, and do on the legacy side.** That is the single most
useful number in this section: it means a like-for-like configuration does not
produce a like-for-like result, and freshness is worse by the same factor.

## 2. Re-delivery after an unclean stop

`docker compose kill -s SIGKILL debezium-fluss` mid-batch, restart 13 seconds
later, then wait four minutes for tiering to catch up:

```
17:46:10  source rows 5478
17:46:11  Container debezium-stream-debezium-fluss-1  Killed
17:46:24  Container debezium-stream-debezium-fluss-1  Started

$ DQ_ICEBERG_NAMESPACE=fluss docker compose run --rm verify \
      python fluss_measure.py --table dbz_inventory_customers dupes
source rows        : 5514
live rows in lake  : 5503
distinct live keys : 5503
duplicate live rows: 0
```

**Zero duplicate live rows.** Lab 1's answer to the same experiment was a
**second live copy** of the re-delivered key
(`docs/notes/2026-07-22-upsert-duplicates.md`), because the sink writes a
winning `c` event as a plain append with no equality delete attached. Here the
re-delivered event is an upsert against a primary-key table, so it lands on the
same key and the at-least-once delivery is absorbed.

The 11-row gap between source and lake is tiering lag at a 60s commit cadence,
not loss: `distinct live keys` equals `live rows`, so nothing is duplicated and
nothing is stranded.

## 3. Delete then insert the same key in one transaction

Lab 1's answer: **delete wins, 50 of 50 keys**, left soft-deleted in Iceberg
while alive in Postgres. The same experiment on the Fluss chain — 50 keys, one
transaction each, `DELETE` followed by `INSERT` of the same id, generator
stopped:

```
$ DQ_ICEBERG_NAMESPACE=fluss docker compose run --rm verify \
      python fluss_measure.py txdedup --keys 50 --wait 200

keys touched (from postgres): 50
rows in lake for those keys : 50
LIVE in lake for those keys : 50
live keys distinct          : 50
rows matching reinsert email: 50

(op, deleted) -> count for those keys:
    'c'/'false': 50
```

**The insert wins, 50 of 50, with no duplicate rows.** The opposite of lab 1,
and the brief asks for the code path that decides it. It is in
`FlussChangeConsumer.handleBatch`, and what decides it is what is *not* there:

```java
for (ChangeEvent<Object, Object> record : entry.getValue()) {
    writeRecordWithRetry(record, tablePath, descriptor, hasPrimaryKey);
    committer.markProcessed(record);
}
```

No sort, no dedup column, no operation-priority ladder. The batch is applied in
arrival order, one record at a time, and Fluss's primary-key table keeps the
last write for a key. Lab 1's `IcebergTableOperator.compareByTsThenOp` with
`INSERT:1, READ:2, UPDATE:3, DELETE:4` has no counterpart here, so the tie it
was breaking never arises.

**One further detail changes how this result should be read.** With the unwrap
transform in place — unchanged from lab 1 — the sink never takes its delete
path at all:

```java
if (Envelope.isEnvelopeSchema(valueSchema)) {
    op = valueStruct.getString(Envelope.FieldName.OPERATION);
    ...
}
else {
    // Extracted new record state — whole struct is the row
    op = Envelope.Operation.CREATE.code();
    after = valueStruct;
    before = null;
    rowSchema = valueSchema;
}
```

`ExtractNewRecordState` flattens the envelope, so `isEnvelopeSchema` is false
and **`op` is forced to CREATE for every record**. `writer.delete(...)` is
unreachable in this configuration; a Postgres delete arrives as an upsert of a
row carrying `__deleted='true'`, exactly as in lab 1. So this run measures
Fluss's *ordering*, which is the thing that changed, and does **not** exercise
Fluss's native deletes at all. A configuration without `unwrap` would be a
different experiment and is not this one.

## 4. Does PyIceberg read the tiered table

**It depends on which snapshot you ask, and the difference is the finding.**

The first tiered snapshot of a table is a pure append, and PyIceberg 0.11.1 —
the same version that raises on lab 1's table — reads it without complaint:

```
pyiceberg 0.11.1
READ OK  rows = 5095
columns  = ['id', 'first_name', 'last_name', 'email', '__deleted', '__op',
            '__table', '__source_ts_ms', '__source_ts_ns', '__db',
            '__bucket', '__offset', '__timestamp']
```

That table is the merged state, not a changelog: 5095 rows over 5095 distinct
`id`s, at most one row per key. `__op` splits `r=4918, c=91, u=67, d=19`, and
deletes appear as `__deleted='true'` — the same soft-delete shape as lab 1,
because it is the unwrap transform that produces it and that transform was not
changed.

The snapshot summary explains the successful read:

```
operation: Operation.APPEND
total-records            = 5095
total-data-files         = 1
total-delete-files       = 0
total-equality-deletes   = 0
total-position-deletes   = 0
commit-user              = __fluss_lake_tiering
```

**Then the first update to an existing key lands, and it stops reading.** The
next snapshot is an overwrite carrying equality deletes:

```
16:59:05 Operation.APPEND    recs=  5095 eq-del=    0 pos-del=  0 del-files= 0 data-files= 1
17:24:39 Operation.OVERWRITE recs=  5775 eq-del=  317 pos-del= 20 del-files= 2 data-files= 2
17:25:38 Operation.OVERWRITE recs=  5799 eq-del=  333 pos-del= 20 del-files= 3 data-files= 3
17:26:38 Operation.OVERWRITE recs=  5821 eq-del=  346 pos-del= 20 del-files= 4 data-files= 4
```

```
current snapshot op: Operation.OVERWRITE eq-del: 317
READ FAILED: ValueError: PyIceberg does not yet support equality deletes:
             https://github.com/apache/iceberg/issues/6568
```

Verbatim the same error as lab 1's notebook 01, from the same PyIceberg
version. So the answer to the brief's headline question is **no** — with one
qualification that matters: the first snapshot of a freshly tiered table is
readable, because there was nothing to update yet. Any stand that measures this
once, early, will report the opposite of what it will see five minutes later.

Both delete file types are present, equality and position, and both counts grow
with every commit.

**And then compaction changes the answer for one table out of four.** The state
of all four tiered tables at 17:40, one hour into the run:

```
dbz_inventory_customers        op=OVERWRITE data-files= 17 del-files= 17 eq-del= 480  READ FAILED: ValueError
dbz_inventory_products         op=OVERWRITE data-files= 17 del-files= 19 eq-del=  47  READ FAILED: ValueError
dbz_inventory_products_on_hand op=OVERWRITE data-files= 17 del-files= 19 eq-del=  52  READ FAILED: ValueError
dbz_inventory_orders           op=REPLACE   data-files=  2 del-files=  0 eq-del=   0  READ OK (1839 rows)
```

`orders` reads because a compaction **won** there and left zero delete files
behind. The other three do not, because compaction keeps losing (section 5).
This is precisely the distinction the brief asked for: not "readable" or
"unreadable", but *readable only once compaction wins the race against the
stream, and never while it is losing*.

*Note on the gap between 16:59 and 17:24: tiering was broken by the failsafe
issue above during that window. The 16:59 and 17:24 snapshots are not one
minute apart in the natural cadence.*

## 5. Compaction against a live stream

Fluss's built-in compaction runs on every tiering cycle with
`table.datalake.auto-compaction=true`. Against a stream that keeps writing to
the same partition, **it usually loses**:

```
$ docker compose logs --no-log-prefix flink-taskmanager | grep -c "Failed to commit rewrite files to iceberg"
39
$ ... | grep -oE 'Committed snapshot [0-9]+ \(([A-Za-z]+)\)'   # by kind
BaseRowDelta:     45     (ordinary tiering commits)
MergeAppend:      14
BaseRewriteFiles:  6     (compaction commits that succeeded)
```

45 compaction attempts, **6 succeeded and 39 were aborted**, every failure the
same conflict:

```
ERROR org.apache.fluss.lake.iceberg.tiering.IcebergLakeCommitter - Failed to commit
  rewrite files to iceberg, delete rewrite added files [s3://warehouse/...parquet].
org.apache.iceberg.exceptions.ValidationException: Cannot commit, found new delete
  for replaced data file: GenericDataFile{content=data, file_path=s3://...}
	at org.apache.iceberg.MergingSnapshotProducer.validateNoNewDeletesForDataFiles(MergingSnapshotProducer.java:537)
	at org.apache.fluss.lake.iceberg.tiering.IcebergLakeCommitter.commitRewrite(IcebergLakeCommitter.java:169)
```

The rewrite plans over a set of data files, the next tiering commit writes a
delete against one of them, and Iceberg refuses the replace. The added parquet
files are discarded — the compaction did the work and threw it away.

**Which table wins is decided by write rate.** The generator's operation mix
sends 8 of every 11 operations at `customers` and 1 at `orders`. On `customers`
compaction never won in this run: data files and delete files grew one per
commit, monotonically, for thirteen minutes —

```
17:26:38 OVERWRITE recs=5821 eq-del=346 pos-del=20 del-files= 4 data-files= 4
17:29:38 OVERWRITE recs=5879 eq-del=376 pos-del=20 del-files= 7 data-files= 7
17:33:38 OVERWRITE recs=5966 eq-del=424 pos-del=20 del-files=11 data-files=11
17:36:38 OVERWRITE recs=6032 eq-del=455 pos-del=20 del-files=14 data-files=14
17:39:38 OVERWRITE recs=6095 eq-del=480 pos-del=20 del-files=17 data-files=17
17:46:40 OVERWRITE recs=6255 eq-del=564 pos-del=70 del-files=22 data-files=21
```

Over the whole observation window — 22 minutes, 22 consecutive snapshots — the
`customers` table produced **zero** `REPLACE` snapshots. Data files went 1 → 21,
delete files 0 → 22, equality deletes 0 → 564, monotonically, with the built-in
compaction service enabled the entire time.

— while on `orders` a rewrite went through and collapsed the table:

```
CommitReport operation=replace, tableName=…fluss.dbz_inventory_orders
  addedDataFiles             1
  removedDataFiles           3
  totalDataFiles             2
  removedDeleteFiles         null
  removedEqualityDeleteFiles null
  totalDeleteFiles           0
  totalEqualityDeletes       0
  totalRecords               1830
  rewrite commit duration    0.1195735s
```

Note `removedEqualityDeleteFiles = null` while `totalEqualityDeletes` ends at 0:
the rewrite does not *delete* the equality-delete files, it produces new data
files that no longer need them, and the old ones fall out with the replaced data.
That only works if the replace commits — which is the whole point.

A reader's view of the cost while compaction is losing, from an Iceberg
`ScanReport` on `products_on_hand`:

```
resultDataFiles=15, resultDeleteFiles=112,
totalFileSizeInBytes=54529, totalDeleteFileSizeInBytes=378823,
equalityDeleteFiles=14, positionalDeleteFiles=3
```

**The delete files are seven times larger than the data they mask.**

The 0.8 release post says the built-in compaction service "automatically merges
small files and maintains optimized Iceberg snapshots". At one operation every
two seconds — a toy load — it maintained them on one table out of four. This
question was unanswerable on lab 1 by construction, since `dq/maintenance.py`
can only expire snapshots and PyIceberg cannot rewrite files at all. It came
from **Niyazi Garagashli**: "or until maintenance starts rewriting hot partition".

## 6. What is running now

Running containers, both chains measured the same way on the same machine:

```
$ docker compose --profile fluss ps --format '{{.Service}}'
datagen             flink-jobmanager    fluss-coordinator   lakekeeper
debezium-fluss      flink-taskmanager   fluss-tablet        minio
fluss-tiering       postgres-meta       postgres-source     zookeeper
12

$ docker compose --profile core ps --format '{{.Service}}'
datagen  debezium  lakekeeper  minio  postgres-meta  postgres-source
6
```

**6 → 12. The service count doubled.** One sink container became six: ZooKeeper,
a Fluss coordinator, a Fluss tablet server, a Flink JobManager, a Flink
TaskManager and the tiering job's submitter. Nothing else in the stand changed.

The post that ended on "remove the broker and you become its ecosystem" gets a
number here, and the number went up. Worth being precise about what that buys,
though: of the six, exactly one — the tiering submitter — exists because tiering
has no standalone runner. The other five are the streaming storage layer that
the whole exercise was about putting back.

## 7. Source-side metrics

Collected by `dq/source_metrics.py` in the DQ runner; the same queries run by
hand at the time of the measurements above:

```
slot_name | active | restart_lag_bytes | flush_lag_bytes | catalog_xmin_age
debezium  |   t    |             26464 |            8464 |                9
pg_wal_bytes  33554432
walsenders    1
datname     age(datfrozenxid)
postgres    20319
template1   20319
```

One walsender, one active slot, 32 MB of WAL, `catalog_xmin` nine transactions
behind. **The two-walsenders-on-one-slot cascade did not appear here** — which
is a negative result under known conditions: this run had no engine restarts
under commit pressure, which is the phase-3 scenario, not this one.

## Side by side

| # | What | Lab 1 (memiiso sink) | Fluss chain, this run |
|---|---|---|---|
| 1 | Freshness in the lake | 30 s knob → 15.2 s recorded, **16.5 s** re-run today | 30 s knob → **29.9 s** |
| 1a | Commit interval | **32.2 s** | **60.0 s** |
| 1b | Commit duration | not instrumented — unanswered | p50 **0.157 s**, max 0.300 s, n=65 |
| 2 | Re-delivery after an unclean stop | **second live copy** | **0 duplicate live rows** |
| 3 | Delete then insert, one transaction | **delete wins**, 50 of 50 | **insert wins**, 50 of 50 |
| 4 | PyIceberg reads the table | raises on equality deletes | raises — except on the one table where compaction won |
| 5 | Compaction against a live stream | unanswerable by construction | 6 of 45 attempts committed; 0 of 22 on the hot table |
| 6 | Services running | 6 | **12** |

Two of lab 1's three surprises are gone in the Fluss chain, and they are the
two about correctness. The third — the unreadable table — survives, and gains a
condition: it is unreadable exactly while compaction is losing.

## Deviations

Recorded rather than hidden, as the brief requires.

1. **Flink is in the stand.** Tiering ships only as a Flink job in Fluss 0.9.1.
   Phase 1 "needs no Flink" is not achievable. Flink is here as tiering
   infrastructure, not as a query engine.
2. **`remote.data.dir` is a shared docker volume**, not object storage. The
   tiering job reads Fluss KV snapshots from it directly, so Flink needs the
   same storage as the Fluss servers. A deviation of deployment shape.
3. **Debezium offsets live in a file**, not in an Iceberg table. Lab 1 used
   memiiso's `IcebergOffsetBackingStore`, a class the upstream server image does
   not contain.
4. **A `RegexRouter` was added** to collapse `dbz.inventory.customers` into
   `dbz_inventory_customers`. A Fluss table path is `database.table`; a
   three-part destination cannot name one. Table names still match lab 1's.
5. **Tables are pre-created**, not auto-created — forced by the two findings
   above: no primary key and no `table.datalake.enabled` on auto-created tables.
6. **Six jars were added to the images** (`iceberg-aws`, `iceberg-aws-bundle`,
   `flink-shaded-hadoop-2-uber`, `avro`, `failsafe`, `flink-metrics-prometheus`)
   and one JVM flag (`--add-opens=java.base/java.nio=ALL-UNNAMED`). None of this
   is documented; each was found by reading a stack trace.
7. **The legacy chain is emulated and the Fluss chain is not.** There is no
   arm64 build of the memiiso image. Every lab-1 timing carries that caveat and
   it cannot be removed, only stated.

Unchanged and untuned, as required: the generator and its
`DATAGEN_INTERVAL_SECONDS=2`, the four tables and their schemas, Lakekeeper,
MinIO, the DQ checks, the Grafana dashboard.

## Unanswered

- **Freshness inside Fluss**, as opposed to freshness in the tiered Iceberg
  table. The plan was a sentinel row plus a Flink SQL read; it was not run. Only
  the tiered number above was measured, and it is labelled as such.
- **A controlled run with `table.datalake.auto-compaction=false`.** It was not
  needed to separate "tiering wrote it readable" from "compaction made it
  readable": the four tables separated themselves, one winning compaction and
  three losing it, inside a single run. The controlled run would still be worth
  doing to confirm the mechanism, and it was not done.
- **Two walsenders on one replication slot** never appeared. Conditions: no
  engine restarts under commit pressure, commit duration 375× below the commit
  cadence. That is a negative result with its conditions named, not evidence
  against the cascade.
- **Fluss's native deletes were never exercised.** With `unwrap` in place the
  sink forces `op=CREATE` for every record, so `writer.delete(...)` is
  unreachable. Measuring them means dropping the transform, which would change
  the comparison with lab 1 and was therefore out of scope here.

## Reproducing

```bash
make up-fluss                 # zookeeper, fluss, flink + tiering, debezium
make verify-fluss             # 18 passed, 6 skipped

# freshness and commit interval, tiered table
DQ_ICEBERG_NAMESPACE=fluss docker compose run --rm verify \
    python fluss_measure.py freshness --minutes 10

# commit duration, from Iceberg's own commit reports
docker compose logs --no-log-prefix flink-taskmanager | grep CommitReport

# compaction against the live stream
docker compose logs --no-log-prefix flink-taskmanager \
    | grep -c "Failed to commit rewrite files to iceberg"

# delete then insert of one key in one transaction, 50 keys
docker compose stop datagen
DQ_ICEBERG_NAMESPACE=fluss docker compose run --rm verify \
    python fluss_measure.py txdedup --keys 50 --wait 200
docker compose start datagen

# re-delivery after an unclean stop
docker compose kill -s SIGKILL debezium-fluss && docker compose start debezium-fluss
DQ_ICEBERG_NAMESPACE=fluss docker compose run --rm verify \
    python fluss_measure.py dupes

# the lab-1 baseline, same instrument
make down && make up-core
DQ_ICEBERG_NAMESPACE=cdc docker compose run --rm verify \
    python fluss_measure.py freshness --minutes 10
```

## Credits

The items below came from engineers in the public thread under the 2026-08-06
post, not from the author:

- commit duration as a separate input, and treating the failure as a ratio
  rather than a level — **Deniz Öz**
- source-side metrics, `catalog_xmin` and the wraparound end state — **Egor Kuts**
- compaction against a live stream — **Niyazi Garagashli**
