# Iceberg's own maintenance, against what the other tools left behind

**2026-08-17.** Branch `flink-maintenance`. Executed output; the commands that
produced each number are next to it.

This lab adds **no transport**. The tables under test were written by the four
tools this series already measured — lab 1's Debezium Server, the Fluss tiering
job, RisingWave's Rust sink, ingestr's Go writer. What changes is that something
now rewrites them while a writer keeps writing. The variable is maintenance, not
ingestion, and that changes what the comparison means.

**Every delete-file count in this note comes from manifests**, via
[`dq/delete_files.py`](../../dq/delete_files.py), which reads
`table.inspect.files()` and classifies by `content`. No number here is taken
from a snapshot summary property. The one place a summary appears, it is there
to be contradicted.

A companion report covers what it cost to build this stand and every trap hit
on the way: [implementation report](../reports/2026-08-17-flink-maintenance-implementation.md).

## What this run answers

| # | question | answer |
|---|---|---|
| 1 | does an external rewrite win where Fluss's built-in one lost? | **yes — 11 commits of 11 attempts, 0 aborts**, against Fluss's 6 of 45 and 0 of 22 on the hot table |
| 2 | does the ingestr table come back? | **yes** — 200 data files + 199 delete files → 1 file, 0 deletes; both readers open it in under 3 s |
| 3 | `ConvertEqualityDeletes` | **exists in no released version.** The question underneath it: PyIceberg 0.11.1 *does* read deletion vectors, so the fix works — it does not relocate the problem |
| 4 | growth curve with maintenance on | **reversed**: −6.9 delete files/min against the untreated +8.2/min |
| 5 | what maintenance costs the writer | **nothing measurable.** And both freshness definitions now come from one instrument: ratio **2.12×** |
| 6 | what is running | **9 services.** Maintenance is a job, not a cron — it holds a task slot for life |
| 7 | snapshot and orphan bookkeeping | `ExpireSnapshots` works. **`DeleteOrphanFiles` found 199 orphans, deleted 0, and reported success** |

The single most useful number in the run is not in that table. It is
`resultDeleteFiles=19900` — the reason an 8 GB reader dies on a 38.6 MB table.

## Versions

| | |
|---|---|
| Flink | 1.20.5 (`flink:1.20-java17`) |
| Iceberg | **1.11.0** (`iceberg-flink-runtime-1.20`) |
| RisingWave | 3.0.2 (`PostgreSQL 13.14.0-RisingWave-3.0.2`) |
| Postgres (source) | 18.4 |
| Lakekeeper | 0.13.1 |
| PyIceberg | 0.11.1 |
| DuckDB | 1.5.5 |
| Table format version, every table touched | **v2** (see Deviations) |

**Nothing runs under emulation.** Host is `arm64`; both
`debezium-stream/flink-maintenance:1.20-1.11.0` and
`risingwavelabs/risingwave:v3.0.2` report `linux/arm64`. This is the first
branch in the series where no timing number needs that caveat, and the Fluss
note's amd64 qualifier does not apply to anything below.

## The two first-hour checks, settled with output

Both were settled against release artifacts before any infrastructure existed,
because a brief in this series once asserted a premise about a product's
internals that the run disproved, and the cost was a wrong reason attached to a
right question.

### 1. `ConvertEqualityDeletes` does not exist in any released Iceberg version

```
$ unzip -l iceberg-flink-runtime-1.20-1.11.0.jar | grep -i ConvertEqualityDeletes
   org/apache/iceberg/actions/ConvertEqualityDeleteStrategy.class
$ unzip -l iceberg-flink-runtime-1.20-1.10.2.jar | grep -i ConvertEqualityDeletes
   org/apache/iceberg/actions/ConvertEqualityDeleteStrategy.class
```

The single match is `org.apache.iceberg.actions.ConvertEqualityDeleteStrategy`,
a long-standing strategy interface in the `actions` package. It is **not** a
`TableMaintenance` task. The maintenance API package contains, in full:

```
$ unzip -l iceberg-flink-runtime-1.20-1.11.0.jar | grep 'flink/maintenance/api/'
   DeleteOrphanFiles      DeleteOrphanFilesConfig
   ExpireSnapshots        ExpireSnapshotsConfig
   FlinkMaintenanceConfig JdbcLockFactory
   LockConfig             MaintenanceTaskBuilder
   RewriteDataFiles       RewriteDataFilesConfig
   TableMaintenance       TaskResult
   Trigger                TriggerLockFactory
   ZKRetryPolicies        ZkLockFactory
```

Checked against 1.10.2 and 1.11.0, the two most recent releases publishing an
`iceberg-flink-runtime-1.20` artifact. The task appears in nightly documentation
and in no release.

**So measurement 3 reduces to `RewriteDataFiles`**, which is the contingency the
brief names. That is the answer to the check, not a failure of the run.

### 2. Deletion vectors exist only in 1.11.0

```
$ unzip -l iceberg-flink-runtime-1.20-1.11.0.jar | grep -i DeletionVector
   org/apache/iceberg/DeletionVector.class
   org/apache/iceberg/DeletionVectorStruct$Builder.class
   org/apache/iceberg/DeletionVectorStruct.class
$ unzip -l iceberg-flink-runtime-1.20-1.10.2.jar | grep -i DeletionVector
   (no matches)
```

This decided the version pin. 1.11.0 is the only released line that can produce
a deletion vector at all; on 1.10.2 the "can PyIceberg read a DV" question could
not be asked, only speculated about.

## The state the other four tools left, before anything was touched

Manifest-derived, `dq/delete_files.py count`, captured in
[`data/2026-08-17-before/manifest-counts.json`](data/2026-08-17-before/manifest-counts.json).

```
table                              fmt snaps  data    eq  pos  dv   del    records
ingestr.customers                  v2    200   200   199    0   0   199    1595598
ingestr.products                   v2    194   194   193    0   0   193       1746
ingestr.orders                     v2    194   194   193    0   0   193     531028
ingestr.products_on_hand           v2    194   194   193    0   0   193       1746
risingwave.customers               v2     81   529   310    4   0   314       8795
risingwave.products                v2     56    91    85    8   0    93        106
risingwave.orders                  v2     52   101     0    0   0     0       2825
risingwave.products_on_hand        v2     54    88    82   10   0    92        103
fluss.dbz_inventory_customers      v2     26    26    25    2   0    27       6356
cdc.dbz_inventory_customers        v2     25    25    25    0   0    25       5766
ingestr_inc.customers              v2     19    19    18    0   0    18     175413
dlt_repl.customers                 v2      5     5     0    0   0     0         63
```

Two things fall straight out of that table before any maintenance ran.

**`risingwave.products` carries 93 delete files for 106 records.** More delete
files than rows. That is the read-amplification warning in its purest available
form.

**`risingwave.orders` carries zero.** It is the only insert-only table in the
generator — the weights in `datagen/gen.py` are `insert_customer 4,
update_customer 3, delete_customer 1, insert_order 1, update_stock 1,
update_product 1`, and nothing updates an order. The series' sharpest finding,
that readability tracks whether a table ever receives an update rather than
tracking the tool or the volume, is visible here as a property of the manifests
rather than as an inference from reader behaviour.

### The snapshot summary is wrong, and wrong about one thing specifically

```
$ docker compose run --rm verify python delete_files.py summary-vs-manifest risingwave.customers
risingwave.customers
  quantity                    summary    manifests   agrees
  data files                      529          529   yes
  delete files                      0          314   NO
  equality deletes                  0          470   NO
  position deletes                  0            5   NO
  records                        8795         8795   yes

disagreements: 3 of 5
```

The RisingWave run reported `total-delete-files = 0` on a table carrying 49
equality-delete files and was right to distrust it. This is sharper than "the
summary lies": the summary is **exactly right about data files and records, and
exactly wrong about every delete counter**. A reader who trusts it gets a
correct row count and a table that looks maintenance-free.

The 5 position-delete records also settle, in passing, that RisingWave's sink
writes a **hybrid** — equality deletes between batches and position deletes
inside them — rather than equality deletes only.

### Both readers on `ingestr.customers`, before

PyIceberg 0.11.1, verbatim
([`readers-pyiceberg.txt`](data/2026-08-17-before/readers-pyiceberg.txt)):

```
Traceback (most recent call last):
  File "<string>", line 7, in <module>
  File "/usr/local/lib/python3.12/site-packages/pyiceberg/table/__init__.py", line 2158, in to_arrow
    ).to_table(self.plan_files())
  File "/usr/local/lib/python3.12/site-packages/pyiceberg/table/__init__.py", line 2114, in _plan_files_local
    raise ValueError("PyIceberg does not yet support equality deletes: https://github.com/apache/iceberg/issues/6568")
ValueError: PyIceberg does not yet support equality deletes: https://github.com/apache/iceberg/issues/6568
```

DuckDB 1.5.5 on `SELECT count(*)`, verbatim
([`readers-duckdb.txt`](data/2026-08-17-before/readers-duckdb.txt)):

```
# docker VM memory: 7.7 GB
# started 10:55:54Z
# ended 11:00:02Z
# exit code: 137
```

Killed by the kernel after **4 minutes 8 seconds** with 7.7 GB available. The
ingestr note's `OOMKilled ExitCode=137` reproduces independently, on a different
branch, three days later, on a table that has since grown from 1.25 M to 1.60 M
records.

Note that the manifest counter reads the same table in about a second, because
manifest inspection never opens a data file. The instrument works precisely
where the readers do not.

## What the stand looked like after three days idle

Two conditions were found on startup. Neither is this branch's doing and both
are recorded rather than tidied away, because both are results.

### RisingWave could not resume, and did not say so

```
io.debezium.DebeziumException: The connector is trying to read change stream
starting at PostgresOffsetContext [... lsn=LSN{0/AC30F58}, txId=32538, ...
timestamp=2026-08-14T10:02:02.915361Z ...], but this is no longer available on
the server. Reconfigure the connector to use a snapshot mode when needed.
```

The stored offset points at WAL from **2026-08-14**, three days earlier. The
slot backing it was gone and Postgres had recycled the segments. RisingWave
resumes with `snapshot.mode=no_data`, so it cannot fall back to a re-snapshot,
and it runs with `errors.max.retries = -1`, so it retries that failure forever
instead of failing.

The symptom is a writer that looks healthy — container up, no restart loop — and
never advances. It was caught only because the manifest counter showed the same
snapshot id twice forty seconds apart. `risingwave/reset.sql` in this branch
drops and rebuilds the CDC objects to force a fresh snapshot; the Iceberg tables
are deliberately not dropped, since their accumulated delete files are the thing
under measurement.

### The dlt lab's abandoned slot, three days on

```
 slot_name |  plugin  | active | restart_lag | flush_lag | catalog_xmin_age
-----------+----------+--------+-------------+-----------+------------------
 dlt_slot  | pgoutput | f      | 592 MB      | 592 MB    |            81733
```

The dlt run recorded this slot at **15.8 MB and `catalog_xmin` age 2747**. Left
inactive for three days on a stand generating one operation every two seconds,
it reached **592 MB and age 81 733** — 37× the WAL and 30× the age. Total
`pg_wal` was 608 MB, so the abandoned slot accounted for **97% of it**.

`age(datfrozenxid)` stood at 117 526 on both databases. Dropping the slot
released all of it. The end state a stalled slot points at is not hypothetical
arithmetic; this is the curve toward it, measured.

## Measurement 1 — `RewriteDataFiles` against a live stream

The headline. Fluss's own compactor managed 6 rewrite commits out of 45 overall
and **zero** across 22 consecutive snapshots on the hot table, aborting every
time in `validateNoNewDeletesForDataFiles` with
`ValidationException: Cannot commit, found new delete for replaced data file`.

Same question, same shape of load: `risingwave.customers`, writer running and
committing roughly every 30 seconds, maintenance job running beside it.

### The ratio

```
$ docker compose logs flink-taskmanager | grep -c 'Creating rewrite plan'
10
$ docker compose logs flink-taskmanager | grep -c 'Successfully completed data file compaction'
10
$ docker compose logs flink-taskmanager | grep -c 'success=false'
0
$ docker compose logs flink-taskmanager | grep -c 'ValidationException'
0
$ docker compose logs flink-taskmanager | grep -c 'Cannot commit'
0
$ docker compose logs flink-taskmanager | grep -c 'found new delete'
0
```

| | Fluss (2026-08-13) | Iceberg `RewriteDataFiles` (here) |
|---|---|---|
| commits / attempts | **6 of 45** | **10 of 10** |
| on the hot table | **0 REPLACE / 22 snapshots**, 22 min | **6 REPLACE / 40 snapshots**, 16.5 min |
| aborts | every one, `ValidationException` | **0** |
| verbatim exception on abort | `Cannot commit, found new delete for replaced data file` | *no aborts occurred* |

The snapshot-operation count comes from
[`operations-live.txt`](data/2026-08-17-m1/operations-live.txt), window
11:22:15–11:38:47 UTC:

```
  append         34  (34/40)
  replace         6  (6/40)

replace (rewrite commits): 6 of 40 snapshots observed
```

**It wins where Fluss lost.** Ten attempts, ten commits, no aborts, against a
writer that never stopped.

### What each attempt did

```
$ docker compose logs flink-taskmanager | grep -oE 'Rewritten [0-9]+ files to [0-9]+ files'
Rewritten 534 files to 1 files
Rewritten 22 files to 1 files
Rewritten 40 files to 1 files
Rewritten 25 files to 1 files
Rewritten 38 files to 1 files
Rewritten 30 files to 1 files
Rewritten 36 files to 1 files
Rewritten 38 files to 1 files
Rewritten 25 files to 1 files
Rewritten 40 files to 1 files
```

The first attempt is the backlog — 534 accumulated data files into one, in 52
seconds. The remaining nine are steady state: the writer adds 25–40 small files
between rewrites and each rewrite folds them back to one.

One full cycle, verbatim
([`taskmanager-rewrite.log`](data/2026-08-17-m1/taskmanager-rewrite.log)):

```
11:14:41 JdbcLockFactory  Created JdbcLock{type=MAINTENANCE, lockId=risingwave.customers} lock with instanceId 3605eb7f-... with row count 1
11:14:41 DataFileRewritePlanner  Creating rewrite plan
11:14:42 DataFileRewritePlanner  Rewrite plan created [RewriteFileGroup{... numRewrittenFiles=534, numAddedFiles=0, numRewrittenBytes=1566110, maxOutputFileSize=187904819, inputSplitSize=134217728, expectedOutputFiles=1, outputSpecId=0}]
11:14:42 DataFileRewriteRunner  Rewriting files for group ... with 534 number of files
11:15:32 DataFileRewriteRunner  Rewritten 534 files to 1 files
11:15:33 SnapshotProducer  Committed snapshot 3650299385292328804 (BaseRewriteFiles)
11:15:33 DataFileRewriteCommitter  Successfully completed data file compaction
11:15:33 TaskResultAggregator  ... is TaskResult{taskIndex=0, startEpoch=1786965281186, success=true, exceptions=[]}
11:15:33 JdbcLockFactory  Deleted JdbcLock{...} lock with instanceId 3605eb7f-... with row count 1
```

### What made the difference — quoted, not guessed

The brief asked for the option to be quoted if the rewrite won. Two of the three
candidates it named do not exist here, and saying so is part of the answer:

- **`partial-progress.enabled` — exists, and was on.** In the Flink builder it is
  `partialProgressEnabled(boolean)`, set from `MAINT_PARTIAL_PROGRESS=true` with
  `partialProgressMaxCommits(10)`. This is the option Fluss's compactor has no
  equivalent of: it makes one conflicting file group cost one file group rather
  than the whole rewrite.
- **`max-concurrent-file-group-rewrites` — does not exist on the Flink builder.**
  It is a Spark action option. The Flink surface offers `parallelism(int)` on
  both `TableMaintenance` and the task builder, plus `maxFileGroupSizeBytes` and
  `maxFileGroupInputFiles`. This run used `MAINT_PARALLELISM=1`.
- **The lock factory** is `JdbcLockFactory` against `postgres-meta`, on its own
  `flink_maintenance` database, `lockId=risingwave.customers`. The log above
  shows it taken and released around every attempt.

An honest reading, though: with `parallelism=1` and a single unpartitioned
table, **only one rewrite is ever in flight**, and each one completed in 1–52
seconds against a 30-second commit cadence. The window where a conflicting
commit could land is small. This result says Iceberg's rewrite survives a live
stream at this cadence and this scale; it does not prove the concurrency model
is safe at arbitrary parallelism, and this run did not test that.

### Measurement 1, static control — the table Fluss's own compactor failed on

The live result above could be explained two ways: Iceberg's rewrite is better at
surviving concurrent commits, or this run simply met less contention. The
control separates them. Same job, same options, run against
`fluss.dbz_inventory_customers` — the table Fluss produced zero REPLACE
snapshots on — with **no writer at all**.

```
  1  Rewritten 26 files to 1 files
  commits  : 1
  failures : 0
TaskResult{taskIndex=0, startEpoch=1786968534787, success=true, exceptions=[]}
```

12:08:55 → 12:08:58, **3.4 seconds**.

```
  data files                     26 -> 1        (-25)
  equality-delete files          25 -> 15       (-10)
  position-delete files           2 -> 1        (-1)
  delete files                   27 -> 16       (-11)
  records                      6356 -> 5669     (-687)
  snapshots                      26 -> 27       (+1)
```

Two things worth naming. The static pass succeeds, as expected — but so did the
live one, ten times out of ten, which is the point: **the difference between
Fluss's outcome and this one is not the presence of a writer.** Fluss failed on
a moving table; Iceberg's rewrite succeeded on a moving table at the same load.

And the equality deletes only fall 25 → 15, not to zero, even with
`rewriteAll=true`. That is correct behaviour, not a partial failure: an equality
delete with a sequence number newer than the rewritten data files still applies
to the rewritten output, so it survives the rewrite. `RewriteDataFiles` resolves
the deletes that were already covered by the files it rewrote, and nothing more.
On `ingestr.customers` in measurement 2 they went to zero because the table was
static and every delete predated the rewrite.

**Combined measurement 1: 11 attempts, 11 commits, 0 aborts** across live and
static, against Fluss's 6 of 45.

## Measurement 4 — the growth curve, maintenance on against maintenance off

Identical instrument, identical 18-minute window, identical 30-second sampling
interval, counted from manifests
([`curve-maintenance-on.txt`](data/2026-08-17-m4/curve-maintenance-on.txt)).

| | RisingWave, untreated (2026-08-14) | with `RewriteDataFiles` (here) |
|---|---|---|
| equality-delete files | 153 → **300** | 235 → **110** |
| rate | **+8.2 / min** | **−6.9 / min** |
| position-delete files | — | 4 → **0** |
| data files | monotonic | sawtooth, 6 → 40 → 6, ends at 7 |
| rows added | +151 | +130 |
| window | 18 min | 18.2 min |

```
samples            : 37 over 18.2 min
  data_files                6 -> 7        (+1, +0.1/min)
  eq_delete_files         235 -> 110      (-125, -6.9/min)
  pos_delete_files          4 -> 0        (-4, -0.2/min)
  delete_files            239 -> 110      (-129, -7.1/min)
  data_records          39969 -> 40099    (+130, +7.1/min)
```

**Maintenance does not slow the accumulation, it reverses it.** The untreated
curve climbs at +8.2 delete files a minute; the treated one falls at −6.9 a
minute under a comparable write rate (+7.1 rows/min here against RisingWave's
+8.4). Position deletes reach zero and stay there.

The shape is a sawtooth. Between rewrites the writer adds 5–6 equality-delete
files and 25–40 data files; each rewrite removes roughly 30 equality-delete
files and folds the data files to one. The net is downward, which means at this
load the treatment has margin — it is not merely keeping pace.

## Measurement 2 — does the ingestr table come back? **Yes.**

**The writer is stopped, and has been since 2026-08-14.** The ingestr lab ended
three days before this branch started; nothing has written to this table since.
This is a repair on a static table and it measures a different thing from
measurement 1, which is why it is reported separately.

### Why no reader would open it — the number behind the OOM

The planner's own `ScanReport`, before anything was rewritten:

```
ScanReport{tableName=lakekeeper.ingestr.customers, snapshotId=4466458786236881483,
  totalPlanningDuration=PT2.30144796S,
  resultDataFiles=200,  resultDeleteFiles=19900,
  totalDataManifests=200, totalDeleteManifests=199,
  totalFileSizeInBytes=36675426, totalDeleteFileSizeInBytes=397799826,
  equalityDeleteFiles=199, positionalDeleteFiles=0, dvs=0}
  metadata={engine-version=1.20.5, iceberg-version=Apache Iceberg 1.11.0 (commit 6976e020...), engine-name=flink}
```

`resultDeleteFiles=19900` is 200 × 199: **every one of the 199 equality-delete
files applies to every one of the 200 data files**, because an equality delete
carries no file scoping. So the scan reads **380 MB of delete data against 35 MB
of actual data** — a 10.8× amplification on a table whose entire footprint is
38.6 MB.

That is why DuckDB died at 7.7 GB on a 38.6 MB table. The problem was never
size; it was that 9 816 logical rows sat behind a 200 × 199 cross-product. This
is Yingjun Wu's "read amplification becomes severe" with an integer attached.

### The repair

Submitted 11:57:18Z with `MAINT_REWRITE_ALL=true`, `MAINT_PARTIAL_PROGRESS=true`.

```
11:59:15  DataFileRewritePlanner    Creating rewrite plan
11:59:18  DataFileRewritePlanner    Rewrite plan created [... numRewrittenFiles=200, numRewrittenBytes=36675426, expectedOutputFiles=1]
11:59:18  DataFileRewriteRunner     Rewriting files for group ... with 200 number of files
12:04:51  DataFileRewriteRunner     Rewritten 200 files to 1 files
12:04:57  DataFileRewriteCommitter  Successfully completed data file compaction
12:04:58  TaskResultAggregator      TaskResult{taskIndex=0, ..., success=true, exceptions=[]}
12:05:01  DataFileRewritePlanner    Creating rewrite plan
12:05:01  DataFileRewriteRunner     Rewritten 1 files to 1 files
12:05:02  DataFileRewriteCommitter  Successfully completed data file compaction
```

| | |
|---|---|
| planning | 2.3 s |
| rewrite | 11:59:18 → 12:04:51, **5 min 33 s** |
| commit | 6 s |
| total, first attempt | **5 min 42 s** |
| second attempt (the one leftover file) | 1 s |
| attempts / commits / aborts | **2 / 2 / 0** |
| TaskManager peak | 1.76 GiB of 3 GiB, ~285% CPU |

### Before and after, from manifests

```
  data files                      200 -> 1          (-199)
  equality-delete files           199 -> 0          (-199)
  delete files total              199 -> 0          (-199)
  records                     1595598 -> 9816       (-1585782)
  data bytes                 36675426 -> 230447     (-36444979)
  eq-delete bytes             3820773 -> 0          (-3820773)
  snapshots                       200 -> 202        (+2)
```

**1 595 598 stored records collapse to 9 816 real ones.** 36.7 MB to 230 KB —
159× smaller, and the 9 816 matches the ~9 000 logical rows the ingestr note
said were in there.

### Both readers, verbatim, after

```
=== PyIceberg 0.11.1 on ingestr.customers, AFTER the rewrite ===
format-version: 2
OK rows = 9816 in 0.4s
columns: ['id', 'first_name', 'last_name', 'email', '_ingestr_loaded_at']

=== DuckDB 1.5.5 — SELECT count(*), AFTER ===
# started 12:06:00Z
OK count = 9816 in 2.3s
# ended 12:06:08Z
# exit code: 0
```

Against the same two commands before the repair:

| reader | before | after |
|---|---|---|
| PyIceberg 0.11.1 | `ValueError: PyIceberg does not yet support equality deletes` | **9 816 rows in 0.4 s** |
| DuckDB 1.5.5 | **OOMKilled, exit 137**, 4 min 8 s, 7.7 GB | **9 816 in 2.3 s** |

**The table comes back.** Both readers, the same versions that refused it,
open it in under three seconds.

### The cost, as a ratio

5 minutes 42 seconds of a 3 GB TaskManager at ~285% CPU, reading 380 MB of
delete data, to recover a table holding **nine thousand eight hundred and
sixteen rows**.

Per logical row that is roughly 35 ms of dedicated compute and 40 KB of delete
data read. The repair is cheap in absolute terms — six minutes, once — and
absurd in relative terms, which is the honest way to state it. It is also
entirely avoidable: the same job running continuously against RisingWave in
measurement 1 kept its table at one data file the whole time, for 1–2 seconds
per rewrite. **The expensive repair is the price of not having run maintenance
for three days**, not the price of maintenance.

## Measurement 5 — what maintenance costs the writer, and both freshness definitions

Measured with the maintenance job running throughout
([`freshness-both.txt`](data/2026-08-17-m5/freshness-both.txt)).

```
=== risingwave.customers — both definitions ===
  snapshot age        : n=119 min=0.1s p50=14.2s p90=26.5s max=31.0s mean=14.4s
  sentinel latency    : n=5   min=21.5s p50=30.2s p90=31.0s max=31.0s mean=28.5s
  observed commit gap : n=24  min=3.7s  p50=30.0s p90=30.1s max=30.6s mean=25.0s
  ratio sentinel/age  : 2.12x
```

**This is the number the series' comparison table was missing.** Snapshot age
p50 is 14.2 s; end-to-end sentinel latency p50 is 30.2 s. The ratio is
**2.12×**, against the ~2× a sawtooth predicts. Every earlier note in this
series quoted one of these two quantities and compared it against the other
tool's choice of the other one. Both are now produced by one instrument,
`dq/freshness.py both`, against one clock.

**The knob tells the truth.** RisingWave is configured
`commit_checkpoint_interval = 30`; the observed commit gap p50 is **30.0 s**.
Fourth data point on the open question — Fluss's 30 s produced 60 s, lab 1's
produced 32 s, RisingWave's produced 30 s here as it did in its own lab.

**Maintenance did not cost the writer a commit.** Over the window the writer
kept committing on its 30-second cadence while ten rewrites landed. The
`min=3.7s` commit gap is the artefact worth naming: it is a maintenance
`replace` snapshot landing between two writer `append` snapshots, which shortens
the observed gap without the writer having done anything differently. A
freshness number taken from snapshot ages alone would read that as the pipeline
briefly getting faster.

### Source-side, during maintenance

Maintenance touches Postgres not at all, and the source-side numbers agree: the
only slot is `rw_slot`, active, and `catalog_xmin` age stayed in the low tens
throughout. The one large source-side movement in this branch had nothing to do
with maintenance — it was the abandoned `dlt_slot` above.

## Measurement 3 — `ConvertEqualityDeletes`, and the question underneath it

The task **does not exist in any released Iceberg version**, settled in the
first-hour check above. It cannot be run and it was not run. What can be
answered is the question the task was supposed to answer: *would* converting
equality deletes to deletion vectors make these tables readable, or would it
just move the problem?

### A real V3 table carrying real deletion vectors

Built with `flink/dv-probe.sql`: 2 000 rows over 20 keys into a
`format-version=3` upsert table, so most key collisions land inside one
checkpoint.

```
$ docker compose run --rm verify python delete_files.py count dvprobe.dv
dvprobe.dv  (manifest-derived)
  data files            :        2   records=2000         bytes=14,054
  equality-delete files :        2   records=40           bytes=980
  position-delete files :        0   records=0            bytes=0
  deletion vectors      :        2   records=1960         bytes=1,039
  delete files (total)  :        4
  format-version        : v3
  snapshots             : 2
```

The density is worth a line of its own: **1 960 position-delete records in
1 039 bytes** across two deletion vectors, against 40 equality-delete records in
980 bytes. Two orders of magnitude apart per record.

### Does PyIceberg 0.11.1 read a deletion vector? **Yes.**

The scan on the mixed table still raises — but on the *equality* deletes, which
are checked first, so the raise alone proves nothing about DVs. The dispatch in
`pyiceberg/table/__init__.py::_plan_files_local` is explicit:

```python
if data_file.content == DataFileContent.DATA:
    data_entries.append(manifest_entry)
elif data_file.content == DataFileContent.POSITION_DELETES:
    delete_index.add_delete_file(manifest_entry, partition_key=data_file.partition)
elif data_file.content == DataFileContent.EQUALITY_DELETES:
    raise ValueError("PyIceberg does not yet support equality deletes: https://github.com/apache/iceberg/issues/6568")
```

A deletion vector is `content == POSITION_DELETES`, so it takes the handled
branch. And the handling is real, not nominal — PyIceberg 0.11.1 parsed a
deletion vector that Iceberg 1.11.0 had just written:

```
deletion vectors in manifests: 2
  00000-0-923b3ab9-...-00006.parquet  records=1380 bytes=520
  00000-0-923b3ab9-...-00003.parquet  records=580  bytes=519

pyiceberg.table.puffin exports: ['BitMap', 'EMPTY_BITMAP', 'Field', 'Footer',
  'FrozenBitMap', 'IcebergBaseModel', 'Literal', 'MAGIC_BYTES', 'MAX_JAVA_SIGNED',
  'PROPERTY_REFERENCED_DATA_FILE', 'PuffinBlobMetadata', 'PuffinFile']
PuffinFile parsed: True
  blobs: 1
   type=deletion-vector-v1 fields=[2147483645] offset=4 length=87
```

DuckDB 1.5.5 reads the same V3 table without complaint and gets the right
answer:

```
$ ... iceberg_reader.count_where('dvprobe.dv','1=1')
OK count = 20
```

Twenty distinct keys, correctly resolved through both the deletion vectors and
the equality deletes.

### So: the fix works — and the task that performs it does not exist

**The headline is "the fix works", not "the fix moves the problem."** Deletion
vectors are readable by both readers this series uses, including the PyIceberg
version that raises on lab 1's tables. A table whose equality deletes had been
converted to DVs would open in PyIceberg 0.11.1.

What blocks it is not the reader, it is that **`ConvertEqualityDeletes` ships in
no release**, and every writer in this series emits equality deletes alongside
whatever else it writes. The Flink upsert sink does it too — the probe table has
two equality-delete files sitting next to its deletion vectors, and that alone
is enough to make PyIceberg refuse.

One incidental trap, since it would cost someone an afternoon: **the deletion
vector files are named `.parquet`**. They are Puffin blobs — `file_format` in
the manifest says `PUFFIN` and `PuffinFile` parses them — but anything that
identifies files by extension will mislabel them.

## Measurement 6 — what is running

```
$ docker compose --profile maint ps
SERVICE             IMAGE                                           STATUS
datagen             debezium-stream-datagen                         Up 49 minutes
flink-jobmanager    debezium-stream/flink-maintenance:1.20-1.11.0   Up 3 minutes (healthy)
flink-maintenance   debezium-stream/flink-maintenance:1.20-1.11.0   Up 2 minutes
flink-taskmanager   debezium-stream/flink-maintenance:1.20-1.11.0   Up 49 minutes
lakekeeper          quay.io/lakekeeper/catalog:v0.13.1              Up 50 minutes (healthy)
minio               minio/minio:RELEASE.2025-07-23T15-54-02Z        Up 50 minutes (healthy)
postgres-meta       postgres:16-alpine                              Up 3 days (healthy)
postgres-source     quay.io/debezium/example-postgres:3.6           Up 50 minutes (healthy)
risingwave          risingwavelabs/risingwave:v3.0.2                Up 50 minutes (healthy)

long-lived services: 9
```

**9**, against lab 1's 6 and the Fluss chain's 12. Three of the nine exist only
because of maintenance:

| container | why |
|---|---|
| `postgres-meta` | Lakekeeper's catalog store, **and** the JDBC lock store |
| `minio` | object store |
| `lakekeeper` | REST catalog |
| `postgres-source` | the unchanged source |
| `datagen` | the unchanged load, one operation every two seconds |
| `risingwave` | the live writer under measurement — not part of maintenance |
| `flink-jobmanager` | **maintenance**: runs the graph, holds the trigger state |
| `flink-taskmanager` | **maintenance**: plans, rewrites, commits |
| `flink-maintenance` | **maintenance**: submits and supervises |

Five more containers run to completion and exit: `minio-init`,
`lakekeeper-migrate`, `lakekeeper-bootstrap`, `lakekeeper-init-warehouse`, and
`flink-lock-db`, which creates the lock database because `postgres-meta`'s init
scripts only run on first volume creation and this volume is three days old.

### Service or job? A job — and that is not a technicality

`TableMaintenance` builds a **continuous streaming graph**, not a periodic
batch. Its operators are visible in the execution graph:

```
Source: Monitor source for lakekeeper.risingwave.customers
  -> Trigger manager -> Watermark Assigner -> Filter 0 -> RDF Planner[0]
Rewrite[0]  ->  Rewrite aggregator[0]  ->  Rewrite commit[0]
Lock remover
```

The monitor source watches the table's commit stream; the trigger manager
evaluates a predicate (`scheduleOnInterval`, `scheduleOnCommitCount`,
`scheduleOnEqDeleteFileCount`) and fires a task when it is met. Nothing about it
is a cron. It occupies a task slot for its whole life whether or not it is
rewriting anything.

So the answer to "remove the broker and you become its ecosystem" gets another
data point, and it is not the flattering one: **removing the broker did not
remove the cluster.** This branch has no Kafka, no ZooKeeper, no Fluss
coordinator and no tablet server, and it still needs a JobManager, a
TaskManager and a submitter — three long-lived containers — to keep a table's
file count from growing without bound. Maintenance is not a thing you schedule;
it is a thing you run.

## Measurement 7 — snapshot and orphan bookkeeping

Run against the freshly repaired `ingestr.customers`, rewrite disabled,
`ExpireSnapshots` and `DeleteOrphanFiles` enabled, the orphan task scoped to the
table's own location.

### `ExpireSnapshots` works

```
12:11:44  IncrementalFileCleanup  Expired snapshot: BaseSnapshot{id=7718740638664755073, timestamp_ms=1786698411640, ...}
          ... 199 such lines ...
12:11:45  ExpireSnapshotsProcessor  Successfully finished expiring snapshots for lakekeeper.ingestr.customers
12:11:45  LockRemover  TaskResult{taskIndex=0, ..., success=true, exceptions=[]}
```

199 snapshots expired, table down to 5. Object count under the table prefix went
**1 116 → 917**, so 199 objects were released.

### `DeleteOrphanFiles` reports success and deletes nothing

```
12:12:47  DeleteFilesProcessor  Deleted 0 files from table lakekeeper.ingestr.customers using bulk deletes
12:12:48  DeleteFilesProcessor  WARN  Deleted only 0 of 199 files from table lakekeeper.ingestr.customers using bulk deletes
12:12:47  LockRemover  Processing result TaskResult{taskIndex=1, ..., success=true, exceptions=[]}
```

**It found 199 orphans, deleted 0, and reported `success=true, exceptions=[]`.**
The only signal that anything went wrong is a WARN line. It then repeated on
every subsequent trigger — 12:12:47, 12:13:44, 12:13:48 — finding the same 199
and deleting the same zero.

An operator watching `TaskResult` — which is the thing the API gives you, and
the thing a metric would be built on — would see a clean maintenance run
forever.

### Why, and it explains an older finding

```
$ curl -s http://localhost:8181/management/v1/warehouse | ...
  type                       s3
  bucket                     warehouse
  endpoint                   http://minio:9000/
  path-style-access          True
  push-s3-delete-disabled    True      <---
  remote-signing-enabled     True
  sts-enabled                True
```

Lakekeeper's storage profile sets **`push-s3-delete-disabled: true`**. The
credentials the catalog vends do not permit object deletion, so S3FileIO's bulk
delete removes nothing, and Iceberg does not surface that as a task failure.

**This explains the dlt run's unexplained result.** That note recorded that
`drop_table` through the REST catalog removed the catalog entry and left **143
objects in S3**, and treated it as a property of REST `drop_table`. It is not —
it is this flag. Any deletion path through this catalog behaves the same way,
including Iceberg's own orphan cleaner.

### Object accounting

| | |
|---|---|
| objects before | 1 116 |
| objects after | **917** |
| released by `ExpireSnapshots` | 199 |
| released by `DeleteOrphanFiles` | **0 of 199 found** |
| `data/` remaining | 403 |
| `metadata/` remaining | 514 |

The table now holds **one data file of 230 KB**. There are **403 objects in
`data/`** — the 200 original data files and 199 equality-delete files are still
there, three days old, referenced by nothing.

### What this changes about `dq/maintenance.py`

That file can expire snapshots and nothing else, because PyIceberg cannot
rewrite data files at all. Everything measured here — the 200→1 compaction, the
delete resolution that made both readers work, the orphan scan — is outside what
it can express. A real maintenance layer replaces it for rewriting.

But the honest addition is that a real maintenance layer did **not** replace it
for deleting. On this stand the Java `DeleteOrphanFiles` is exactly as unable to
remove an object as the Python one, for a reason that lives in the catalog
rather than in either tool. Reclaiming that 403 requires either flipping
`push-s3-delete-disabled` on the warehouse or deleting out of band.

## Unanswered, with conditions

- **`ConvertEqualityDeletes` was not run**, because it exists in no released
  Iceberg version (checked 1.10.2 and 1.11.0). Condition: it would need a
  nightly build or a source build of the Iceberg Flink module.
- **PyIceberg was not shown reading a deletion-vector-only table end to end.**
  It parsed a real DV and its scan planner routes DVs to the handled branch, but
  every table this stand can produce carries equality deletes alongside its DVs,
  because the Flink upsert sink writes both. Condition: a writer that emits
  position deletes without equality deletes, which nothing here does.
- **Concurrency was not tested above `parallelism=1`** on a single unpartitioned
  table. Condition: a partitioned table and `MAINT_PARALLELISM > 1`, where more
  than one file group commits at once.
- **Orphan deletion was not demonstrated**, only orphan *detection*. Condition:
  `push-s3-delete-disabled: false` on the warehouse.

## Deviations

1. **`ConvertEqualityDeletes` is unavailable in every released version**, so the
   equality-delete treatment measured here is `RewriteDataFiles`. Settled with
   output above.
2. **Every target table is v2.** Deletion vectors require v3, so the DV question
   is answered on a purpose-built v3 table rather than on the labs' tables. No
   existing table was upgraded: a format-version bump is metadata-only but it is
   not reversible, and these tables are evidence for published notes.
3. **The live writer is RisingWave, not the Fluss chain.** The brief drops
   ZooKeeper, the Fluss coordinator, the tablet server and the tiering
   submitter, so the table Fluss's own compactor failed on is available only
   static. Measurement 1 therefore runs twice — live against RisingWave and
   static against the Fluss table — and the static pass is the control.
4. **`DeleteOrphanFiles` is table-scoped, never warehouse-scoped.** The
   warehouse holds seven other labs' tables and a warehouse-wide sweep is free
   to delete files belonging to tables this branch is not measuring.
5. **`flink-metrics-prometheus` is pinned at 1.20.1 against a 1.20.5
   distribution**, because 1.20.5 of that artifact is not published on Maven
   Central. Patch-compatible within 1.20.
6. **The stand was not clean when this branch started.** Two conditions were
   found and both are recorded as findings rather than tidied away silently —
   see "What the stand looked like after three days idle".
7. **`docker compose run flink-maintenance` recreates the JobManager**, because
   the submitter declares it as a dependency. That killed and resubmitted the
   running RisingWave maintenance job at 11:57:34 (`Connection refused:
   flink-jobmanager/172.19.0.8:6123` in the TaskManager log). Measurement 1's
   tally was taken from the job before that restart. Later submissions in this
   note use `docker compose exec flink-jobmanager flink run` instead, which does
   not disturb running jobs.

## The instruments, and why they are committed

Four labs produced delete-file counts by four methods. `dq/fluss_measure.py`
read snapshot summary properties; the dlt, ingestr and RisingWave numbers came
from ad-hoc code that was never committed. This branch ends that.

**[`dq/delete_files.py`](../../dq/delete_files.py)** — every delete-file count
in this note and in the `flink-cdc` note comes from here, and it reads
manifests via `table.inspect.files()`, classifying by `content`:

| subcommand | used for |
|---|---|
| `count` | before/after totals everywhere |
| `summary-vs-manifest` | reproducing the summary defect in one command |
| `operations` | measurement 1's "N replace of M snapshots" |
| `curve` | measurement 4's growth curves |

**[`dq/freshness.py`](../../dq/freshness.py)** — both definitions from one
clock, which is what makes the 2.12× ratio quotable rather than inferred.

Two bugs were found while writing them, both pinned by tests, both of a kind
that would have produced a confidently wrong note:

- `table.metadata.snapshots` is in **table order, not clock order**. Taking a
  tail of it mixes hour-old snapshots into "the last 30".
- `snapshot.summary.operation` is an enum whose `str()` is `'Operation.REPLACE'`.
  Comparing it to `'replace'` reports **zero rewrite commits on a table that has
  them** — which is the exact claim this branch makes.

`make verify-unit` runs **39 unit tests** over the pure parts, no stand required.

The full suite is `42 passed, 5 skipped, 2 failed`. Both failures are
`tests/test_core.py::test_rowcounts_reconcile` and `::test_insert_propagates`,
which reconcile the source against the `cdc` namespace written by lab 1's
`debezium` service. That service is not in the `maint` profile and was not
running — `docker compose ps | grep -c '^debezium$'` returns 0. They are
integration tests for a chain this branch deliberately does not stand up, not
regressions from it.

## Credit

- Compaction against a live stream — **Niyazi Garagashli**, in the public thread
  under the 2026-08-06 post: "or until maintenance starts rewriting hot
  partition." The answer is that it rewrites it fine, 11 times out of 11.
- The equality-delete framing — **Yingjun Wu (RisingWave)**, whose warning "if
  delete files accumulate, read amplification becomes severe" now has an integer
  attached: `resultDeleteFiles=19900` on a table of 200 data files.
- Commit duration as an input separate from freshness — **Deniz Öz**. Measured
  here as the sawtooth ratio, 2.12×.
- Source-side metrics, `catalog_xmin`, and the wraparound end state — **Egor
  Kuts**. The abandoned `dlt_slot` reached 592 MB and `catalog_xmin` age 81 733
  in three days.
- The V4 deprecation thread — proposed by **Russell Spitzer** (October 2024),
  stalled on the absence of an alternative for streaming, revived by **Huaxin
  Gao** (July 2026) around V4. The language is unsettled: "V4 is discussing
  deprecation" is accurate, "V4 removes equality deletes" is not.
