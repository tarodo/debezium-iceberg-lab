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

## What is running

<!-- filled in measurement 6 -->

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
