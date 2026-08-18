# RisingWave: the buffer moves into the processor

**Run:** 2026-08-14, Apple Silicon (arm64), Docker Desktop 27.3.1
**Change:** Debezium Server is gone. A streaming database holds state of its own
between the source and the lake. Source, catalog, object store and load are
unchanged.
**Status:** executed. All seven measurements have answers produced by this run.
What could not be answered is listed under "Unanswered" rather than filled in.

**Load, unchanged from lab 1:** `DATAGEN_INTERVAL_SECONDS=2`, the same four
tables, the same operation mix.

## Versions

| Component | Version |
|---|---|
| RisingWave | `v3.0.2`, `single_node`, **linux/arm64 native** |
| Debezium inside it | **3.2.4.Final** — see the first-hour check below |
| PyIceberg (reader used for the tests) | `0.11.1` — same as lab 1 |
| Lakekeeper / MinIO / Postgres | unchanged from lab 1 |

Nothing here runs under emulation.

## The three first-hour checks

**1. Does the S3-compatible endpoint work?** The brief flagged this as a
possible stop: the catalog documentation confirms REST and Lakekeeper but never
mentions MinIO, and `s3.endpoint` does not appear in the REST-catalog parameter
list. It is accepted:

```sql
CREATE SINK s_customers FROM rw_customers WITH (
  connector = 'iceberg', type = 'upsert', primary_key = 'id',
  catalog.type = 'rest',
  catalog.uri = 'http://lakekeeper:8181/catalog',
  catalog.name = 'lakekeeper',
  warehouse.path = 'lakehouse',
  database.name = 'risingwave', table.name = 'customers',
  s3.endpoint = 'http://minio:9000',
  s3.access.key = 'minio', s3.secret.key = 'minio12345',
  s3.region = 'local-01', s3.path.style.access = 'true',
  create_table_if_not_exists = 'true',
  commit_checkpoint_interval = '30'
);
```

No stop. The sink creates the namespace and the table itself.

**2. Architecture.** arm64 native, so no timing number here carries an emulation
caveat — unlike lab 1, whose sink image is amd64-only.

**3. Is the CDC connector really not Debezium?** The brief expected it not to be,
and said to settle it with evidence rather than either reading of the docs. The
evidence says it is:

```
$ ls /risingwave/bin/connector-node/libs | grep -ci debezium
14
$ ls /risingwave/bin/connector-node/libs | grep -i debezium | head -5
debezium-api-3.2.4.Final.jar
debezium-common-3.2.4.Final.jar
debezium-connector-binlog-3.2.4.Final.jar
debezium-connector-mongodb-3.2.4.Final.jar
debezium-connector-mysql-3.2.4.Final.jar
```

**RisingWave ships Debezium 3.2.4 inside its connector node.** The documentation
contrasts "the built-in PostgreSQL CDC connector" with "using a CDC tool (like
Debezium)", and the product contains the second thing to implement the first.
The reason the brief gave for expecting different semantic answers than lab 1 —
that Flink CDC embeds Debezium and RisingWave should not — does not hold.

## Everything works, which is itself the finding

Three statements brought the whole chain up, and the initial load matched the
source exactly:

```
$ SHOW SOURCES; SHOW TABLES; SHOW SINKS;
public.pg_source
public.rw_customers
public.s_customers

rows in risingwave: 7948
rows in source:     7948
```

RisingWave created the publication itself (`publication.create.enable`), took a
consistent snapshot and switched to streaming without a separate step. For
contrast in this series: dlt cannot do an initial load and CDC at the same time
at all, and ingestr refuses CDC into Iceberg outright.

## 1. Two freshness numbers, and the gap between them

Measured with a sentinel row: insert into Postgres, then poll RisingWave and the
Iceberg table until it appears. Five samples.

```
sample 1: rw=0.88s iceberg=25.44s
sample 2: rw=1.52s iceberg=30.82s
sample 3: rw=1.72s iceberg=30.95s
sample 4: rw=1.72s iceberg=28.87s
sample 5: rw=0.87s iceberg=29.72s

freshness_inside_risingwave: n=5 min=0.87s p50=1.52s max=1.72s mean=1.34s
freshness_in_iceberg:        n=5 min=25.44s p50=29.72s max=30.95s mean=29.16s
gap p50 = 28.21s
```

**The price of the lake is 28 seconds.** That is the number Niyazi Garagashli's
question was really about: "something I can immediately query and serve" costs
1.5 s here, and the same row in the lake costs 30 s, and the two are configured
independently.

The Iceberg figure lands on the configured `commit_checkpoint_interval = 30`.
Worth noting against the Fluss lab, where `table.datalake.freshness=30s`
produced an observed commit interval of 60 s: here the knob does what it says.

**A definition caveat that matters for comparing to lab 1.** These are
end-to-end sentinel latencies. Lab 1's 15.2 s is the DQ runner's definition —
the age of the current snapshot, sampled uniformly, which for a sawtooth lands
near half the commit interval. The two are not the same quantity and are not
directly comparable; the snapshot-age measurement was not taken here.

## 4. Which delete files are there, and can PyIceberg read the table

**This is where the task earns its keep.** The RisingWave article that this
series cites describes a hybrid: position deletes inside a batch, equality
deletes between batches. The shipped sink does exactly that, and here are the
counts, read from the manifests:

```
table               snaps    src    data  eq-del pos-del  summary  pyiceberg
customers              16   8045     110      49       3        0  READ_FAIL(ValueError)
orders                  6   2740      15       0       0        0  READ_OK
products                7      9      17      11       2        0  READ_FAIL(ValueError)
products_on_hand        7      9      17      11       1        0  READ_FAIL(ValueError)
```

```
$ manifests: 8  ->  ManifestContent.DATA: 4, ManifestContent.DELETES: 4
$ file content counts: {0: 28, 2: 12, 1: 3}      # 0=data, 1=position, 2=equality
```

Both delete types coexist on every table that receives updates. **Answer to the
question the brief called the most interesting in the set: yes, the product does
what the article describes.**

**Two findings come with it.**

*The snapshot summary does not report the delete files.* The `summary` column
above is `total-delete-files` from the snapshot summary, and it reads `0` on a
table carrying 49 equality-delete files. An audit done through snapshot
properties — which is exactly how the Fluss and dlt labs in this series counted
delete files — would conclude there are none here. The manifests have to be
inspected instead.

*An append-only table stays readable.* `orders` is the one table the generator
only ever inserts into. It has zero delete files of either kind and PyIceberg
reads it, in the same run, in the same namespace, with the same sink
configuration. The three tables that receive updates all fail with lab 1's
error:

```
ValueError: PyIceberg does not yet support equality deletes:
            https://github.com/apache/iceberg/issues/6568
```

So the boundary is not the tool and not the catalog — it is whether a table ever
receives an update.

## 2. Re-delivery after an unclean stop

`docker compose kill -s SIGKILL risingwave` mid-stream, then start it again:

```
before kill 09:39:23   source 8121
killed      09:39:24
restarted   09:39:28
healthy     09:39:39      <- 15 seconds, no manual step

after catch-up:
source            : 8145
risingwave        : rows=8145 distinct=8145 dup=0
iceberg           : rows=8141 distinct=8141 dup=0
```

**No duplicates anywhere.** RisingWave came back to an exact match with the
source; the lake trailed by four rows, which is one commit cycle of lag, not
loss. Lab 1's answer to this experiment was a **second live copy** of the
re-delivered key. Recovery took 15 seconds against lab 1's ~1.5 minutes, and
there `restart: unless-stopped` was what did the recovering.

The state that made this work lives in `/root/.risingwave` on a named volume —
checkpointed by the cluster itself rather than reconstructed from the source.

## 3. Delete then insert the same key in one transaction

50 keys, one transaction each, `DELETE` then `INSERT` of the same id, checked in
both places as the brief asks:

```
live in postgres      : 50
in risingwave         : rows=50 distinct=50
in iceberg            : rows=50 distinct=50
iceberg rows with the reinserted email: 50
```

**The insert wins, 50 of 50, and the two places agree.** Lab 1's answer was the
opposite — delete wins 50 of 50, decided by the sink's dedup ladder
(`INSERT:1, READ:2, UPDATE:3, DELETE:4` in `compareByTsThenOp`). There is no
such ladder here: RisingWave materialises the row's current state in its own
storage and the sink emits that state, so arrival order decides and the last
write for a key is the one that survives.

Worth noting for the series: the Fluss chain reached the same answer through a
different mechanism — no in-batch dedup at all. Same result, two different
reasons, and only lab 1's original sink gets it wrong.

## 5. Delete files grow, and nothing compacted them **in this run**

> **Correction, 2026-08-18.** The sentence that stood here — "RisingWave
> documents no automatic Iceberg compaction" — is false. v2.7.0 shipped
> `files-with-delete` Iceberg compaction and this stand ran v3.0.2, so the
> feature was in the image. `setup.sql` never set `enable_compaction`, which
> defaults to `false`, and the host had more cores than the built-in license key
> permits, so it could not have been enabled here anyway. **The measurement
> below stands and is relabelled "untreated"; the explanation was wrong.**
> Re-measured in [2026-08-18-risingwave-defaults.md](2026-08-18-risingwave-defaults.md).

Sampled every three minutes for eighteen minutes, counting from the manifests:

```
elapsed  snaps   data  eq-del  pos-del   del-bytes  read_s    rows
      2     42    278     153        3      139692    0.50    8151
    183     48    315     175        3      158986    0.44    8177
    364     54    357     197        3      178252    0.67    8213
    545     60    393     227        4      206357    0.68    8229
    726     66    430     250        4      226555    0.59    8252
    908     72    469     273        4      246697    0.70    8280
   1089     78    506     300        4      270356    0.70    8302
```

In eighteen minutes, at one operation every two seconds:

- snapshots 42 → 78, one per 30 s, exactly the configured commit interval
- data files 278 → **506**
- equality delete files 153 → **300**, very nearly doubled
- position delete files 3 → 4, effectively flat
- delete-file bytes 140 KB → **270 KB**
- the table itself grew by **151 rows**

**Files accumulate about 12 per minute while the table gains 8 rows per minute.**
The half of the hybrid that accumulates is the equality half — the expensive one
for readers — while position deletes stay where they are. This is the
"read amplification becomes severe" that RisingWave's own article warns about,
measured rather than quoted.

Read latency for the identical query moved 0.50 s → 0.70 s across the window.
The samples are noisy (0.44 at one point) and eighteen minutes is a short lever,
so the honest statement is: the trend is upward and consistent with the file
growth, and the effect size here is too small to quote as a rate.

**No compaction path was run**, and that is a property of this run rather than
of the product.

> **Correction, 2026-08-18.** "RisingWave exposes none for the Iceberg sink" is
> false. It exposes `enable_compaction`, off by default, licensed, and requiring
> a compactor node started with `--compactor-mode dedicated-iceberg` that
> `single_node` does not provide. Enabled without that node it runs nothing and
> reports nothing. Enabled with it, the delete-file curve goes flat (−0.1/min)
> instead of climbing (+8.2/min here) — it holds the line rather than clearing
> the backlog, and the table stays unreadable to PyIceberg either way. Measured
> in [2026-08-18-risingwave-defaults.md](2026-08-18-risingwave-defaults.md).

## 6. What is running now

```
$ docker compose --profile risingwave ps --format '{{.Service}}'
datagen  lakekeeper  minio  postgres-meta  postgres-source  risingwave
6
```

**6 services, the same count as lab 1, dlt and ingestr.** `single_node` packs
meta, compute, frontend and compactor into one container; a production
deployment splits them, and the brief's question about the count going up would
be answered differently there. Said plainly: this number is a property of the
deployment mode chosen for the lab, not of RisingWave.

What it buys that the others do not: the Postgres wire protocol on 4566. Every
query in this note against RisingWave was issued with an ordinary `psql`, no
additional engine.

## 7. Source-side health

```
slot_name | active | plugin   | restart_lag | catalog_xmin_age
rw_slot   |   t    | pgoutput |      132608 |               34
walsenders 1
publications: rw_pub
```

RisingWave creates the slot and the publication itself and **holds the walsender
open permanently**, like lab 1 and the Fluss chain, and unlike dlt and ingestr
which connect per run. 132 KB of retained WAL and a `catalog_xmin` 34
transactions behind, at a 30-second commit cadence.

*Also observed, and not about RisingWave:* the `dlt_slot` left behind by the
previous lab was still present, inactive, holding 15.8 MB of WAL with a
`catalog_xmin` age of 2747. An abandoned slot keeps retaining WAL until someone
drops it. It was dropped before these numbers were taken.

## A note on reading these tables

`dq/iceberg_reader.live_count()` fails here with `BinderException`, and the
reason is semantic rather than technical: it filters on `__deleted`, and
**RisingWave's tables have no such column**. The upsert sink deletes rows for
real, through equality deletes, instead of keeping a soft-deleted copy the way
lab 1 and the Fluss chain do. Live rows are simply all rows. Plain
`SELECT count(*)` through DuckDB works, and every count in this note uses it.

That is a third distinct delete semantics across the series, and it is why one
DQ runner cannot be pointed at all of these stands unchanged.

## Unanswered

- **Snapshot-age freshness**, the definition lab 1's DQ runner uses, as opposed
  to the end-to-end sentinel latency measured above. The two are different
  quantities and only the second was taken.
- **Whether an external compaction fixes the growth in measurement 5.** A Trino
  or Spark rewrite was not attempted here. Both halves of this have since been
  answered: Iceberg's own `RewriteDataFiles` clears it at −6.9 files/min
  ([2026-08-17-flink-maintenance.md](2026-08-17-flink-maintenance.md)), and
  RisingWave's own `enable_compaction` — which this note wrongly said did not
  exist — holds it flat at −0.1/min
  ([2026-08-18-risingwave-defaults.md](2026-08-18-risingwave-defaults.md)).
  The open question was never "does RisingWave have compaction" but "does its
  compaction resolve equality deletes". It does not: they fall but never reach
  zero, and PyIceberg still refuses the table.
- **A longer window for the read-latency trend.** Eighteen minutes shows the
  direction but is too short to quote a rate.

## Credits

The architecture under test was named by **Niyazi Garagashli** in the public
thread under the 2026-08-06 post. The equality-delete framing, and the hybrid
this note confirms, come from **Yingjun Wu (RisingWave)**, whose article the
post cites.

## Reproducing

```bash
make up-risingwave
psql -h localhost -p 4566 -U root -d dev      # the whole interface
```
