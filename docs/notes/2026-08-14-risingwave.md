# RisingWave: the buffer moves into the processor

**Run:** 2026-08-14, Apple Silicon (arm64), Docker Desktop 27.3.1
**Change:** Debezium Server is gone. A streaming database holds state of its own
between the source and the lake. Source, catalog, object store and load are
unchanged.
**Status:** the stand is built and the first tests are executed. Measurements 1,
4, 6 and 7 have executed answers; 2, 3 and 5 are listed as unanswered.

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

## Unanswered

- **Measurement 2, re-delivery after an unclean stop.** Not run. RisingWave
  keeps checkpointed state of its own in `/root/.risingwave` on a named volume;
  what survives a kill is exactly the question and it is untested here.
- **Measurement 3, delete then insert of one key in one transaction**, 50 keys,
  and the two-place check the brief asks for — what RisingWave returns versus
  what the Iceberg table contains. Not run.
- **Measurement 5, compaction.** RisingWave documents no automatic Iceberg
  compaction; the growth of delete files over time and the read-latency cost
  were not measured, and no compaction was run.
- **Live row counts through DuckDB.** The reader used by the DQ runner failed on
  these tables with `BinderException`; the identifier form it needs was not
  worked out, so live-versus-source reconciliation is missing.
- **Snapshot-age freshness**, the definition lab 1 uses, as opposed to the
  end-to-end latency measured above.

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
