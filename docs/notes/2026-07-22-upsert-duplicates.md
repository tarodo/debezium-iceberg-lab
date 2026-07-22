# Incident: duplicate PK in upsert table (id=2390)

**Detected:** 2026-07-22, by the `duplicates` DQ check
**Table:** `cdc.dbz_inventory_customers`
**Status:** reproduced, explained, remediated; the limitation is accepted as a
known trade-off of the design (see README -> "Limitations of the sink's upsert
implementation")

## Symptom

dq-runner metrics:

```
dq_check_ok{check="duplicates",table="inventory.customers"} 0.0
dq_duplicate_pk_rows{table="inventory.customers"} 1.0
dq_rowcount_diff{table="inventory.customers"} 1.0     # iceberg live = source + 1
```

The row pair itself — two **live** versions of the same PK, byte-for-byte identical:

```
(2390, 'fwbcqoyfxtjj@example.com', __op='c', __deleted='false', ts='2026-07-21 09:32:57.657')
(2390, 'fwbcqoyfxtjj@example.com', __op='c', __deleted='false', ts='2026-07-21 09:32:57.657')
```

Context: the day before, the host was shut down with the lab still running
(an unclean stop of Debezium Server).

## Question: "so what does upsert even mean if duplicates are possible? which field is it upserting on — not the PK?"

**The upsert is by PK.** The key of the Debezium event (the source table's PK)
becomes the *identifier field* of the Iceberg table — verified on the live table:

```python
>>> tbl.schema().identifier_field_names()
{'id'}
```

Duplicates are possible not because the key is "wrong", but because **"upsert" in
an append-only format is a protocol, not a storage property**:

1. Iceberg has no indexes, no UPDATE-in-place, and no uniqueness enforcement —
   the identifier field is metadata for engines, not a constraint.
2. The sink implements upsert as **merge-on-read**: each batch writes an
   *equality-delete file* ("consider all earlier rows with id IN (...) deleted")
   and a *data file* with the new versions. The reader (DuckDB/Trino) applies
   the delete files at scan time.
3. Uniqueness relies on two mechanisms: in-batch deduplication (by
   `upsert-dedup-column`, default `__source_ts_ns`, tie-break on `__op`) and
   cross-batch equality deletes.

## Why the duplicate still appeared

A chain of three factors:

1. **At-least-once.** Debezium acknowledges its position (offset + feedback to
   the Postgres replication slot) only *after* the Iceberg commit. An unclean
   stop between the commit and the acknowledgment means events get re-delivered
   after restart.
2. **Append optimization for pure-INSERT batches.** A batch made up only of
   `c` events is written by the sink as a plain append **with no
   equality-delete file** (the logic being "an insert has nothing to delete").
   The re-delivered INSERT landed in a different batch that was also
   insert-only → no delete file → a second live copy.
3. **The storage layer doesn't resist it.** Iceberg accepted the second row
   with the same identifier — nobody checks uniqueness.

In-batch deduplication is powerless here by construction: the copies ended up
in *different* batches (within a single batch, merging by key would have kept
only one).

## Remediation

Any subsequent upsert of this key writes an equality-delete that covers
**both** old copies (their sequence numbers are lower):

```bash
docker compose exec -T postgres-source psql -U postgres -c \
  "UPDATE inventory.customers SET email = email WHERE id = 2390;"
```

Result (after the batch goes through, ~30-60s):

```
before: [(2390, 'c', 'false'), (2390, 'c', 'false')]
after:  [(2390, 'u', 'false')]
dq_duplicate_pk_rows{table="inventory.customers"} 0.0
```

Important: a regular bin-pack compaction does **not** remove this kind of
duplicate — it applies already-existing delete files and merges small parquet
files, but it does not deduplicate rows by key. A systemic cleanup requires an
offline dedup-rewrite (Trino/Spark, `row_number()` over the identifier) or, as
here, "touching" the key.

## Takeaways for this architecture

- The memiiso sink's upsert mode is "SCD1 by PK, contingent on exactly-once
  delivery" — which a Kafka-less transport does not provide. The actual
  guarantee is: **eventually consistent by key + at-least-once**.
- Monitoring is mandatory: the `duplicates` DQ check (present in dq-runner) is
  exactly what caught this incident.
- The risk window is directly proportional to batch size: our move to
  30-second batching increased the number of events re-delivered after a
  failure.
- In production, on top of this you need either a periodic dedup-rewrite or a
  deduplicating view (`QUALIFY row_number() OVER (PARTITION BY id ORDER BY
  __source_ts_ms DESC) = 1`) for consumers that cannot tolerate duplicates.
