# `postgres-survival` — a source you are allowed to break

Every other task in this series holds the source constant. This one cannot: the
end state Egor Kuts describes (a stalled slot pins `catalog_xmin`, autovacuum
cannot advance the freeze horizon, Postgres refuses new transactions) is not
reachable by waiting. At `DATAGEN_INTERVAL_SECONDS=2` the stand burns roughly
43 200 transactions a day and wraparound protection triggers near two billion.

So this instance exists to be driven to that state, on port **5435**, never
`postgres-source` on 5433 which the comparison labs share.

## The route to the end state, and the scale factor

Two legitimate routes exist and mixing them silently is not acceptable. This
stand uses **lowered thresholds**, which reaches the real refusal on a real
Postgres with the arithmetic scaled down:

| setting | stock | here | factor |
|---|---|---|---|
| `autovacuum_freeze_max_age` | 200 000 000 | 100 000 | **2000x** |
| `vacuum_freeze_min_age` | 50 000 000 | 10 000 | 5000x |
| `vacuum_freeze_table_age` | 150 000 000 | 50 000 | 3000x |
| `vacuum_failsafe_age` | 1 600 000 000 | 800 000 | 2000x |
| `max_slot_wal_keep_size` | -1 (unlimited) | -1, raised per experiment | — |

Every number produced against this instance is a **proof that the chain
exists**, not a rate. Rates come from stock settings, and the note says which is
which next to every figure.
