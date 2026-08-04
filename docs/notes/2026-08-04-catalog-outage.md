# Catalog outage: what actually happens when Lakekeeper goes away

**Run:** 2026-08-04, on the live stand (`make up-all`, generator running)
**Scenario:** `docker compose stop lakekeeper` → wait → `docker compose start lakekeeper`
**Status:** executed; the README description of this scenario was optimistic and
has been corrected, and the run exposed a real hole in the DQ runner

## Why this was worth running

The README listed a catalog outage as a learning scenario, in prose: "debezium
retries commits; resumes after start". Nothing in the repository showed a log,
a metric, or a recovery time. Two of those three turned out to be wrong.

## What happened

**15:02:45 — catalog stopped.** All checks green, `dq_cycle_errors_total 0`.

**Debezium does not sit and retry. It dies and is restarted.** The engine fails
on the first REST call after the catalog disappears, and every restart attempt
fails during startup, roughly every five seconds:

```
15:03:00 ERROR [io.deb.emb.asy.AsyncEmbeddedEngine] Engine has failed with :
  java.util.concurrent.ExecutionException: org.apache.iceberg.exceptions.RESTException:
  Error occurred while processing HEAD request
15:03:00 ERROR [io.deb.ser.ConnectorLifecycle] Connector completed: success = 'false'
15:03:06 ERROR [io.qua.run.Application] Failed to start application:
  java.lang.RuntimeException: Failed to start quarkus
  Caused by: org.apache.iceberg.exceptions.RESTException: Error occurred while processing GET request
15:03:10 ERROR [io.qua.run.Application] Failed to start application: ...
15:03:15 ERROR [io.qua.run.Application] Failed to start application: ...
```

```
debezium-stream-debezium-1   restarting   Restarting (1) 28 seconds ago
```

What makes the scenario recover is not internal retry logic but
`restart: unless-stopped` in compose. The distinction matters: a stand without
that policy would stay down after the catalog came back.

**The DQ runner reported perfect health while the catalog was gone.** 100
seconds into the outage:

```
dq_check_ok{check="duplicates",table="inventory.customers"} 1.0
dq_check_ok{check="freshness",table="inventory.customers"}  1.0
dq_check_ok{check="keys",table="inventory.customers"}       1.0
dq_check_ok{check="rowcount",table="inventory.customers"}   1.0
dq_cycle_errors_total 3.0
dq_cycles_total 29.0
```

Only `dq_cycle_errors_total` moved. The check gauges kept their last successful
values because the failure was raised where the catalog is built — outside the
per-table loop — and that handler reset nothing. This was the same defect the
repo review flagged for the per-table handler, one level up, and it is arguably
worse: with the catalog completely unreachable the "Failed DQ checks" panel
showed zero.

Fixed in `dq/runner.py`: the cycle-level handler now zeroes every check for
every table, because nothing was verified that cycle. Re-run with the catalog
still down:

```
dq_check_ok{check="duplicates",table="inventory.customers"} 0.0
dq_check_ok{check="freshness",table="inventory.customers"}  0.0
dq_check_ok{check="keys",table="inventory.customers"}       0.0
dq_check_ok{check="nulls",table="inventory.customers"}      0.0
dq_check_ok{check="rowcount",table="inventory.customers"}   0.0
```

**15:06:22 — catalog started. 15:08:23 — everything back.** No manual step:

```
debezium-stream-lakekeeper-1   Up 2 minutes (healthy)
debezium-stream-debezium-1     Up About a minute
dq_check_ok{...} 1.0   (all five checks)
dq_freshness_seconds{table="inventory.customers"} 15.2
```

Recovery took about a minute and a half from the catalog being reachable to the
first successful commit — most of it the sink's own startup, which is slow under
emulation on Apple Silicon.

## Takeaways

- The sink treats the catalog as a hard dependency: no catalog, no process. In
  production that means the restart policy (or the orchestrator's equivalent) is
  part of the availability story, not a detail.
- Nothing was lost. The replication slot holds the WAL while Debezium is down,
  and after recovery the backlog is drained — the same at-least-once path that
  causes duplicate PKs after an unclean stop
  ([2026-07-22](2026-07-22-upsert-duplicates.md)).
- A monitoring system that only refreshes gauges on success reports health it
  has not observed. Failure has to write to the same gauges as success.

## Reproducing

```bash
make up-all
docker compose stop lakekeeper
docker compose logs -f debezium          # RESTException, then restart loop
curl -s localhost:8000/metrics | grep dq_check_ok
docker compose start lakekeeper          # recovers on its own in ~1-2 min
```
