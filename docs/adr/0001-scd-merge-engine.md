# ADR-0001: Engine for the SCD1/SCD2 merge step

**Date:** 2026-07-23
**Status:** accepted
**Context:** Phase 2 of the lab — turn the at-least-once CDC append log
(`staging.*`, written by Debezium Server in append mode) into clean SCD1 and
SCD2 Iceberg tables. Requirements: lightweight engine; 1000+ uniform tables at
~zero marginal cost per table; production-grade tests/DQ/observability;
automatic schema-change propagation.

## Reasoning chain

1. **The merge step has zero per-table business logic.** For every table the
   work is identical: read new events → dedup by (PK, `__lsn`) → SCD1 MERGE /
   SCD2 interval build. Only metadata varies (table name, PK, column list) —
   and all of it is readable from the catalog.
2. **That is the fork.** dbt and SQLMesh are built for the opposite world —
   one model file per table, each with its own logic. Their unit of work taxes
   every table. The honest question for each candidate: what does table #1001
   cost?
3. **Cost of table #1001:**
   - dbt: +1 generated model file (codegen pipeline to maintain), parse time
     for 1000 models per run, SCD2 written by hand anyway (snapshots capture
     state-at-run-time, not event logs).
   - SQLMesh: same codegen reality; native SCD2 and excellent state model, but
     1000-model state and plan/apply ceremony per template change; younger
     tool on an atypical usage pattern.
   - PySpark: engine indifferent to table count, but the heaviest containers
     in this lab, needs an orchestrator, and the generic logic still has to be
     written by hand — price of the custom runner plus the weight of Spark.
   - Generic metadata-driven runner + Trino: one row in a registry, or zero
     effort with namespace autodiscovery. One logic → one test suite.
4. **What we give up with the runner** (honesty): frameworks provide state,
   idempotent restarts, backfills, docs, community patterns for free. Here
   they are our responsibility (~200 lines of Python) — mitigated by Phase 1's
   established harness patterns (env-driven runner loop, pytest-in-container,
   Prometheus gauges, Marquez emitter) and by the battle-tested SCD semantics
   ported from the raw_load project.
5. **Six-month risks:** dbt — a forest of generated files nobody dares touch;
   SQLMesh — hostage of a young tool off its main path; Spark — a heavy lab
   that slows every experiment; runner — feature creep into a homegrown
   framework. The runner risk is contained by a hard boundary: SCD1/SCD2
   mechanics only, business logic lives downstream.

## Decision

**Generic metadata-driven runner (Python) + Trino as the SQL executor.**
Two Jinja SQL templates (SCD1, SCD2), namespace autodiscovery with PK taken
from Iceberg identifier fields, optional YAML overrides, watermarks as target
table properties with exact data-derived fallback, idempotent merges.

## Consequences

- (+) Marginal cost of a new table ≈ 0; the lab stays lightweight; full
  understanding of SCD mechanics down to the SQL.
- (+) Trino in the stack also unlocks Iceberg maintenance (compaction,
  dedup-rewrite) deferred from Phase 1.
- (−) State/idempotency/backfill are ours to build and test.
- (risk) Scope discipline required: the runner must never grow business
  transformations.

## Alternatives considered

dbt + Trino (industry standard, best skill transfer; rejected for per-table
tax and hand-built SCD2), SQLMesh + Trino (native SCD2, modern plan/apply;
rejected for codegen+state overhead at 1000 uniform models and tool youth),
PySpark + Airflow (enterprise classic; rejected for weight in this lab while
still requiring the same hand-written generic logic).
