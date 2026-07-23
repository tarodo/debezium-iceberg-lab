"""Spec section 6 scenarios against live Trino+Iceberg. No mocks."""
import uuid

import pytest

import scd_registry
import scd_runner
import scd_trino
import scd_watermark

CFG = {
    "staging_ns": "staging_test",
    "scd1_ns": "scd1_test",
    "scd2_ns": "scd2_test",
    "ops_ns": "ops_test",
    "overrides_path": "/nonexistent.yaml",
    "interval": 0,
}
SENTINEL = "TIMESTAMP '9999-12-31 00:00:00 UTC'"


@pytest.fixture(scope="session", autouse=True)
def _cleanup_test_namespaces():
    """Drop every *_test schema this suite may have created, so runs don't
    accumulate junk in the live catalog. Best-effort: a namespace that was
    never created (e.g. ops_test, when no ops row write ever landed) is fine
    to skip, and any Trino error here must never fail the suite."""
    yield
    try:
        for ns in (CFG["staging_ns"], CFG["scd1_ns"], CFG["scd2_ns"], CFG["ops_ns"]):
            try:
                tables = scd_trino.fetch(f"SHOW TABLES FROM {ns}")
                for (table,) in tables:
                    scd_trino.execute(f"DROP TABLE IF EXISTS {ns}.{table}")
                scd_trino.execute(f"DROP SCHEMA IF EXISTS {ns}")
            except Exception as exc:
                print(f"{ns}: cleanup skipped ({exc})")
    except Exception as exc:
        print(f"test namespace cleanup failed: {exc}")


@pytest.fixture(scope="module")
def catalog():
    return scd_runner.make_catalog()


def make_staging(events):
    """events: list of (id, email, op, lsn). Returns TableSpec with fresh table."""
    name = f"t_{uuid.uuid4().hex[:8]}"
    fqn = f"{CFG['staging_ns']}.{name}"
    scd_trino.execute(f"CREATE SCHEMA IF NOT EXISTS {CFG['staging_ns']}")
    scd_trino.execute(
        f"CREATE TABLE {fqn} (id BIGINT, email VARCHAR, "
        "__op VARCHAR, __deleted VARCHAR, __lsn BIGINT, "
        "__source_ts_ms TIMESTAMP(6) WITH TIME ZONE)"
    )
    insert_events(fqn, events)
    return scd_registry.TableSpec(
        name=name, staging_fqn=fqn, pk=["id"], biz_cols=["id", "email"]
    )


def insert_events(fqn, events):
    values = ", ".join(
        f"({i}, '{e}', '{op}', '{str(op == 'd').lower()}', {lsn}, "
        f"TIMESTAMP '2026-01-01 00:00:00 UTC' + INTERVAL '{lsn}' SECOND)"
        for i, e, op, lsn in events
    )
    scd_trino.execute(f"INSERT INTO {fqn} VALUES {values}")


def scd1_rows(spec):
    return scd_trino.fetch(
        f"SELECT id, email, deleted_flg FROM {CFG['scd1_ns']}.{spec.name} ORDER BY id"
    )


def scd2_rows(spec):
    return scd_trino.fetch(
        f"SELECT id, email, deleted_flg, is_active_flg, effective_from_lsn "
        f"FROM {CFG['scd2_ns']}.{spec.name} ORDER BY id, effective_from_lsn"
    )


def run(catalog, spec):
    results = scd_runner.run_table(catalog, spec, CFG)
    assert "error" not in results.values(), results
    return results


def test_basic_flow_and_rerun_idempotent(catalog):
    spec = make_staging(
        [(1, "a@x", "c", 10), (1, "b@x", "u", 20), (2, "c@x", "c", 30)]
    )
    run(catalog, spec)
    assert scd1_rows(spec) == [(1, "b@x", 0), (2, "c@x", 0)]
    v = scd2_rows(spec)
    assert len(v) == 3
    # scenario 1: rerun of the same range (watermark reset -1) is idempotent
    scd_watermark.write(catalog, (CFG["scd1_ns"], spec.name), -1)
    scd_watermark.write(catalog, (CFG["scd2_ns"], spec.name), -1)
    run(catalog, spec)
    assert scd1_rows(spec) == [(1, "b@x", 0), (2, "c@x", 0)]
    assert scd2_rows(spec) == v


def test_replay_of_older_event_does_not_overwrite(catalog):
    spec = make_staging([(1, "new@x", "u", 100)])
    run(catalog, spec)
    # replay: an OLDER event arrives again (duplicate delivery of lsn 50)
    insert_events(spec.staging_fqn, [(1, "old@x", "u", 50)])
    scd_watermark.write(catalog, (CFG["scd1_ns"], spec.name), -1)
    run(catalog, spec)
    assert scd1_rows(spec) == [(1, "new@x", 0)]


def test_insert_update_delete_chain(catalog):
    spec = make_staging(
        [(1, "a@x", "c", 10), (1, "b@x", "u", 20), (1, "b@x", "d", 30)]
    )
    run(catalog, spec)
    assert scd1_rows(spec) == [(1, "b@x", 1)]  # soft deleted
    v = scd2_rows(spec)
    assert len(v) == 3
    active = [r for r in v if r[3] == 1]
    assert len(active) == 1 and active[0][2] == 1  # active version is the delete


def test_exactly_one_active_and_no_overlaps(catalog):
    spec = make_staging(
        [(1, "a@x", "c", 10), (1, "b@x", "u", 20), (1, "c@x", "u", 30),
         (2, "z@x", "c", 15)]
    )
    run(catalog, spec)
    multi = scd_trino.fetch(
        f"SELECT id FROM {CFG['scd2_ns']}.{spec.name} "
        "WHERE is_active_flg = 1 GROUP BY id HAVING count(*) <> 1"
    )
    assert multi == []
    overlaps = scd_trino.fetch(
        f"SELECT count(*) FROM (SELECT effective_from_dttm, "
        f"LAG(effective_to_dttm) OVER (PARTITION BY id ORDER BY effective_from_lsn) prev_to "
        f"FROM {CFG['scd2_ns']}.{spec.name}) WHERE prev_to > effective_from_dttm"
    )
    assert overlaps[0][0] == 0


def test_incremental_batch_closes_previous_version(catalog):
    spec = make_staging([(1, "a@x", "c", 10)])
    catalog_ = catalog
    run(catalog_, spec)
    insert_events(spec.staging_fqn, [(1, "b@x", "u", 20)])
    run(catalog_, spec)  # watermark path: only lsn 20 is new
    v = scd2_rows(spec)
    assert len(v) == 2
    assert v[0][3] == 0 and v[1][3] == 1  # first closed, second active
    assert scd1_rows(spec) == [(1, "b@x", 0)]


def test_at_least_once_duplicate_events_collapse(catalog):
    spec = make_staging(
        [(1, "a@x", "c", 10), (1, "a@x", "c", 10)]  # duplicated delivery
    )
    run(catalog, spec)
    assert scd1_rows(spec) == [(1, "a@x", 0)]
    assert len(scd2_rows(spec)) == 1


def test_schema_change_new_column_reaches_targets(catalog):
    spec = make_staging([(1, "a@x", "c", 10)])
    run(catalog, spec)
    scd_trino.execute(
        f"ALTER TABLE {spec.staging_fqn} ADD COLUMN tier VARCHAR"
    )
    scd_trino.execute(
        f"INSERT INTO {spec.staging_fqn} VALUES "
        f"(2, 'n@x', 'c', 'false', 20, TIMESTAMP '2026-01-01 00:00:20 UTC', 'gold')"
    )
    spec2 = scd_registry.TableSpec(
        name=spec.name, staging_fqn=spec.staging_fqn,
        pk=["id"], biz_cols=["id", "email", "tier"],
    )
    run(catalog, spec2)
    cols = [r[0] for r in scd_trino.fetch(
        f"SHOW COLUMNS FROM {CFG['scd1_ns']}.{spec.name}"
    )]
    assert "tier" in cols
    row = scd_trino.fetch(
        f"SELECT tier FROM {CFG['scd1_ns']}.{spec.name} WHERE id = 1"
    )
    assert row == [(None,)]  # historical row shows NULL


def test_null_keys_gate_blocks(catalog):
    spec = make_staging([(1, "a@x", "c", 10)])
    scd_trino.execute(
        f"INSERT INTO {spec.staging_fqn} VALUES "
        f"(NULL, 'bad@x', 'c', 'false', 20, TIMESTAMP '2026-01-01 00:00:20 UTC')"
    )
    results = scd_runner.run_table(catalog, spec, CFG)
    assert results == {"scd1": "gate_failed", "scd2": "gate_failed"}
