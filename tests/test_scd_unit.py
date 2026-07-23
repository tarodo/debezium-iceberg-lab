import pyarrow  # noqa: F401  (env sanity)
import pytest

import scd_registry
import scd_watermark


class FakeSchema:
    def __init__(self, names, identifiers):
        self._names = names
        self._identifiers = identifiers

    @property
    def column_names(self):
        return self._names

    def identifier_field_names(self):
        return set(self._identifiers)


class FakeTable:
    def __init__(self, names, identifiers):
        self._schema = FakeSchema(names, identifiers)

    def schema(self):
        return self._schema


class FakeCatalog:
    def __init__(self, tables):
        self._tables = tables

    def list_tables(self, ns):
        return [(ns, name) for name in self._tables]

    def load_table(self, ident):
        return self._tables[ident[-1]]


def make_catalog():
    return FakeCatalog(
        {
            "dbz_inventory_customers": FakeTable(
                ["id", "email", "__op", "__lsn", "__deleted"], ["id"]
            ),
            "debezium_offsets": FakeTable(["id", "offset_data"], []),
            "dbz_inventory_orders": FakeTable(
                ["id", "purchaser", "__op", "__lsn"], []
            ),
        }
    )


def test_discover_builds_spec_with_pk_and_biz_cols():
    specs = scd_registry.discover(make_catalog(), "staging", {})
    by_name = {s.name: s for s in specs}
    spec = by_name["dbz_inventory_customers"]
    assert spec.pk == ["id"]
    assert spec.biz_cols == ["id", "email"]
    assert spec.staging_fqn == "staging.dbz_inventory_customers"


def test_discover_skips_offset_tables():
    names = {s.name for s in scd_registry.discover(make_catalog(), "staging", {})}
    assert "debezium_offsets" not in names


def test_discover_skips_tables_without_pk_and_without_override():
    names = {s.name for s in scd_registry.discover(make_catalog(), "staging", {})}
    assert "dbz_inventory_orders" not in names


def test_override_provides_pk_and_skip():
    overrides = {
        "tables": {
            "dbz_inventory_orders": {"pk": ["id"]},
            "dbz_inventory_customers": {"skip": True},
        }
    }
    specs = scd_registry.discover(make_catalog(), "staging", overrides)
    names = {s.name for s in specs}
    assert "dbz_inventory_orders" in names
    assert "dbz_inventory_customers" not in names


def test_load_overrides_missing_file_is_empty(tmp_path):
    assert scd_registry.load_overrides(str(tmp_path / "nope.yaml")) == {}


def test_effective_none_uses_data():
    assert scd_watermark.effective(None, 500) == 500


def test_effective_reset_wins():
    assert scd_watermark.effective(-1, 500) == -1


def test_effective_stale_property_is_corrected_by_data():
    assert scd_watermark.effective(100, 500) == 500


def test_effective_normal_property():
    assert scd_watermark.effective(500, 500) == 500
    assert scd_watermark.effective(700, 500) == 700


import scd_registry as _reg
import scd_render


def _spec():
    return _reg.TableSpec(
        name="t",
        staging_fqn="staging.t",
        pk=["id"],
        biz_cols=["id", "email"],
    )


def test_scd1_sql_has_dedup_and_replay_guard():
    sql = scd_render.render_scd1(_spec(), "scd1.t", 100, "run-1")
    assert "ROW_NUMBER() OVER (PARTITION BY id ORDER BY __lsn DESC)" in sql
    assert "__lsn > 100" in sql
    assert "s.src_lsn >= t.src_lsn" in sql
    assert "MERGE INTO scd1.t" in sql
    assert "UPDATE SET" in sql and "INSERT" in sql


def test_scd2_sql_is_monotonic_and_keyed_by_from_lsn():
    sql = scd_render.render_scd2(_spec(), "scd2.t", 100, "run-1")
    assert "t.effective_from_lsn = s.effective_from_lsn" in sql
    assert "LEAST(t.effective_to_dttm, s.effective_to_dttm)" in sql
    assert "row_kind" in sql
    assert "9999-12-31" in sql


def test_scd1_composite_pk_on_clause():
    spec = _reg.TableSpec(
        name="t2", staging_fqn="staging.t2", pk=["a", "b"], biz_cols=["a", "b", "v"]
    )
    sql = scd_render.render_scd1(spec, "scd1.t2", -1, "run-1")
    assert "t.a = s.a AND t.b = s.b" in sql
    assert "PARTITION BY a, b" in sql


import scd_schema_sync


def test_type_mapping():
    m = scd_schema_sync.iceberg_to_trino_type
    assert m("long") == "BIGINT"
    assert m("string") == "VARCHAR"
    assert m("timestamptz") == "TIMESTAMP(6) WITH TIME ZONE"
    assert m("decimal(10, 2)") == "DECIMAL(10, 2)"
    assert m("uuid") == "VARCHAR"


def test_scd1_ddl_contains_tech_columns():
    ddl = scd_schema_sync.create_table_sql(
        "scd1.t", [("id", "long"), ("email", "string")], "scd1"
    )
    assert "CREATE TABLE IF NOT EXISTS scd1.t" in ddl
    assert "id BIGINT" in ddl and "email VARCHAR" in ddl
    assert "deleted_flg INTEGER" in ddl and "src_lsn BIGINT" in ddl


def test_scd2_ddl_contains_interval_columns():
    ddl = scd_schema_sync.create_table_sql("scd2.t", [("id", "long")], "scd2")
    assert "effective_from_dttm TIMESTAMP(6) WITH TIME ZONE" in ddl
    assert "effective_from_lsn BIGINT" in ddl and "is_active_flg INTEGER" in ddl
