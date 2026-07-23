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
