"""Pure-function tests for the source-side watcher.

These cover the two reductions the note quotes: which slot is pinning
catalog_xmin hardest, and the oldest catalog relation's freeze age. Both are the
grain the task exists to measure, and both are easy to get subtly wrong.
"""
import survival_watch as sw


def test_max_catalog_relfrozen_age_picks_the_oldest():
    p = {"relfrozenxid_age": {"pg_class": 100, "pg_attribute": 900, "pg_type": 5}}
    assert sw.max_catalog_relfrozen_age(p) == 900


def test_max_catalog_relfrozen_age_ignores_nulls():
    p = {"relfrozenxid_age": {"pg_class": None, "pg_type": 7}}
    assert sw.max_catalog_relfrozen_age(p) == 7


def test_max_catalog_relfrozen_age_of_nothing_is_none():
    assert sw.max_catalog_relfrozen_age({}) is None
    assert sw.max_catalog_relfrozen_age({"relfrozenxid_age": {}}) is None


def test_worst_slot_is_the_one_pinning_hardest():
    p = {"slots": [
        {"slot_name": "a", "catalog_xmin_age": 10},
        {"slot_name": "b", "catalog_xmin_age": 900},
        {"slot_name": "c", "catalog_xmin_age": 50},
    ]}
    assert sw.worst_slot(p)["slot_name"] == "b"


def test_worst_slot_skips_slots_with_no_catalog_xmin():
    """A physical slot has no catalog_xmin and must not win by being null."""
    p = {"slots": [
        {"slot_name": "physical", "catalog_xmin_age": None},
        {"slot_name": "logical", "catalog_xmin_age": 3},
    ]}
    assert sw.worst_slot(p)["slot_name"] == "logical"


def test_worst_slot_of_no_slots_is_none():
    assert sw.worst_slot({"slots": []}) is None
    assert sw.worst_slot({}) is None


def test_format_point_survives_a_source_with_no_slots():
    p = {"at": 0, "slots": [], "pg_wal_bytes": 1048576, "relfrozenxid_age": {}}
    out = sw.format_point(p)
    assert "slots=0" in out


def test_format_point_reports_the_three_lags_separately():
    """restart_lsn, confirmed_flush_lsn and catalog_xmin pin different things and
    must never be collapsed into one 'slot lag'."""
    p = {"at": 0, "pg_wal_bytes": 0, "relfrozenxid_age": {"pg_class": 42},
         "slots": [{"slot_name": "s", "active": True, "restart_lag_bytes": 2097152,
                    "flush_lag_bytes": 1048576, "catalog_xmin_age": 77,
                    "wal_status": "reserved"}]}
    out = sw.format_point(p)
    assert "restart=2.0MB" in out
    assert "flush=1.0MB" in out
    assert "xmin_age=77" in out
    assert "catalog_relfrozen=42" in out
