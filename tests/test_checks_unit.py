import pyarrow as pa

import checks


def test_rowcount_within_tolerance():
    res = checks.rowcount_check(100, 95, tolerance=10)
    assert res.ok
    assert res.diff == 5


def test_rowcount_exceeds_tolerance():
    assert not checks.rowcount_check(100, 50, tolerance=10).ok


def test_live_rows_filters_soft_deletes():
    t = pa.table({"id": [1, 2, 3], "__deleted": ["false", "true", None]})
    assert checks.live_rows(t).num_rows == 2


def test_live_rows_without_column_is_passthrough():
    t = pa.table({"id": [1, 2]})
    assert checks.live_rows(t).num_rows == 2


def test_duplicate_pk_rows():
    t = pa.table({"id": [1, 1, 2, 3, 3, 3]})
    assert checks.duplicate_pk_rows(t) == 3


def test_duplicate_pk_rows_empty_table():
    t = pa.table({"id": pa.array([], type=pa.int64())})
    assert checks.duplicate_pk_rows(t) == 0


def test_duplicate_pk_rows_missing_column():
    """A table whose PK is not `id` must not blow up the whole check cycle."""
    assert checks.duplicate_pk_rows(pa.table({"product_id": [1, 1]}), pk="id") == 0


def test_key_diff_catches_a_row_missing_from_the_lake():
    # id=2 exists in the source and not in the lake, and it is not in the tail:
    # exactly the delete-then-reinsert loss measured in notebook 05
    res = checks.key_diff([1, 2, 3], pa.table({"id": [1, 3]}))
    assert res.missing == 1
    assert not res.ok


def test_key_diff_ignores_the_unreplicated_tail():
    """Rows the sink has not committed yet are lag, not divergence."""
    res = checks.key_diff([1, 2, 3, 4, 5], pa.table({"id": [1, 2, 3]}))
    assert res.missing == 0
    assert res.ok


def test_key_diff_reports_extra_keys_without_failing():
    """A key deleted in the source but still live in the lake is ordinary lag."""
    res = checks.key_diff([1, 2], pa.table({"id": [1, 2, 3]}))
    assert res.extra == 1
    assert res.ok


def test_key_diff_empty_lake_is_not_a_failure():
    res = checks.key_diff([1, 2], pa.table({"id": pa.array([], type=pa.int64())}))
    assert res.ok


def test_null_rate():
    t = pa.table({"email": ["a", None, "b", None]})
    assert checks.null_rate(t, "email") == 0.5


def test_null_rate_missing_column():
    assert checks.null_rate(pa.table({"id": [1]}), "email") == 0.0


def test_freshness_seconds():
    assert checks.freshness_seconds(1_000, 61_000) == 60.0
