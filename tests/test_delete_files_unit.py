"""Pure-function tests for the manifest counter. No stand, no catalog.

The instrument these cover is the single source of every delete-file count in
the flink-maintenance and flink-cdc notes, so its classification rules are worth
pinning down before the numbers get quoted anywhere.
"""
import delete_files as df


def _f(content, fmt="PARQUET", records=0, size=0):
    return {
        "content": content,
        "file_format": fmt,
        "record_count": records,
        "file_size_in_bytes": size,
    }


def test_empty_input_is_all_zero():
    c = df.classify_files([])
    assert c.data_files == 0
    assert c.delete_files == 0


def test_splits_the_three_contents():
    c = df.classify_files([
        _f(df.DATA, records=10, size=100),
        _f(df.DATA, records=5, size=50),
        _f(df.EQUALITY_DELETES, records=7, size=70),
        _f(df.POSITION_DELETES, records=3, size=30),
    ])
    assert (c.data_files, c.data_records, c.data_bytes) == (2, 15, 150)
    assert (c.eq_delete_files, c.eq_delete_records, c.eq_delete_bytes) == (1, 7, 70)
    assert (c.pos_delete_files, c.pos_delete_records, c.pos_delete_bytes) == (1, 3, 30)
    assert c.delete_files == 2


def test_puffin_position_delete_counts_as_a_deletion_vector():
    """A V3 deletion vector is a position delete in a Puffin blob; nothing else
    in the manifest distinguishes it."""
    c = df.classify_files([_f(df.POSITION_DELETES, fmt="PUFFIN", records=4, size=40)])
    assert c.deletion_vectors == 1
    assert c.dv_records == 4
    assert c.pos_delete_files == 0


def test_deletion_vectors_are_not_folded_into_position_deletes():
    """A conversion run must be able to show the move, not a total that hides it."""
    c = df.classify_files([
        _f(df.POSITION_DELETES, fmt="PUFFIN"),
        _f(df.POSITION_DELETES, fmt="PARQUET"),
    ])
    assert (c.deletion_vectors, c.pos_delete_files) == (1, 1)
    assert c.delete_files == 2


def test_file_format_case_is_ignored():
    c = df.classify_files([_f(df.POSITION_DELETES, fmt="puffin")])
    assert c.deletion_vectors == 1


def test_missing_and_null_fields_do_not_blow_up():
    """Manifest entries can carry nulls for size and record count."""
    c = df.classify_files([
        {"content": df.DATA},
        {"content": df.EQUALITY_DELETES, "record_count": None,
         "file_size_in_bytes": None, "file_format": None},
    ])
    assert c.data_files == 1
    assert c.eq_delete_files == 1
    assert c.eq_delete_records == 0


def test_unknown_content_is_ignored_rather_than_miscounted():
    c = df.classify_files([_f(99)])
    assert c.data_files == 0
    assert c.delete_files == 0


def test_as_dict_carries_the_derived_total():
    d = df.classify_files([_f(df.EQUALITY_DELETES)]).as_dict()
    assert d["delete_files"] == 1
    assert d["eq_delete_files"] == 1


def test_diff_counts_reports_signed_deltas():
    before = {"data_files": 200, "eq_delete_files": 199, "table": "x"}
    after = {"data_files": 3, "eq_delete_files": 0, "table": "x"}
    d = df.diff_counts(before, after)
    assert d["data_files"] == -197
    assert d["eq_delete_files"] == -199
    assert "table" not in d  # non-numeric fields are skipped


def test_summary_counts_of_a_table_without_snapshots():
    assert df.summary_counts(None) == {k: None for k in df.SUMMARY_KEYS}
