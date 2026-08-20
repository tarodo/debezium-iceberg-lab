"""Pure-function tests for the two-checkpoint comparison.

Measurement 5 turns on one sentence: does the position OLake committed inside
the Iceberg transaction agree with the position it wrote to state.json. Getting
that comparison wrong in either direction invents or hides the window the whole
measurement exists to find, so the comparison is a pure function with tests.
"""
import olake_state as os_


def test_lsn_to_int_is_the_postgres_encoding():
    assert os_.lsn_to_int("0/0") == 0
    assert os_.lsn_to_int("0/1A2B3C4D") == 0x1A2B3C4D
    assert os_.lsn_to_int("1/0") == 1 << 32
    assert os_.lsn_to_int("FF/FFFFFFFF") == (0xFF << 32) | 0xFFFFFFFF


def test_lsn_to_int_of_nonsense_is_none():
    assert os_.lsn_to_int("") is None
    assert os_.lsn_to_int(None) is None
    assert os_.lsn_to_int("not-an-lsn") is None
    assert os_.lsn_to_int("0/") is None


def test_lsn_ordering_survives_the_slash():
    # 0/FFFFFFFF is *behind* 1/00000001 — string comparison says the opposite
    assert os_.lsn_to_int("0/FFFFFFFF") < os_.lsn_to_int("1/00000001")


def test_find_lsns_walks_nested_state():
    payload = {"threads": {"a": {"lsn": "0/1000"}, "b": [{"lsn": "0/2000"}]}, "n": 3}
    assert os_.find_lsns(payload) == ["0/1000", "0/2000"]


def test_find_lsns_ignores_strings_that_are_not_lsns():
    assert os_.find_lsns({"note": "0/1000 and more", "v": "1.2/3"}) == []


def test_verdict_agrees_when_every_table_matches_the_file():
    got = os_.verdict({"olake.customers": "0/1000", "olake.orders": "0/1000"}, "0/1000")
    assert got == {"agree": True, "ahead": [], "behind": [], "missing": []}


def test_verdict_names_the_table_committed_past_the_file():
    # the window measurement 5 is for: Iceberg holds a newer position than state.json
    got = os_.verdict({"olake.customers": "0/2000"}, "0/1000")
    assert got["agree"] is False
    assert got["ahead"] == ["olake.customers"]
    assert got["behind"] == []


def test_verdict_names_the_table_behind_the_file():
    got = os_.verdict({"olake.customers": "0/500"}, "0/1000")
    assert got["agree"] is False
    assert got["behind"] == ["olake.customers"]


def test_verdict_counts_a_table_with_no_state_as_missing():
    got = os_.verdict({"olake.customers": None}, "0/1000")
    assert got["agree"] is False
    assert got["missing"] == ["olake.customers"]


def test_verdict_with_no_file_state_is_not_agreement():
    got = os_.verdict({"olake.customers": "0/1000"}, None)
    assert got["agree"] is False
    assert got["ahead"] == ["olake.customers"]
