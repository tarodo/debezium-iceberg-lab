"""Pure-function tests for the two-checkpoint comparison.

Measurement 5 turns on one sentence: does the position OLake committed inside
the Iceberg transaction agree with the position it wrote to state.json. Getting
that comparison wrong in either direction invents or hides the window the whole
measurement exists to find, so the comparison is a pure function with tests.
"""
import json

import olake_state as os_

# Verbatim from docs/notes/data/2026-08-20-olake/m5-state-after-clean-sync.txt.
# olake_2pc double-encodes: "state" is a JSON *string* holding another JSON
# document, not a nested object. The pre-fix find_lsns returned [] on exactly
# this payload — this is real data that broke the pure function, not a
# simplified stand-in.
REAL_OLAKE_2PC = r"""{"full_refresh_committed_ids":["inventory.customers_min['(0,0)']-max['(4294967295,0)']"],"dedup_inserts":false,"id":"","state":"{\"lsn\":\"1/C80CDB8\"}"}"""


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


def test_find_lsns_sees_through_olakes_double_encoded_state():
    # Fails against the pre-fix find_lsns, which returns [] here: it tests the
    # unparsed "state" string against the LSN regex directly and never tries
    # to parse it as the JSON document it actually is.
    assert os_.find_lsns(json.loads(REAL_OLAKE_2PC)) == ["1/C80CDB8"]


def test_verdict_agrees_on_the_captured_clean_sync():
    # All four tables and state.json held "1/C80CDB8" in the same capture —
    # the healthy case, and the one the pre-fix find_lsns reported as agree:
    # False / all four missing.
    tables = ("customers", "products", "products_on_hand", "orders")
    table_lsns = {f"olake.{t}": "1/C80CDB8" for t in tables}
    got = os_.verdict(table_lsns, "1/C80CDB8")
    assert got == {"agree": True, "ahead": [], "behind": [], "missing": []}


def test_find_lsns_on_json_ish_but_invalid_string_does_not_raise():
    assert os_.find_lsns({"note": "{not valid json"}) == []


def test_find_lsns_bounds_runaway_double_encoding():
    # Each layer re-quotes the last as a JSON string, same shape as OLake's
    # single layer of double-encoding but stacked past FIND_LSNS_MAX_DEPTH.
    # find_lsns must stop rather than recurse without bound.
    payload = "0/1000"
    for _ in range(os_.FIND_LSNS_MAX_DEPTH + 5):
        payload = json.dumps(payload)
    assert os_.find_lsns(payload) == []
