"""The operation-name normalisation, which measurement 1's headline depends on.

PyIceberg returns an Operation enum whose str() is 'Operation.REPLACE'.
Comparing that against 'replace' fails silently and reports zero rewrite commits
on a table that has them — which is precisely the claim this branch makes, so it
gets a test rather than a comment.
"""
import enum

import delete_files as df


class _Operation(enum.Enum):
    APPEND = "append"
    REPLACE = "replace"
    DELETE = "delete"
    OVERWRITE = "overwrite"


class _Summary:
    def __init__(self, operation):
        self.operation = operation
        self.additional_properties = {}


class _Snapshot:
    def __init__(self, operation):
        self.summary = _Summary(operation)


def test_enum_operation_becomes_bare_lowercase():
    assert df._operation(_Snapshot(_Operation.REPLACE)) == "replace"
    assert df._operation(_Snapshot(_Operation.APPEND)) == "append"


def test_str_of_the_enum_is_not_what_gets_compared():
    """Guards the actual bug: str(Operation.REPLACE) == 'Operation.REPLACE'."""
    assert str(_Operation.REPLACE) != "replace"
    assert df._operation(_Snapshot(_Operation.REPLACE)) == "replace"


def test_plain_string_operation_passes_through():
    assert df._operation(_Snapshot("append")) == "append"


def test_uppercase_string_is_normalised():
    assert df._operation(_Snapshot("REPLACE")) == "replace"
