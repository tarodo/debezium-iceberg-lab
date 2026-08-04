"""Pure DQ check functions over pyarrow tables (SQL via DuckDB)."""
from dataclasses import dataclass

import duckdb
import pyarrow as pa


@dataclass
class RowcountResult:
    source: int
    target: int
    diff: int
    ok: bool


def rowcount_check(source_count: int, target_count: int, tolerance: int) -> RowcountResult:
    diff = abs(source_count - target_count)
    return RowcountResult(source_count, target_count, diff, diff <= tolerance)


@dataclass
class KeyDiffResult:
    missing: int  # live in the source, absent from the lake
    extra: int  # live in the lake, absent from the source
    ok: bool


def _fetch(table: pa.Table, sql: str, arrow: bool = False):
    """Run SQL over a pyarrow table and always close the connection."""
    con = duckdb.connect()
    try:
        con.register("t", table)
        result = con.execute(sql)
        return result.arrow().read_all() if arrow else result.fetchone()
    finally:
        con.close()


def live_rows(table: pa.Table) -> pa.Table:
    if "__deleted" not in table.column_names:
        return table
    return _fetch(
        table,
        "SELECT * FROM t WHERE COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'",
        arrow=True,
    )


def duplicate_pk_rows(table: pa.Table, pk: str = "id") -> int:
    if table.num_rows == 0 or pk not in table.column_names:
        return 0
    value = _fetch(
        table,
        f'SELECT COALESCE(SUM(c - 1), 0) FROM '
        f'(SELECT COUNT(*) AS c FROM t GROUP BY "{pk}" HAVING COUNT(*) > 1)',
    )[0]
    return int(value or 0)


def key_diff(source_keys, table: pa.Table, pk: str = "id") -> KeyDiffResult:
    """Compare key sets, not counts.

    A row that vanishes from the lake while alive in the source (see
    docs/notes/2026-08-04-tx-dedup.md) moves `dq_rowcount_diff` by one, which
    hides inside its tolerance. Comparing keys catches it exactly.

    Keys above the highest key the lake has seen are excluded: those are rows
    the sink has simply not committed yet, and counting them would make the
    check fire on ordinary batching lag instead of on real divergence."""
    if pk not in table.column_names:
        return KeyDiffResult(0, 0, True)
    lake_keys = {k for k in table.column(pk).to_pylist() if k is not None}
    source_keys = {k for k in source_keys if k is not None}
    if not lake_keys:
        return KeyDiffResult(0, 0, True)
    horizon = max(lake_keys)
    missing = {k for k in source_keys if k <= horizon} - lake_keys
    extra = lake_keys - source_keys
    return KeyDiffResult(len(missing), len(extra), not missing)


def null_rate(table: pa.Table, column: str) -> float:
    if table.num_rows == 0 or column not in table.column_names:
        return 0.0
    return float(
        _fetch(
            table,
            f'SELECT COUNT(*) FILTER (WHERE "{column}" IS NULL) '
            f"/ CAST(COUNT(*) AS DOUBLE) FROM t",
        )[0]
    )


def freshness_seconds(last_snapshot_ts_ms: float, now_ms: float) -> float:
    return max(0.0, (now_ms - last_snapshot_ts_ms) / 1000.0)
