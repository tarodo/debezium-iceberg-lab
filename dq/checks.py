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


def _query(table: pa.Table, sql: str):
    con = duckdb.connect()
    con.register("t", table)
    return con.execute(sql)


def live_rows(table: pa.Table) -> pa.Table:
    if "__deleted" not in table.column_names:
        return table
    return _query(
        table,
        "SELECT * FROM t WHERE COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'",
    ).arrow().read_all()


def duplicate_pk_rows(table: pa.Table, pk: str = "id") -> int:
    if table.num_rows == 0:
        return 0
    value = _query(
        table,
        f'SELECT COALESCE(SUM(c - 1), 0) FROM '
        f'(SELECT COUNT(*) AS c FROM t GROUP BY "{pk}" HAVING COUNT(*) > 1)',
    ).fetchone()[0]
    return int(value or 0)


def null_rate(table: pa.Table, column: str) -> float:
    if table.num_rows == 0 or column not in table.column_names:
        return 0.0
    return float(
        _query(
            table,
            f'SELECT COUNT(*) FILTER (WHERE "{column}" IS NULL) '
            f"/ CAST(COUNT(*) AS DOUBLE) FROM t",
        ).fetchone()[0]
    )


def freshness_seconds(last_snapshot_ts_ms: float, now_ms: float) -> float:
    return max(0.0, (now_ms - last_snapshot_ts_ms) / 1000.0)
