"""Thin Trino DBAPI wrapper: every DML/DDL must be drained to completion."""
import os

import trino


def _connect():
    return trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user=os.environ.get("TRINO_USER", "scd-runner"),
        catalog=os.environ.get("TRINO_CATALOG", "lakehouse"),
    )


def execute(sql: str) -> int:
    """Run DDL/DML; drain pages so the statement completes; return rowcount."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(sql)
        cur.fetchall()
        return cur.rowcount if cur.rowcount is not None else -1
    finally:
        conn.close()


def fetch(sql: str) -> list:
    """Run a query; return rows as tuples (trino-python-client yields lists)."""
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return [tuple(row) for row in cur.fetchall()]
    finally:
        conn.close()
