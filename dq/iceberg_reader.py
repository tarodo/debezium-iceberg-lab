"""Reads of Iceberg data go through DuckDB: PyIceberg (<=0.11) cannot read
tables with equality-delete files, which the upsert sink writes on every
update/delete. PyIceberg remains in use for catalog/metadata operations."""
import os

import duckdb
import pyarrow as pa

_INSTALLED = False


def _fresh_connection() -> duckdb.DuckDBPyConnection:
    """New connection per read: an attached catalog caches table metadata,
    and polling callers must see fresh snapshots."""
    global _INSTALLED
    con = duckdb.connect()
    if not _INSTALLED:
        con.execute("INSTALL iceberg; INSTALL httpfs;")
        _INSTALLED = True
    con.execute("LOAD iceberg; LOAD httpfs;")
    endpoint = os.environ["DQ_S3_ENDPOINT"].split("://", 1)[-1]
    con.execute(
        f"""
        CREATE OR REPLACE SECRET minio_secret (
            TYPE s3, PROVIDER config,
            KEY_ID '{os.environ["DQ_S3_KEY"]}',
            SECRET '{os.environ["DQ_S3_SECRET"]}',
            REGION '{os.environ.get("DQ_S3_REGION", "local-01")}',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path', USE_SSL false
        );
        """
    )
    con.execute(
        f"""
        ATTACH '{os.environ["DQ_ICEBERG_WAREHOUSE"]}' AS lake (
            TYPE iceberg,
            ENDPOINT '{os.environ["DQ_ICEBERG_URI"]}',
            AUTHORIZATION_TYPE 'none',
            ACCESS_DELEGATION_MODE 'none'
        );
        """
    )
    return con


def _one_value(sql: str):
    con = _fresh_connection()
    try:
        return con.execute(sql).fetchone()[0]
    finally:
        con.close()


def scan_table(ident: str) -> pa.Table:
    """Full table read (e.g. 'cdc.dbz_inventory_customers') as pyarrow.
    duckdb 1.5: execute().arrow() returns a RecordBatchReader — read_all() materializes it into a Table before the connection closes."""
    con = _fresh_connection()
    try:
        return con.execute(f"SELECT * FROM lake.{ident}").arrow().read_all()
    finally:
        con.close()


def live_count(ident: str) -> int:
    """Row count excluding soft-deleted rows."""
    return _one_value(
        f"SELECT count(*) FROM lake.{ident} "
        "WHERE COALESCE(CAST(__deleted AS VARCHAR), 'false') <> 'true'"
    )


def count_where(ident: str, predicate: str) -> int:
    return _one_value(f"SELECT count(*) FROM lake.{ident} WHERE {predicate}")
