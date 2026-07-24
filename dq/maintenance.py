"""Iceberg maintenance for the stand: trim snapshot history + metadata props.

What it does:
1. expire_snapshots: removes snapshots older than MAINT_MAX_AGE_HOURS, always
   keeping at least the last MAINT_RETAIN_LAST (the current snapshot and refs
   are protected by pyiceberg itself).
2. Idempotently enables auto-trimming of old metadata.json files
   (write.metadata.delete-after-commit).

What it does NOT do: physical bin-packing of small parquet files and row-level
deduplication — PyIceberg can't do this; in production that's an offline
Trino/Spark job.
"""
import os
from datetime import datetime, timedelta, timezone

from pyiceberg.catalog import load_catalog

RETAIN_LAST = int(os.environ.get("MAINT_RETAIN_LAST", "20"))
MAX_AGE_HOURS = float(os.environ.get("MAINT_MAX_AGE_HOURS", "2"))
METADATA_PROPS = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "25",
}


def make_catalog():
    return load_catalog(
        "lakekeeper",
        **{
            "type": "rest",
            "uri": os.environ["DQ_ICEBERG_URI"],
            "warehouse": os.environ["DQ_ICEBERG_WAREHOUSE"],
            "s3.endpoint": os.environ["DQ_S3_ENDPOINT"],
            "s3.access-key-id": os.environ["DQ_S3_KEY"],
            "s3.secret-access-key": os.environ["DQ_S3_SECRET"],
            "s3.region": os.environ.get("DQ_S3_REGION", "local-01"),
        },
    )


def cutoff_for(table) -> datetime:
    """Age > MAX_AGE_HOURS, but the last RETAIN_LAST snapshots are never touched."""
    age_cutoff = datetime.now(timezone.utc) - timedelta(hours=MAX_AGE_HOURS)
    ts_sorted = sorted((s.timestamp_ms for s in table.metadata.snapshots), reverse=True)
    if len(ts_sorted) <= RETAIN_LAST:
        return datetime.fromtimestamp(0, tz=timezone.utc)
    keep_cutoff = datetime.fromtimestamp(ts_sorted[RETAIN_LAST - 1] / 1000, tz=timezone.utc)
    return min(age_cutoff, keep_cutoff)


def main():
    catalog = make_catalog()
    namespaces = [
        ns.strip()
        for ns in os.environ.get("MAINT_NAMESPACES", "staging,scd1,scd2,ops").split(",")
        if ns.strip()
    ]
    for namespace in namespaces:
        try:
            idents = sorted(catalog.list_tables(namespace))
        except Exception as exc:  # namespace may not exist (e.g. not yet created)
            print(f"{namespace}: skipped ({exc})")
            continue
        for ident in idents:
            name = ".".join(ident)
            try:
                tbl = catalog.load_table(ident)
                missing = {k: v for k, v in METADATA_PROPS.items() if tbl.properties.get(k) != v}
                if missing:
                    with tbl.transaction() as tx:
                        tx.set_properties(**missing)
                    tbl = catalog.load_table(ident)
                before = len(tbl.metadata.snapshots)
                tbl.maintenance.expire_snapshots().older_than(cutoff_for(tbl)).commit()
                after = len(catalog.load_table(ident).metadata.snapshots)
                print(f"{name}: snapshots {before} -> {after}")
            except Exception as exc:  # sink commits concurrently: a conflict isn't fatal
                print(f"{name}: skipped ({exc})")


if __name__ == "__main__":
    main()
