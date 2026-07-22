"""Iceberg maintenance for the stand: trim snapshot history + metadata props.

Что делает:
1. expire_snapshots: удаляет снапшоты старше MAINT_MAX_AGE_HOURS, всегда
   оставляя минимум MAINT_RETAIN_LAST последних (текущий снапшот и refs
   pyiceberg защищает сам).
2. Идемпотентно включает авто-подрезание старых metadata.json
   (write.metadata.delete-after-commit).

Что НЕ делает: физический bin-pack мелких parquet и дедупликацию строк —
PyIceberg этого не умеет; в проде это оффлайн-джоб Trino/Spark.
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
    """Возраст > MAX_AGE_HOURS, но RETAIN_LAST последних не трогаем никогда."""
    age_cutoff = datetime.now(timezone.utc) - timedelta(hours=MAX_AGE_HOURS)
    ts_sorted = sorted((s.timestamp_ms for s in table.metadata.snapshots), reverse=True)
    if len(ts_sorted) <= RETAIN_LAST:
        return datetime.fromtimestamp(0, tz=timezone.utc)
    keep_cutoff = datetime.fromtimestamp(ts_sorted[RETAIN_LAST - 1] / 1000, tz=timezone.utc)
    return min(age_cutoff, keep_cutoff)


def main():
    catalog = make_catalog()
    namespace = os.environ.get("DQ_ICEBERG_NAMESPACE", "cdc")
    for ident in sorted(catalog.list_tables(namespace)):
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
        except Exception as exc:  # sink коммитит параллельно: конфликт не фатален
            print(f"{name}: skipped ({exc})")


if __name__ == "__main__":
    main()
