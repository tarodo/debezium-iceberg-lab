"""Watermarks: Iceberg table property as a cache, data as the truth.

Property `scd.watermark_lsn` on each target. Written AFTER the merge commit
(non-atomic) -> treated as cache; `effective()` reconciles it with the exact
data-derived value. -1 is the explicit reprocess-all reset (spec section 5).
"""
import scd_trino

PROP = "scd.watermark_lsn"


def read(catalog, target_ident):
    try:
        tbl = catalog.load_table(target_ident)
    except Exception:
        return None
    raw = tbl.properties.get(PROP)
    return int(raw) if raw is not None else None


def write(catalog, target_ident, lsn: int):
    tbl = catalog.load_table(target_ident)
    with tbl.transaction() as tx:
        tx.set_properties(**{PROP: str(lsn)})


def fallback(target_fqn: str, lsn_col: str) -> int:
    rows = scd_trino.fetch(f"SELECT COALESCE(MAX({lsn_col}), -1) FROM {target_fqn}")
    return int(rows[0][0])


def effective(prop, data_max: int) -> int:
    if prop is not None and prop == -1:
        return -1
    if prop is None:
        return data_max
    return max(prop, data_max)
