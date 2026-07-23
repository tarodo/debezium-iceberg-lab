"""Pre-merge gates (raw_load status taxonomy: gate_failed blocks the merge)."""
import scd_trino


def null_keys(staging_fqn: str, pk: list, watermark: int) -> int:
    cond = " OR ".join(f"{c} IS NULL" for c in pk)
    rows = scd_trino.fetch(
        f"SELECT count(*) FROM {staging_fqn} "
        f"WHERE __lsn > {watermark} AND ({cond})"
    )
    return int(rows[0][0])
