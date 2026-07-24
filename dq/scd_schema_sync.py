"""Target DDL: create-if-absent and append-only column sync (spec section 3)."""
import re

import scd_trino

SCD1_TECH = [
    ("deleted_flg", "INTEGER"),
    ("src_lsn", "BIGINT"),
    ("src_dttm", "TIMESTAMP(6) WITH TIME ZONE"),
    ("processed_dttm", "TIMESTAMP(6) WITH TIME ZONE"),
    ("load_id", "VARCHAR"),
]
SCD2_TECH = [
    ("deleted_flg", "INTEGER"),
    ("effective_from_dttm", "TIMESTAMP(6) WITH TIME ZONE"),
    ("effective_to_dttm", "TIMESTAMP(6) WITH TIME ZONE"),
    ("effective_from_lsn", "BIGINT"),
    ("is_active_flg", "INTEGER"),
    ("processed_dttm", "TIMESTAMP(6) WITH TIME ZONE"),
    ("load_id", "VARCHAR"),
]
_TECH = {"scd1": SCD1_TECH, "scd2": SCD2_TECH}


def iceberg_to_trino_type(t: str) -> str:
    t = str(t)
    m = re.match(r"decimal\((\d+),\s*(\d+)\)", t)
    if m:
        return f"DECIMAL({m.group(1)}, {m.group(2)})"
    return {
        "long": "BIGINT",
        "int": "INTEGER",
        "string": "VARCHAR",
        "boolean": "BOOLEAN",
        "double": "DOUBLE",
        "float": "REAL",
        "date": "DATE",
        "timestamptz": "TIMESTAMP(6) WITH TIME ZONE",
        "timestamp": "TIMESTAMP(6)",
    }.get(t, "VARCHAR")


def create_table_sql(target_fqn: str, biz_typed: list, kind: str) -> str:
    cols = [f"{name} {iceberg_to_trino_type(t)}" for name, t in biz_typed]
    cols += [f"{name} {sql_type}" for name, sql_type in _TECH[kind]]
    return f"CREATE TABLE IF NOT EXISTS {target_fqn} (\n  " + ",\n  ".join(cols) + "\n)"


def staging_biz_typed(staging_schema) -> list:
    """[(name, iceberg_type_str)] for non-__ columns, schema order."""
    return [
        (f.name, str(f.field_type))
        for f in staging_schema.fields
        if not f.name.startswith("__")
    ]


def ensure_target(spec, staging_schema, target_fqn: str, kind: str) -> None:
    ns = target_fqn.split(".")[0]
    scd_trino.execute(f"CREATE SCHEMA IF NOT EXISTS {ns}")
    biz_typed = staging_biz_typed(staging_schema)
    scd_trino.execute(create_table_sql(target_fqn, biz_typed, kind))
    for name, t in biz_typed:
        scd_trino.execute(
            f"ALTER TABLE {target_fqn} ADD COLUMN IF NOT EXISTS "
            f"{name} {iceberg_to_trino_type(t)}"
        )
