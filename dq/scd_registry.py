"""Table discovery: staging namespace -> TableSpec (PK from identifier fields)."""
import os
from dataclasses import dataclass, field

import yaml

SKIP_MARKERS = ("offset", "history")


@dataclass
class TableSpec:
    name: str
    staging_fqn: str
    pk: list = field(default_factory=list)
    biz_cols: list = field(default_factory=list)


def load_overrides(path: str) -> dict:
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        return yaml.safe_load(f) or {}


def discover(catalog, staging_ns: str, overrides: dict) -> list:
    table_overrides = (overrides or {}).get("tables", {})
    specs = []
    for ident in sorted(catalog.list_tables(staging_ns)):
        name = ident[-1]
        if any(m in name for m in SKIP_MARKERS):
            continue
        ov = table_overrides.get(name, {})
        if ov.get("skip"):
            continue
        schema = catalog.load_table(ident).schema()
        pk = ov.get("pk") or sorted(schema.identifier_field_names())
        if not pk:
            continue  # no PK, no override -> cannot merge safely
        biz = [c for c in schema.column_names if not c.startswith("__")]
        specs.append(
            TableSpec(
                name=name,
                staging_fqn=f"{staging_ns}.{name}",
                pk=list(pk),
                biz_cols=biz,
            )
        )
    return specs
