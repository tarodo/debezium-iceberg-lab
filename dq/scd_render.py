"""Render the two SCD templates for a TableSpec."""
from jinja2 import Environment, FileSystemLoader, StrictUndefined

_env = Environment(
    loader=FileSystemLoader("templates"),
    undefined=StrictUndefined,
    trim_blocks=False,
    lstrip_blocks=False,
)


def _ctx(spec, target_fqn: str, watermark: int, load_id: str) -> dict:
    return {
        "staging": spec.staging_fqn,
        "target": target_fqn,
        "pk": spec.pk,
        "biz_cols": spec.biz_cols,
        "nonpk_cols": [c for c in spec.biz_cols if c not in spec.pk],
        "watermark": watermark,
        "load_id": load_id,
    }


def render_scd1(spec, target_fqn: str, watermark: int, load_id: str) -> str:
    return _env.get_template("scd1.sql.j2").render(
        **_ctx(spec, target_fqn, watermark, load_id)
    )


def render_scd2(spec, target_fqn: str, watermark: int, load_id: str) -> str:
    return _env.get_template("scd2.sql.j2").render(
        **_ctx(spec, target_fqn, watermark, load_id)
    )
