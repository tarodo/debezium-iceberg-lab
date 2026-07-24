"""Generic metadata-driven SCD runner: staging log -> scd1 + scd2 via Trino."""
import os
import sys
import time
import traceback
import uuid

from prometheus_client import Counter, Gauge, start_http_server
from pyiceberg.catalog import load_catalog

import scd_gates
import scd_registry
import scd_render
import scd_schema_sync
import scd_trino
import scd_watermark
from lineage import LineageEmitter

G_STATUS = Gauge("scd_merge_status", "1 for the latest status", ["table", "target", "status"])
G_ROWS = Gauge("scd_merge_rows", "rows affected by last merge", ["table", "target"])
G_DURATION = Gauge("scd_merge_duration_seconds", "last table duration", ["table"])
G_LAG = Gauge("scd_staging_lag_events", "staging MAX(__lsn) - target watermark", ["table"])
C_CYCLES = Counter("scd_cycles_total", "completed runner cycles")
C_ERRORS = Counter("scd_errors_total", "table-level errors")

STATUSES = ["merged", "empty", "gate_failed", "error"]
OPS_TABLE_DDL = (
    "CREATE TABLE IF NOT EXISTS {ops}.scd_runs ("
    "load_id VARCHAR, table_nm VARCHAR, target VARCHAR, status VARCHAR, "
    "rows_affected BIGINT, watermark_lsn BIGINT, error VARCHAR, "
    "duration_sec DOUBLE, run_dttm TIMESTAMP(6) WITH TIME ZONE)"
)


def make_cfg() -> dict:
    return {
        "staging_ns": os.environ.get("SCD_STAGING_NS", "staging"),
        "scd1_ns": os.environ.get("SCD1_NS", "scd1"),
        "scd2_ns": os.environ.get("SCD2_NS", "scd2"),
        "ops_ns": os.environ.get("OPS_NS", "ops"),
        "overrides_path": os.environ.get("SCD_OVERRIDES", "conf/scd_overrides.yaml"),
        "interval": float(os.environ.get("SCD_INTERVAL_SECONDS", "60")),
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


def _set_status(table: str, target: str, status: str):
    for s in STATUSES:
        G_STATUS.labels(table, target, s).set(int(s == status))


def _ops_row(cfg, load_id, table, target, status, rows, wm, error, duration):
    err = (error or "").replace("'", "")[:500]
    try:
        scd_trino.execute(
            f"INSERT INTO {cfg['ops_ns']}.scd_runs VALUES "
            f"('{load_id}', '{table}', '{target}', '{status}', {rows}, {wm}, "
            f"'{err}', {duration:.3f}, current_timestamp(6))"
        )
    except Exception as exc:  # best-effort by contract (raw_load ADR-0014)
        print(f"ops log write failed: {exc}", flush=True)


def _merge_one(catalog, spec, cfg, load_id, kind, render_fn, ns, lsn_col):
    """One target (scd1 or scd2) for one table. Returns (status, rows, watermark)."""
    target_fqn = f"{ns}.{spec.name}"
    target_ident = (ns, spec.name)
    staging_schema = catalog.load_table(
        (cfg["staging_ns"], spec.name)
    ).schema()
    scd_schema_sync.ensure_target(spec, staging_schema, target_fqn, kind)

    prop = scd_watermark.read(catalog, target_ident)
    data_max = scd_watermark.fallback(target_fqn, lsn_col)
    wm = scd_watermark.effective(prop, data_max)

    if scd_gates.null_keys(spec.staging_fqn, spec.pk, wm) > 0:
        return "gate_failed", 0, wm

    rows = scd_trino.execute(render_fn(spec, target_fqn, wm, load_id))
    if rows == 0:
        return "empty", 0, wm

    new_wm = scd_watermark.fallback(target_fqn, lsn_col)
    scd_watermark.write(catalog, target_ident, new_wm)
    return "merged", rows, new_wm


def run_table(catalog, spec, cfg, load_id=None) -> dict:
    load_id = load_id or str(uuid.uuid4())
    started = time.time()
    results = {}
    plan = [
        ("scd1", scd_render.render_scd1, cfg["scd1_ns"], "src_lsn"),
        ("scd2", scd_render.render_scd2, cfg["scd2_ns"], "effective_from_lsn"),
    ]
    for kind, render_fn, ns, lsn_col in plan:
        try:
            status, rows, wm = _merge_one(
                catalog, spec, cfg, load_id, kind, render_fn, ns, lsn_col
            )
        except Exception as exc:
            C_ERRORS.inc()
            status, rows, wm = "error", 0, -1
            print(f"{spec.name}/{kind} failed: {exc}", flush=True)
            traceback.print_exc()
            _ops_row(cfg, load_id, spec.name, kind, status, rows, wm,
                     str(exc), time.time() - started)
        else:
            _ops_row(cfg, load_id, spec.name, kind, status, rows, wm,
                     None, time.time() - started)
        _set_status(spec.name, kind, status)
        G_ROWS.labels(spec.name, kind).set(rows)
        results[kind] = status

    try:
        lag_rows = scd_trino.fetch(
            f"SELECT COALESCE(MAX(__lsn), -1) FROM {spec.staging_fqn}"
        )
        wm1 = scd_watermark.fallback(f"{cfg['scd1_ns']}.{spec.name}", "src_lsn")
        G_LAG.labels(spec.name).set(max(0, int(lag_rows[0][0]) - wm1))
    except Exception:
        pass
    G_DURATION.labels(spec.name).set(time.time() - started)
    return results


def run_cycle(cfg) -> None:
    catalog = make_catalog()
    scd_trino.execute(f"CREATE SCHEMA IF NOT EXISTS {cfg['ops_ns']}")
    scd_trino.execute(OPS_TABLE_DDL.format(ops=cfg["ops_ns"]))
    overrides = scd_registry.load_overrides(cfg["overrides_path"])
    specs = scd_registry.discover(catalog, cfg["staging_ns"], overrides)
    load_id = str(uuid.uuid4())
    lineage = LineageEmitter(job_name="scd_merge")
    ok = True
    for spec in specs:
        results = run_table(catalog, spec, cfg, load_id)
        ok = ok and all(s in ("merged", "empty") for s in results.values())
    lineage.emit_cycle(
        [s.staging_fqn for s in specs],
        [f"{cfg['scd1_ns']}.{s.name}" for s in specs]
        + [f"{cfg['scd2_ns']}.{s.name}" for s in specs],
        ok,
    )
    C_CYCLES.inc()


def main():
    cfg = make_cfg()
    once = "--once" in sys.argv
    if not once:
        start_http_server(int(os.environ.get("SCD_METRICS_PORT", "8001")))
    while True:
        try:
            run_cycle(cfg)
        except Exception:
            C_ERRORS.inc()
            traceback.print_exc()
        if once:
            return
        time.sleep(cfg["interval"])


if __name__ == "__main__":
    main()
