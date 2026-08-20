"""Postgres slots and OLake's own cycle boundaries on one clock.

Flink CDC could be asked (`dq/cdc_watch.py` joins its REST API in the same tick
as the slots). OLake cannot: it is a one-shot CLI with no API and no long-lived
process. What it does have is two observable edges, and both come from outside
the tool:

  * `pg_replication_slots.active` is true for exactly as long as a drain holds
    the slot, so a False->True->False run *is* the sync cycle;
  * `state.json` is rewritten at the end of every successful sync, so its mtime
    and LSN say when a cycle was recorded — which is not the same moment the
    Iceberg commit landed, and measurement 5 is about that gap.

Sampling both in the same tick as the slot quantities means the sawtooth and the
run that caused it cannot be mis-joined. `survival_watch.sample` is reused
unchanged: `restart_lsn`, `confirmed_flush_lsn` and `catalog_xmin` stay separate
here for the same reason they do there.

    docker compose run --rm verify python olake_watch.py --dsn ... \\
        watch --minutes 30 --interval 5 --state /mnt/config/state.json --out m.jsonl
    docker compose run --rm verify python olake_watch.py summarize m.jsonl --slot olake_slot
"""
import argparse
import json
import os
import re
import statistics
import sys
import time

import psycopg

import survival_watch as sw

LSN_RE = re.compile(r"^[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}$")


def _find_lsn(obj):
    """First LSN-shaped string anywhere in the parsed state, depth first.

    The state file's shape is OLake's, not ours, and it has changed across
    versions. Matching on the shape of the value rather than on a key path means
    a layout change shows up as a different LSN, not as a silent None."""
    if isinstance(obj, str):
        return obj if LSN_RE.match(obj) else None
    if isinstance(obj, dict):
        for v in obj.values():
            found = _find_lsn(v)
            if found:
                return found
    if isinstance(obj, list):
        for v in obj:
            found = _find_lsn(v)
            if found:
                return found
    return None


def read_state(path: str) -> dict:
    """OLake's state file: its LSN, when it was last written, how large it is.

    A missing file is not an error here — between `clear-destination` and the
    next sync there is legitimately no state, and measurement 5 deletes it on
    purpose."""
    try:
        raw = open(path, "rb").read()
        return {
            "lsn": _find_lsn(json.loads(raw.decode())),
            "mtime": os.path.getmtime(path),
            "bytes": len(raw),
        }
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}", "lsn": None,
                "mtime": None, "bytes": 0}


def sample(conn, state_path: str | None = None) -> dict:
    point = sw.sample(conn)
    if state_path:
        point["olake_state"] = read_state(state_path)
    return point


def slot_points(points, slot: str):
    """The named slot's series, ticks without it dropped.

    Dropped rather than filled: a tick where the slot does not exist is a
    different fact from a tick where it exists and is idle, and measurement 3
    turns on exactly that difference."""
    out = []
    for p in points:
        for s in p.get("slots") or []:
            if s.get("slot_name") != slot:
                continue
            out.append({
                "at": float(p["at"]),
                "active": bool(s.get("active")),
                "xmin_age": s.get("catalog_xmin_age"),
                "flush_lag": s.get("flush_lag_bytes"),
                "restart_lag": s.get("restart_lag_bytes"),
            })
    return out


def cycles(points, slot: str):
    """Sync cycles, from the slot's active edges.

    A run still open when the series ends keeps `end` and `seconds` as None
    rather than being closed at the last tick — a truncated cycle reported as a
    short one is how a duty-cycle number becomes a lie."""
    out = []
    open_at = None
    prev_active = False
    for i, p in enumerate(slot_points(points, slot)):
        if p["active"] and (i == 0 or not prev_active):
            open_at = p["at"]
        elif not p["active"] and prev_active and open_at is not None:
            out.append({"start": open_at, "end": p["at"], "seconds": p["at"] - open_at})
            open_at = None
        prev_active = p["active"]
    if open_at is not None:
        out.append({"start": open_at, "end": None, "seconds": None})
    return out


def duty_cycle(points, slot: str):
    """Fraction of ticks the slot was held. None when there are no ticks.

    Tick-counting, not time-integration: the watcher samples on a fixed
    interval, so the two agree, and tick-counting says plainly what it is."""
    series = slot_points(points, slot)
    if not series:
        return None
    return sum(1 for p in series if p["active"]) / len(series)


def sawtooth(points, slot: str) -> dict:
    """Peak, trough and the rate on the rising edge of `catalog_xmin` age.

    The rate is the median of the positive per-tick slopes. Falling edges are
    the acknowledgement and belong to a different question; averaging them in
    would report a horizon that is barely moving on a stand where it climbs at
    the generator's full transaction rate between runs."""
    series = [p for p in slot_points(points, slot) if p["xmin_age"] is not None]
    if not series:
        return {"peak": None, "trough": None, "rising_rate": None}
    ages = [p["xmin_age"] for p in series]
    slopes = []
    for a, b in zip(series, series[1:]):
        dt = b["at"] - a["at"]
        if dt > 0 and b["xmin_age"] >= a["xmin_age"]:
            slopes.append((b["xmin_age"] - a["xmin_age"]) / dt)
    return {
        "peak": max(ages),
        "trough": min(ages),
        "rising_rate": round(statistics.median(slopes), 4) if slopes else None,
    }


def format_point(point: dict, slot: str) -> str:
    """The named slot's line, labelled by name — never the instance-wide worst
    slot `survival_watch.format_point` picks by `catalog_xmin_age`.

    This stand carries a second, unrelated slot (lab 1's `debezium`), and
    whenever its age happens to exceed the named slot's, `worst_slot()` would
    print its numbers under a line a reader takes for the named slot's. That is
    exactly the aggregation-across-slots this module's other functions refuse
    to do, so the live line must not do it either."""
    s = next((x for x in point.get("slots") or [] if x.get("slot_name") == slot), None)
    rel = sw.max_catalog_relfrozen_age(point)
    wal_mb = (point.get("pg_wal_bytes") or 0) / 1024 / 1024
    if s is None:
        slot_part = f"{slot} absent"
    else:
        slot_part = (f"{slot} active={'t' if s.get('active') else 'f'} "
                     f"restart={(s.get('restart_lag_bytes') or 0)/1024/1024:.1f}MB "
                     f"flush={(s.get('flush_lag_bytes') or 0)/1024/1024:.1f}MB "
                     f"xmin_age={s.get('catalog_xmin_age')} "
                     f"wal_status={s.get('wal_status')}")
    vac = len(point.get("vacuum_in_progress") or [])
    base = (f"{time.strftime('%H:%M:%S', time.localtime(point['at']))}  "
            f"{slot_part}  pg_wal={wal_mb:.0f}MB  catalog_relfrozen={rel}  vac_running={vac}")
    st = point.get("olake_state") or {}
    if not st:
        return base
    if st.get("error"):
        return f"{base}  state=absent"
    age = time.time() - st["mtime"] if st.get("mtime") else None
    return f"{base}  state_lsn={st.get('lsn')} state_age={age:.0f}s" if age is not None else base


def cmd_watch(args):
    deadline = time.time() + args.minutes * 60
    fh = open(args.out, "a") if args.out else None
    try:
        while True:
            try:
                with psycopg.connect(args.dsn, connect_timeout=5) as conn:
                    p = sample(conn, args.state)
                line = format_point(p, args.slot)
            except Exception as exc:
                p = {"at": time.time(), "error": f"{type(exc).__name__}: {exc}"}
                line = f"{time.strftime('%H:%M:%S')}  UNREACHABLE  {type(exc).__name__}: {str(exc)[:120]}"
            print(line, flush=True)
            if fh:
                fh.write(json.dumps(p, default=str) + "\n")
                fh.flush()
            if time.time() >= deadline:
                break
            time.sleep(args.interval)
    finally:
        if fh:
            fh.close()


def _load(path):
    points = []
    for line in open(path):
        line = line.strip()
        if not line:
            continue
        p = json.loads(line)
        if "error" in p and "slots" not in p:
            continue
        for s in p.get("slots") or []:
            for k in ("catalog_xmin_age", "flush_lag_bytes", "restart_lag_bytes"):
                if isinstance(s.get(k), str):
                    s[k] = int(float(s[k]))
        points.append(p)
    return points


def cmd_summarize(args):
    points = _load(args.file)
    runs = cycles(points, args.slot)
    duty = duty_cycle(points, args.slot)
    saw = sawtooth(points, args.slot)
    closed = [c["seconds"] for c in runs if c["seconds"] is not None]
    print(f"file            {args.file}")
    print(f"slot            {args.slot}")
    print(f"ticks           {len(slot_points(points, args.slot))} of {len(points)}")
    print(f"cycles          {len(runs)} ({len(closed)} closed)")
    if closed:
        print(f"cycle seconds   min {min(closed):.0f}  median {statistics.median(closed):.0f}  max {max(closed):.0f}")
    print(f"duty cycle      {duty:.3f}" if duty is not None else "duty cycle      n/a")
    print(f"xmin age        peak {saw['peak']}  trough {saw['trough']}  rising {saw['rising_rate']}/s")
    for c in runs:
        end = time.strftime("%H:%M:%S", time.localtime(c["end"])) if c["end"] else "open"
        secs = f"{c['seconds']:.0f}s" if c["seconds"] is not None else "-"
        print(f"  cycle {time.strftime('%H:%M:%S', time.localtime(c['start']))} -> {end}  {secs}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dsn", default=os.environ.get("SURVIVAL_PG_DSN") or os.environ.get("DQ_PG_DSN"))
    sub = ap.add_subparsers(dest="cmd", required=True)

    w = sub.add_parser("watch", help="time series to stdout and optionally a JSONL file")
    w.add_argument("--minutes", type=float, default=30)
    w.add_argument("--interval", type=float, default=5)
    w.add_argument("--state", default=None, help="path to OLake's state.json")
    w.add_argument("--slot", default="olake_slot", help="which slot the printed line reports")
    w.add_argument("--out")
    w.set_defaults(func=cmd_watch)

    s = sub.add_parser("summarize", help="cycles, duty cycle and the sawtooth from a JSONL file")
    s.add_argument("file")
    s.add_argument("--slot", default="olake_slot")
    s.set_defaults(func=cmd_summarize)

    args = ap.parse_args()
    sys.exit(args.func(args) or 0)


if __name__ == "__main__":
    main()
