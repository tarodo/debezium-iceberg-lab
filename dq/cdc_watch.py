"""Flink checkpoints and Postgres slots on one clock.

The Flink CDC cell of the source-survival note turns on one correlation: did the
checkpoints keep completing while the lake was down, and did the replication
slots keep moving. Two time series from two processes can be joined afterwards;
one process that samples both in the same tick cannot be mis-joined. So this
wraps `survival_watch.sample` unchanged and adds, per tick, what the Flink REST
API says about the job and its checkpoints.

Every slot quantity stays per slot. Flink CDC holds one slot per source table,
and summing four slots into one number is the mistake the note refuses to make.

    docker compose run --rm verify python cdc_watch.py watch \\
        --dsn postgresql://postgres:postgres@postgres-survival:5432/postgres \\
        --flink http://flink-jobmanager:8081 --minutes 10 --interval 10 --out m1.jsonl
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

import psycopg

import survival_watch as sw

LIVE_STATES = ("RUNNING", "RESTARTING", "CREATED", "INITIALIZING",
               "RECONCILING", "SUSPENDED", "CANCELLING", "FAILING")


def _get(base: str, path: str, timeout: float = 5.0):
    with urllib.request.urlopen(f"{base}{path}", timeout=timeout) as r:
        return json.loads(r.read().decode())


def pick_job(jobs: list):
    """The job this tick is about: a live one if any, else the newest."""
    if not jobs:
        return None
    live = [j for j in jobs if j.get("state") in LIVE_STATES]
    pool = live or jobs
    return max(pool, key=lambda j: j.get("start-time") or 0)


def _cp(c: dict | None):
    if not c:
        return None
    out = {k: c.get(k) for k in ("id", "status", "trigger_timestamp", "latest_ack_timestamp",
                                 "end_to_end_duration", "state_size", "is_savepoint")}
    if "failure_timestamp" in c:
        out["failure_timestamp"] = c.get("failure_timestamp")
        out["failure_message"] = (c.get("failure_message") or "")[:300]
    if "restore_timestamp" in c:
        out["restore_timestamp"] = c.get("restore_timestamp")
    return out


def flink_sample(base: str) -> dict:
    """Job state, checkpoint counts, the latest of each kind, and the newest
    exception, from the REST API. Raises nothing; a JobManager that is gone is
    itself a data point."""
    out = {}
    try:
        ov = _get(base, "/jobs/overview")
        jobs = ov.get("jobs") or []
        out["jobs"] = [{"id": j.get("jid"), "state": j.get("state"),
                        "start_time": j.get("start-time")} for j in jobs]
        job = pick_job(jobs)
        if job is None:
            out["job_id"] = None
            return out
        jid = job["jid"]
        out["job_id"] = jid
        out["job_state"] = job.get("state")

        cp = _get(base, f"/jobs/{jid}/checkpoints")
        out["counts"] = cp.get("counts")
        latest = cp.get("latest") or {}
        out["latest_completed"] = _cp(latest.get("completed"))
        out["latest_failed"] = _cp(latest.get("failed"))
        out["latest_restored"] = _cp(latest.get("restored"))
        out["in_progress"] = [_cp(h) for h in (cp.get("history") or [])
                              if h.get("status") == "IN_PROGRESS"]

        try:
            m = _get(base, f"/jobs/{jid}/metrics?get=numRestarts")
            out["num_restarts"] = int(next((x["value"] for x in m if x.get("id") == "numRestarts"), 0))
        except Exception as exc:  # metric not registered yet
            out["num_restarts_error"] = f"{type(exc).__name__}"

        try:
            ex = _get(base, f"/jobs/{jid}/exceptions?maxExceptions=1")
            entries = ((ex.get("exceptionHistory") or {}).get("entries")) or []
            if entries:
                e = entries[0]
                out["last_exception"] = {
                    "timestamp": e.get("timestamp"),
                    "name": e.get("exceptionName"),
                    "task": e.get("taskName"),
                    "first_line": (e.get("stacktrace") or "").split("\n", 1)[0][:300],
                }
        except Exception as exc:
            out["exception_error"] = f"{type(exc).__name__}"
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    return out


def short_slot(name: str) -> str:
    return name[len("flinkcdc_"):] if name.startswith("flinkcdc_") else name


def _num(v):
    """Postgres numerics arrive as Decimal and are written to JSONL as strings;
    a replayed tick needs them back as numbers."""
    if v is None or isinstance(v, (int, float)):
        return v
    try:
        f = float(v)
        return int(f) if f.is_integer() else f
    except (TypeError, ValueError):
        return None


def _kb(b):
    b = _num(b)
    return "-" if b is None else (f"{b/1024:.0f}k" if b < 1024 * 1024 else f"{b/1024/1024:.1f}M")


def format_tick(t: dict) -> str:
    at = time.strftime("%H:%M:%S", time.gmtime(t["at"]))
    f = t.get("flink") or {}
    if f.get("error"):
        fpart = f"flink=UNREACHABLE"
    elif not f.get("job_id"):
        fpart = "job=none"
    else:
        c = f.get("counts") or {}
        lc = f.get("latest_completed") or {}
        last = ""
        if lc.get("id") is not None:
            lat = time.strftime("%H:%M:%S", time.gmtime((lc.get("latest_ack_timestamp") or 0) / 1000))
            last = f" last=#{lc['id']}@{lat} {(lc.get('end_to_end_duration') or 0)/1000:.1f}s"
        fpart = (f"job={f.get('job_state')} cp ok={c.get('completed')} fail={c.get('failed')} "
                 f"inprog={c.get('in_progress')} restarts={f.get('num_restarts', '?')}{last}")
    p = t.get("pg") or {}
    if p.get("error"):
        ppart = f"pg=UNREACHABLE {p['error'][:60]}"
    else:
        slots = []
        for s in p.get("slots") or []:
            slots.append(f"{short_slot(s['slot_name'])} f={_kb(s.get('flush_lag_bytes'))} "
                         f"x={s.get('catalog_xmin_age')} {'A' if s.get('active') else '-'}")
        wal = (_num(p.get("pg_wal_bytes")) or 0) / 1024 / 1024
        ppart = " | ".join(slots) + f"  wal={wal:.0f}M relfrozen={sw.max_catalog_relfrozen_age(p)}"
    return f"{at}  {fpart}  {ppart}"


def tick(dsn: str, flink: str) -> dict:
    t = {"at": time.time()}
    try:
        with psycopg.connect(dsn, connect_timeout=5) as conn:
            t["pg"] = sw.sample(conn)
    except Exception as exc:
        t["pg"] = {"error": f"{type(exc).__name__}: {exc}"}
    t["flink"] = flink_sample(flink)
    return t


def cmd_sample(args):
    t = tick(args.dsn, args.flink)
    print(json.dumps(t, indent=2, default=str) if args.json else format_tick(t))


# ------------------------------------------------------------------ summary ---

def _quantiles(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    def q(p):  # nearest rank, half rounds up; p50 of two values is the upper one
        return xs[min(len(xs) - 1, int(p * (len(xs) - 1) + 0.5))]
    return {"n": len(xs), "min": xs[0], "p50": q(0.5), "p90": q(0.9), "max": xs[-1]}


def per_slot_stats(ticks: list) -> dict:
    """Per slot, never summed: the spread of each of the three slot quantities,
    and how many ticks the slot was active, over the ticks given."""
    by = {}
    for t in ticks:
        for s in (t.get("pg") or {}).get("slots") or []:
            d = by.setdefault(s["slot_name"], {"flush": [], "restart": [], "xmin": [], "active": 0, "ticks": 0})
            d["flush"].append(_num(s.get("flush_lag_bytes")))
            d["restart"].append(_num(s.get("restart_lag_bytes")))
            d["xmin"].append(_num(s.get("catalog_xmin_age")))
            d["ticks"] += 1
            d["active"] += 1 if s.get("active") else 0
    return {name: {"flush_lag_bytes": _quantiles(d["flush"]),
                   "restart_lag_bytes": _quantiles(d["restart"]),
                   "catalog_xmin_age": _quantiles(d["xmin"]),
                   "active_ticks": d["active"], "ticks": d["ticks"]}
            for name, d in by.items()}


def checkpoint_stats(ticks: list) -> dict:
    """Checkpoints over the window, from the first and last tick that saw the
    same job: completed/failed deltas, restarts delta, distinct job ids seen,
    and the job states seen with their tick counts."""
    fl = [t.get("flink") or {} for t in ticks]
    seen = [f for f in fl if f.get("counts")]
    out = {"job_ids": sorted({f.get("job_id") for f in fl if f.get("job_id")}),
           "states": {}}
    for f in fl:
        st = f.get("job_state") or ("UNREACHABLE" if f.get("error") else "none")
        out["states"][st] = out["states"].get(st, 0) + 1
    if seen:
        a, b = seen[0], seen[-1]
        out["first"] = {"job_id": a.get("job_id"), "counts": a["counts"], "num_restarts": a.get("num_restarts")}
        out["last"] = {"job_id": b.get("job_id"), "counts": b["counts"], "num_restarts": b.get("num_restarts")}
        same = a.get("job_id") == b.get("job_id")
        out["completed_delta"] = (b["counts"]["completed"] - a["counts"]["completed"]) if same else None
        out["failed_delta"] = (b["counts"]["failed"] - a["counts"]["failed"]) if same else None
        if a.get("num_restarts") is not None and b.get("num_restarts") is not None and same:
            out["restarts_delta"] = b["num_restarts"] - a["num_restarts"]
        durs = [f["latest_completed"]["end_to_end_duration"] for f in seen
                if f.get("latest_completed") and f["latest_completed"].get("end_to_end_duration") is not None]
        out["completed_ids"] = sorted({f["latest_completed"]["id"] for f in seen if f.get("latest_completed")})
        out["end_to_end_ms"] = _quantiles(durs)
        fails = {}
        for f in seen:
            lf = f.get("latest_failed")
            if lf and lf.get("id") is not None:
                fails[lf["id"]] = lf
        out["failed_checkpoints"] = [fails[k] for k in sorted(fails)]
        exc = {}
        for f in seen:
            e = f.get("last_exception")
            if e and e.get("timestamp"):
                exc[e["timestamp"]] = e
        out["exceptions"] = [exc[k] for k in sorted(exc)]
    return out


def _fmt_q(q, scale=1.0, unit=""):
    if not q:
        return "-"
    return f"{q['min']/scale:.0f}/{q['p50']/scale:.0f}/{q['max']/scale:.0f}{unit}"


def summarize_text(ticks: list, every: int = 6) -> str:
    lines = []
    if not ticks:
        return "no ticks"
    t0, t1 = ticks[0]["at"], ticks[-1]["at"]
    lines.append(f"window {time.strftime('%H:%M:%SZ', time.gmtime(t0))} .. {time.strftime('%H:%M:%SZ', time.gmtime(t1))}"
                 f"  ({(t1 - t0)/60:.1f} min, {len(ticks)} ticks)")
    cs = checkpoint_stats(ticks)
    lines.append(f"jobs seen: {cs.get('job_ids')}   states: {cs.get('states')}")
    if cs.get("first"):
        lines.append(f"checkpoints: completed {cs['first']['counts']['completed']} -> {cs['last']['counts']['completed']}"
                     f" (+{cs.get('completed_delta')}), failed {cs['first']['counts']['failed']} -> {cs['last']['counts']['failed']}"
                     f" (+{cs.get('failed_delta')}), restarts {cs['first'].get('num_restarts')} -> {cs['last'].get('num_restarts')}"
                     f", end-to-end ms min/p50/max {_fmt_q(cs.get('end_to_end_ms'))}")
        for fcp in cs.get("failed_checkpoints") or []:
            ft = time.strftime('%H:%M:%SZ', time.gmtime((fcp.get('failure_timestamp') or 0)/1000))
            lines.append(f"  failed checkpoint #{fcp['id']} at {ft}: {fcp.get('failure_message')}")
        for e in cs.get("exceptions") or []:
            et = time.strftime('%H:%M:%SZ', time.gmtime((e.get('timestamp') or 0)/1000))
            lines.append(f"  exception at {et} [{e.get('task')}]: {e.get('first_line')}")
    lines.append("per slot (min/p50/max over the window; flush and restart lag in kB, xmin in transactions):")
    for name, s in sorted(per_slot_stats(ticks).items()):
        lines.append(f"  {name:<26} flush {_fmt_q(s['flush_lag_bytes'], 1024):>18}  restart {_fmt_q(s['restart_lag_bytes'], 1024):>18}"
                     f"  xmin_age {_fmt_q(s['catalog_xmin_age']):>14}  active {s['active_ticks']}/{s['ticks']}")
    rel = [sw.max_catalog_relfrozen_age(t.get("pg") or {}) for t in ticks]
    wal = [_num((t.get("pg") or {}).get("pg_wal_bytes")) for t in ticks]
    ws = [(t.get("pg") or {}).get("walsenders") for t in ticks]
    lines.append(f"catalog relfrozenxid age min/p50/max {_fmt_q(_quantiles(rel))}   pg_wal MB {_fmt_q(_quantiles(wal), 1024*1024)}"
                 f"   walsenders {_fmt_q(_quantiles(ws))}")
    lines.append(f"timeline, every {every} ticks:")
    for i, t in enumerate(ticks):
        if i % every == 0 or i == len(ticks) - 1:
            lines.append("  " + format_tick(t))
    return "\n".join(lines)


def recovery_timeline(ticks: list, down: float, back: float,
                      flush_ok_bytes: int = 300 * 1024, xmin_ok: int = 60) -> dict:
    """Per slot: the peak of each quantity over the window, and after `back`
    (epoch seconds) how long until the slot is active, its flush lag is under
    `flush_ok_bytes`, and its catalog_xmin age is under `xmin_ok`. Also when the
    job was RUNNING again and the last checkpoint completed before `back`."""
    out = {"slots": {}}
    names = []
    for t in ticks:
        for s in (t.get("pg") or {}).get("slots") or []:
            if s["slot_name"] not in names:
                names.append(s["slot_name"])
    for name in names:
        d = {"peak_flush_lag_bytes": 0, "peak_catalog_xmin_age": 0,
             "active_after_s": None, "flush_ok_after_s": None, "xmin_ok_after_s": None}
        for t in ticks:
            s = next((x for x in (t.get("pg") or {}).get("slots") or [] if x["slot_name"] == name), None)
            if s is None:
                continue
            f, x = _num(s.get("flush_lag_bytes")), _num(s.get("catalog_xmin_age"))
            d["peak_flush_lag_bytes"] = max(d["peak_flush_lag_bytes"], f or 0)
            d["peak_catalog_xmin_age"] = max(d["peak_catalog_xmin_age"], x or 0)
            if t["at"] < back:
                continue
            if d["active_after_s"] is None and s.get("active"):
                d["active_after_s"] = t["at"] - back
            if d["flush_ok_after_s"] is None and f is not None and f < flush_ok_bytes:
                d["flush_ok_after_s"] = t["at"] - back
            if d["xmin_ok_after_s"] is None and x is not None and x < xmin_ok:
                d["xmin_ok_after_s"] = t["at"] - back
        out["slots"][name] = d
    last_cp = None
    for t in ticks:
        lc = (t.get("flink") or {}).get("latest_completed") or {}
        if t["at"] <= back + 1 and lc.get("id") is not None:
            last_cp = lc
    out["last_completed_before_back"] = last_cp
    for t in ticks:
        f = t.get("flink") or {}
        if t["at"] >= back and f.get("job_state") == "RUNNING":
            out["running_after_s"] = t["at"] - back
            out["at_running"] = {"num_restarts": f.get("num_restarts"), "counts": f.get("counts")}
            break
    return out


def recovery_text(r: dict, down: float, back: float) -> str:
    def hms(t):
        return time.strftime("%H:%M:%SZ", time.gmtime(t))
    lines = [f"catalog down {hms(down)}, back {hms(back)}"]
    lc = r.get("last_completed_before_back")
    if lc:
        ack = (lc.get("latest_ack_timestamp") or 0) / 1000
        lines.append(f"last completed checkpoint before the lake returned: #{lc['id']} at {hms(ack)} (+{ack - down:.0f}s after down)")
    if r.get("running_after_s") is not None:
        a = r["at_running"]
        lines.append(f"job RUNNING again +{r['running_after_s']:.0f}s; restarts={a.get('num_restarts')}, counts={a.get('counts')}")
    lines.append(f"{'slot':<26} {'peak flush':>11} {'peak xmin':>10}   {'active':>8} {'flush<300kB':>12} {'xmin<60':>9}   (seconds after the lake returned)")
    for name, d in r["slots"].items():
        def s(v):
            return "-" if v is None else f"+{v:.0f}s"
        lines.append(f"{name:<26} {d['peak_flush_lag_bytes']/1024/1024:>9.2f}MB {d['peak_catalog_xmin_age']:>10.0f}   "
                     f"{s(d['active_after_s']):>8} {s(d['flush_ok_after_s']):>12} {s(d['xmin_ok_after_s']):>9}")
    return "\n".join(lines)


def _parse_hms_utc(ticks, hms):
    """HH:MM:SS on the UTC day of the first tick."""
    day = time.gmtime(ticks[0]["at"])
    h, m, s = (int(x) for x in hms.split(":"))
    import calendar
    return calendar.timegm((day.tm_year, day.tm_mon, day.tm_mday, h, m, s, 0, 0, 0))


def cmd_recovery(args):
    ticks = [json.loads(l) for l in open(args.jsonl) if l.strip()]
    down, back = _parse_hms_utc(ticks, args.down), _parse_hms_utc(ticks, args.back)
    print(recovery_text(recovery_timeline(ticks, down, back), down, back))


def cmd_summarize(args):
    ticks = []
    with open(args.jsonl) as fh:
        for line in fh:
            line = line.strip()
            if line:
                ticks.append(json.loads(line))
    if args.since or args.until:
        def hms(s):
            h, m, sec = (int(x) for x in s.split(":"))
            return h * 3600 + m * 60 + sec
        def tod(t):
            g = time.gmtime(t["at"])
            return g.tm_hour * 3600 + g.tm_min * 60 + g.tm_sec
        ticks = [t for t in ticks if (not args.since or tod(t) >= hms(args.since))
                 and (not args.until or tod(t) <= hms(args.until))]
    print(summarize_text(ticks, every=args.every))


def cmd_watch(args):
    deadline = time.time() + args.minutes * 60
    fh = open(args.out, "a") if args.out else None
    try:
        while True:
            t = tick(args.dsn, args.flink)
            print(format_tick(t), flush=True)
            if fh:
                fh.write(json.dumps(t, default=str) + "\n")
                fh.flush()
            if time.time() >= deadline:
                break
            time.sleep(args.interval)
    finally:
        if fh:
            fh.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    # lazy so that `summarize` runs on a host with neither variable set
    ap.add_argument("--dsn", default=os.environ.get("SURVIVAL_PG_DSN") or os.environ.get("DQ_PG_DSN"))
    ap.add_argument("--flink", default=os.environ.get("FLINK_REST", "http://flink-jobmanager:8081"))
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("sample")
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_sample)
    w = sub.add_parser("watch")
    w.add_argument("--minutes", type=float, default=10)
    w.add_argument("--interval", type=float, default=10)
    w.add_argument("--out")
    w.set_defaults(func=cmd_watch)
    z = sub.add_parser("summarize", help="per-slot spread, checkpoint deltas and a timeline from a JSONL file")
    z.add_argument("jsonl")
    z.add_argument("--every", type=int, default=6, help="print every Nth tick in the timeline")
    z.add_argument("--since", help="HH:MM:SS UTC, inclusive")
    z.add_argument("--until", help="HH:MM:SS UTC, inclusive")
    z.set_defaults(func=cmd_summarize)
    r = sub.add_parser("recovery", help="per-slot recovery timeline around a stop/start, from a JSONL file")
    r.add_argument("jsonl")
    r.add_argument("--down", required=True, help="HH:MM:SS UTC the lake service was stopped")
    r.add_argument("--back", required=True, help="HH:MM:SS UTC the lake service was back")
    r.set_defaults(func=cmd_recovery)
    args = ap.parse_args()
    sys.exit(args.func(args) or 0)


if __name__ == "__main__":
    main()
