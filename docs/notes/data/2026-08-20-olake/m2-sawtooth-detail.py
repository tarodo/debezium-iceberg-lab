#!/usr/bin/env python3
"""Task 7 supplement: per-cycle catalog_xmin_age detail that `olake_watch.py
summarize` does not print.

Why this exists: `summarize`'s sawtooth() reports the whole series' global
max/min, which is the right answer to "what did this instrument see" but the
wrong answer to "what does one cadence's own sync-to-sync swing look like"
whenever a window opens carrying debt from before it started, or closes
before a would-be next sync arrives. This script does not change or replace
`summarize` -- it is a second pass over the same committed JSONL files,
read-only, so every number here is independently re-derivable from the
committed data.

Run: python3 m2-sawtooth-detail.py   (from this directory; stdlib only)
"""
import json
import statistics
import time
import calendar

DIR = "."


def num(x):
    return None if x is None else int(float(x))


def load_series(tag):
    rows = []
    for l in open(f"{DIR}/m2-cadence-{tag}.jsonl"):
        l = l.strip()
        if not l:
            continue
        p = json.loads(l)
        if "error" in p and "slots" not in p:
            continue
        rows.append(p)

    def slot(p):
        for s in p.get("slots") or []:
            if s.get("slot_name") == "olake_slot":
                return s
        return None

    series = []
    for p in rows:
        s = slot(p)
        if s is None:
            continue
        series.append({
            "at": float(p["at"]),
            "active": bool(s.get("active")),
            "xmin_age": num(s.get("catalog_xmin_age")),
            "flush_lag": num(s.get("flush_lag_bytes")),
            "restart_lag": num(s.get("restart_lag_bytes")),
        })
    return series


def cycles(series):
    out = []
    open_at = None
    prev_active = False
    for i, p in enumerate(series):
        if p["active"] and (i == 0 or not prev_active):
            open_at = i
        elif not p["active"] and prev_active and open_at is not None:
            out.append((open_at, i))
            open_at = None
        prev_active = p["active"]
    return out


def fmt(t):
    return time.strftime("%H:%M:%SZ", time.gmtime(t))


def section_1m():
    series = load_series("1m")
    t0 = series[0]["at"]
    print("== cadence 1m: full-series vs steady-state ==")
    high = [(p["at"] - t0, p["xmin_age"]) for p in series if p["xmin_age"] and p["xmin_age"] > 200]
    print(f"  ticks with xmin_age>200: {len(high)}, all within offset "
          f"{max(x[0] for x in high):.1f}s of window start (values "
          f"{[x[1] for x in high]})")
    cut = t0 + 70
    steady = [p for p in series if p["at"] >= cut]
    ages = [p["xmin_age"] for p in steady if p["xmin_age"] is not None]
    fl = [p["flush_lag"] for p in steady if p["flush_lag"] is not None]
    rl = [p["restart_lag"] for p in steady if p["restart_lag"] is not None]
    active_ct = sum(1 for p in steady if p["active"])
    print(f"  steady-state (at >= t0+70s): {len(steady)} of {len(series)} ticks")
    print(f"  xmin_age    peak {max(ages)}  trough {min(ages)}  median {statistics.median(ages):.0f}")
    print(f"  flush_lag MB  max {max(fl)/1024/1024:.2f}  median {statistics.median(fl)/1024/1024:.2f}")
    print(f"  restart_lag MB  max {max(rl)/1024/1024:.2f}  median {statistics.median(rl)/1024/1024:.2f}")
    print(f"  duty cycle (steady subset): {active_ct/len(steady):.3f} ({active_ct}/{len(steady)})")
    active_all = sum(1 for p in series if p["active"])
    print(f"  duty cycle (full series):   {active_all/len(series):.3f} ({active_all}/{len(series)})  "
          f"[matches summarize's 0.089]")
    print()
    print("  per-cycle: post-sync xmin_age -> pre-next-sync xmin_age (rise, gap seconds)")
    cyc = cycles(series)
    for j, (s_i, e_i) in enumerate(cyc):
        post = series[e_i]["xmin_age"]
        if j + 1 < len(cyc):
            ns = cyc[j + 1][0]
            pre = series[ns]["xmin_age"]
            secs = series[ns]["at"] - series[e_i]["at"]
        else:
            pre = series[-1]["xmin_age"]
            secs = series[-1]["at"] - series[e_i]["at"]
        rise = pre - post if (pre is not None and post is not None) else None
        print(f"    cycle {j:2d}  post={post:4d}  pre={pre:4d}  rise={rise:4d}  gap={secs:6.1f}s")
    print()


def section_5m():
    series = load_series("5m")
    print("== cadence 5m ==")
    ages = [p["xmin_age"] for p in series if p["xmin_age"] is not None]
    mx, mn = max(ages), min(ages)
    idx_max = next(i for i, p in enumerate(series) if p["xmin_age"] == mx)
    t0 = series[0]["at"]
    print(f"  global peak {mx} at offset {series[idx_max]['at']-t0:.1f}s (tick {idx_max} of {len(series)})")
    print(f"  global trough {mn}")
    cyc = cycles(series)
    print(f"  cycles found: {len(cyc)}")
    print("  per-cycle: post-sync xmin_age -> pre-next-sync xmin_age (rise, gap seconds)")
    for j, (s_i, e_i) in enumerate(cyc):
        post = series[e_i]["xmin_age"]
        is_last = (j + 1 >= len(cyc))
        if not is_last:
            ns = cyc[j + 1][0]
            pre = series[ns]["xmin_age"]
            secs = series[ns]["at"] - series[e_i]["at"]
        else:
            pre = series[-1]["xmin_age"]
            secs = series[-1]["at"] - series[e_i]["at"]
        rise = pre - post if (pre is not None and post is not None) else None
        tail = ("  <- open-ended tail: watcher window closed here, no next sync "
                 "followed, so this gap is not bounded by the imposed cadence") if is_last else ""
        print(f"    cycle {j}  post={post:4d}  pre={pre:4d}  rise={rise:4d}  gap={secs:6.1f}s{tail}")
    interior_pre = [series[cyc[j+1][0]]["xmin_age"] for j in range(len(cyc) - 1)]
    print(f"  peak within complete (non-tail) inter-sync gaps only: {max(interior_pre)}")
    fl = [p["flush_lag"] for p in series if p["flush_lag"] is not None]
    rl = [p["restart_lag"] for p in series if p["restart_lag"] is not None]
    idx_fl = max(range(len(series)), key=lambda i: series[i]["flush_lag"] or -1)
    idx_rl = max(range(len(series)), key=lambda i: series[i]["restart_lag"] or -1)
    print(f"  flush_lag MB  max {max(fl)/1024/1024:.2f} (tick {idx_fl} of {len(series)})"
          f"  median {statistics.median(fl)/1024/1024:.2f}")
    print(f"  restart_lag MB  max {max(rl)/1024/1024:.2f} (tick {idx_rl} of {len(series)})"
          f"  median {statistics.median(rl)/1024/1024:.2f}")
    # Same tail-contamination check as catalog_xmin_age above: is either lag's
    # max sitting in the same open-ended tail (ticks after the last cycle's
    # end, index >= tail_start)? If so the raw max needs the same caveat the
    # xmin peak already gets, not a silent pass.
    tail_start = cyc[-1][1]
    non_tail = series[:tail_start + 1]
    fl_nt = [p["flush_lag"] for p in non_tail if p["flush_lag"] is not None]
    rl_nt = [p["restart_lag"] for p in non_tail if p["restart_lag"] is not None]
    fl_tail_contaminated = idx_fl >= tail_start
    rl_tail_contaminated = idx_rl >= tail_start
    print(f"  flush_lag max is in the open-ended tail (tick >= {tail_start}): {fl_tail_contaminated}"
          + (f"  -- non-tail max {max(fl_nt)/1024/1024:.2f} MB" if fl_tail_contaminated else ""))
    print(f"  restart_lag max is in the open-ended tail (tick >= {tail_start}): {rl_tail_contaminated}"
          + (f"  -- non-tail max {max(rl_nt)/1024/1024:.2f} MB, median {statistics.median(rl_nt)/1024/1024:.2f} MB"
             if rl_tail_contaminated else ""))
    print()


def to_unix(s):
    return calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%SZ"))


def section_30m():
    series = load_series("30m")
    print("== cadence 30m ==")
    active_ct = sum(1 for p in series if p["active"])
    print(f"  active ticks by the sampler: {active_ct} of {len(series)} "
          f"(10s interval vs ~4-40s sync duration -- the sampler can and did miss every one)")
    # ground truth from sync-runs.tsv (read separately, hardcoded here since this
    # script only reads the jsonl by design -- cross-checked by hand against
    # docs/notes/data/2026-08-20-olake/sync-runs.tsv and m2-cadence-30m.events)
    sync_ends = ["2026-08-20T23:04:07Z", "2026-08-20T23:34:11Z", "2026-08-21T00:09:41Z"]
    sync_starts = ["2026-08-20T23:03:30Z", "2026-08-20T23:33:31Z", "2026-08-21T00:09:24Z"]
    print("  reconstructing the sawtooth from sync-runs.tsv wall-clock boundaries")
    print("  (the only option here, since the slot-active method above caught nothing):")
    for i, se in enumerate(sync_ends):
        se_u = to_unix(se)
        after = min((p for p in series if p["at"] >= se_u), key=lambda p: p["at"])
        print(f"    sync {i+1} ends {se} -> first tick after {fmt(after['at'])}  xmin_age={after['xmin_age']}")
        if i + 1 < len(sync_starts):
            ss_u = to_unix(sync_starts[i + 1])
            before = max((p for p in series if p["at"] <= ss_u), key=lambda p: p["at"])
            gap = ss_u - se_u
            rise = before["xmin_age"] - after["xmin_age"]
            print(f"      next sync starts {sync_starts[i+1]} -> last tick before {fmt(before['at'])}  "
                  f"xmin_age={before['xmin_age']}  gap={gap:.0f}s ({gap/60:.1f}min)  rise={rise}  "
                  f"rate={rise/gap:.4f}/s")
        else:
            last = series[-1]
            gap = last["at"] - se_u
            rise = last["xmin_age"] - after["xmin_age"]
            print(f"      window closes {fmt(last['at'])} (no further sync)  xmin_age={last['xmin_age']}  "
                  f"gap={gap:.0f}s ({gap/60:.1f}min)  rise={rise}  rate={rise/gap:.4f}/s")
    ages = [p["xmin_age"] for p in series if p["xmin_age"] is not None]
    print(f"  global peak {max(ages)}  global trough {min(ages)}")
    fl = [p["flush_lag"] for p in series if p["flush_lag"] is not None]
    rl = [p["restart_lag"] for p in series if p["restart_lag"] is not None]
    print(f"  flush_lag MB  max {max(fl)/1024/1024:.2f}  median {statistics.median(fl)/1024/1024:.2f}")
    print(f"  restart_lag MB  max {max(rl)/1024/1024:.2f}  median {statistics.median(rl)/1024/1024:.2f}")
    print()

    # Every UNREACHABLE/ConnectionTimeout tick (error-only lines, dropped by
    # load_series/summarize before cycle/duty-cycle math) checked against every
    # real sync's start/end from sync-runs.tsv -- read the raw file directly,
    # not the live .txt transcript, which is truncated at 00:03:20Z by the
    # harness disturbance and is not the record of truth for this cadence.
    print("  UNREACHABLE/ConnectionTimeout ticks vs. sync boundaries "
          "(distance to nearest boundary):")
    errs = []
    for l in open(f"{DIR}/m2-cadence-30m.jsonl"):
        l = l.strip()
        if not l:
            continue
        p = json.loads(l)
        if "error" in p:
            errs.append(p)
    sync_bounds = [(to_unix(a), to_unix(b)) for a, b in zip(sync_starts, sync_ends)]
    for p in errs:
        u = p["at"]
        dists = []
        for s, e in sync_bounds:
            if u < s:
                dists.append(s - u)
            elif u > e:
                dists.append(u - e)
            else:
                dists.append(0)
        print(f"    {fmt(u)}  {p['error']}  nearest boundary {min(dists):.0f}s away")


if __name__ == "__main__":
    section_1m()
    section_5m()
    section_30m()
