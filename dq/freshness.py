"""Freshness, both definitions, from one instrument.

The series measures freshness two different ways and prints the results in one
comparison table, which makes that table wrong by roughly 2x:

  snapshot age      the age of the newest snapshot, sampled at an arbitrary
                    moment. For a sawtooth this averages *half* the commit
                    interval, because sampling lands uniformly across the gap.
                    Lab 1 and the Fluss run measured this.

  sentinel latency  the wall clock from a row being committed in Postgres to
                    that row being readable in the lake. This averages the
                    *full* interval plus the write path. RisingWave, dlt and
                    ingestr measured this.

Neither is wrong. Reporting one as the other is. Every note from this branch
onward reports both, from here, so the two numbers are produced by the same code
against the same clock.

    docker compose run --rm verify python freshness.py both risingwave.customers --minutes 10
    docker compose run --rm verify python freshness.py sentinel risingwave.customers --keys 5
"""
import argparse
import os
import statistics
import time
import uuid

import psycopg
from pyiceberg.catalog import load_catalog

import iceberg_reader

PG_DSN_ENV = "DQ_PG_DSN"


def percentile(values, p: float):
    """p in [0,1] over a copy of `values`. Nearest-rank, no interpolation:
    with a dozen samples an interpolated p90 invents precision the run does not
    have."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def describe_values(values) -> dict:
    """Distribution summary. Empty input gives n=0 and no invented numbers."""
    if not values:
        return {"n": 0}
    return {
        "n": len(values),
        "min": min(values),
        "p50": statistics.median(values),
        "p90": percentile(values, 0.9),
        "max": max(values),
        "mean": statistics.mean(values),
    }


def intervals(timestamps):
    """Gaps between consecutive commit timestamps, in order."""
    ordered = sorted(timestamps)
    return [b - a for a, b in zip(ordered, ordered[1:])]


def format_stats(name: str, stats: dict, unit: str = "s") -> str:
    if not stats.get("n"):
        return f"{name}: no samples"
    return (
        f"{name}: n={stats['n']} min={stats['min']:.1f}{unit} "
        f"p50={stats['p50']:.1f}{unit} p90={stats['p90']:.1f}{unit} "
        f"max={stats['max']:.1f}{unit} mean={stats['mean']:.1f}{unit}"
    )


def catalog():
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


def load(ident: str):
    ns, _, name = ident.rpartition(".")
    if not ns:
        raise SystemExit(f"expected 'namespace.table', got {ident!r}")
    return catalog().load_table((ns, name))


def sample_snapshot_age(ident: str, minutes: float, interval: float, verbose=True):
    """Definition 1: age of the newest snapshot, sampled.

    Also returns the observed commit interval, which is what *produces* the
    freshness. The two are reported separately on purpose: a knob that claims
    30 s and delivers 60 s is a finding about the knob, not about freshness."""
    cat = catalog()
    ns, _, name = ident.rpartition(".")
    deadline = time.time() + minutes * 60
    ages, commit_times, seen = [], [], set()
    if verbose:
        print(f"snapshot-age: sampling {ident} every {interval}s for {minutes} min")
    while True:
        table = cat.load_table((ns, name))
        snap = table.current_snapshot()
        if snap:
            age = time.time() - snap.timestamp_ms / 1000
            ages.append(age)
            if snap.snapshot_id not in seen:
                seen.add(snap.snapshot_id)
                commit_times.append(snap.timestamp_ms / 1000)
                if verbose:
                    print(f"  {time.strftime('%H:%M:%S')} snapshot {snap.snapshot_id} "
                          f"age_at_discovery={age:.1f}s")
        if time.time() >= deadline:
            break
        time.sleep(interval)
    return {
        "age": describe_values(ages),
        "commit_interval": describe_values(intervals(commit_times)),
        "snapshots_observed": len(seen),
    }


def measure_sentinel(ident: str, keys: int, timeout: float, poll: float, verbose=True):
    """Definition 2: end-to-end latency of one committed row.

    Writes a uniquely tagged row to inventory.customers, then polls the lake
    until that row is readable. Reads go through DuckDB, not PyIceberg: on a
    table carrying equality deletes PyIceberg raises, and that is precisely the
    kind of table this is used on.

    The sentinel rows are left in place. Deleting them would emit delete files
    and perturb the very counts the neighbouring measurement is taking."""
    dsn = os.environ[PG_DSN_ENV]
    latencies, misses = [], 0
    if verbose:
        print(f"sentinel: {keys} rows into inventory.customers -> {ident}")
    for i in range(keys):
        tag = f"sentinel-{uuid.uuid4().hex[:10]}"
        email = f"{tag}@sentinel.invalid"
        with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO inventory.customers (first_name, last_name, email) "
                "VALUES ('Fresh', 'Sentinel', %s) RETURNING id",
                (email,),
            )
            row_id = cur.fetchone()[0]
        written = time.time()

        deadline = written + timeout
        found = None
        while time.time() < deadline:
            try:
                if iceberg_reader.count_where(ident, f"email = '{email}'") > 0:
                    found = time.time()
                    break
            except Exception as exc:  # table not yet created, or a read failure
                if verbose and not latencies:
                    print(f"    read error while polling: {type(exc).__name__}: "
                          f"{str(exc)[:100]}")
            time.sleep(poll)

        if found is None:
            misses += 1
            if verbose:
                print(f"  [{i + 1}/{keys}] id={row_id} NOT SEEN within {timeout:.0f}s")
        else:
            latency = found - written
            latencies.append(latency)
            if verbose:
                print(f"  [{i + 1}/{keys}] id={row_id} visible after {latency:.1f}s")
    return {"latency": describe_values(latencies), "misses": misses}


def cmd_snapshot_age(args):
    r = sample_snapshot_age(args.ident, args.minutes, args.interval)
    print()
    print(format_stats("freshness_snapshot_age_seconds", r["age"]))
    print(format_stats("observed_commit_interval_seconds", r["commit_interval"]))
    print(f"snapshots observed: {r['snapshots_observed']}")


def cmd_sentinel(args):
    r = measure_sentinel(args.ident, args.keys, args.timeout, args.poll)
    print()
    print(format_stats("freshness_sentinel_latency_seconds", r["latency"]))
    if r["misses"]:
        print(f"sentinels never seen: {r['misses']} (timeout {args.timeout:.0f}s)")


def cmd_both(args):
    """Both definitions against the same table in the same window.

    The sentinel run goes first and the snapshot-age window runs after it, so
    the sentinel's own writes are not what the age sampler is measuring."""
    sent = measure_sentinel(args.ident, args.keys, args.timeout, args.poll)
    print()
    age = sample_snapshot_age(args.ident, args.minutes, args.interval)
    print()
    print(f"=== {args.ident} — both definitions ===")
    print(format_stats("  snapshot age        ", age["age"]))
    print(format_stats("  sentinel latency    ", sent["latency"]))
    print(format_stats("  observed commit gap ", age["commit_interval"]))
    a, s = age["age"].get("p50"), sent["latency"].get("p50")
    if a and s:
        print(f"  ratio sentinel/age  : {s / a:.2f}x "
              f"(a sawtooth predicts ~2x; this is the number the series' "
              f"comparison table was missing)")
    if sent["misses"]:
        print(f"  sentinels never seen: {sent['misses']}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("snapshot-age", help="definition 1: age of the newest snapshot")
    a.add_argument("ident")
    a.add_argument("--minutes", type=float, default=10)
    a.add_argument("--interval", type=float, default=5)
    a.set_defaults(func=cmd_snapshot_age)

    s = sub.add_parser("sentinel", help="definition 2: end-to-end row latency")
    s.add_argument("ident")
    s.add_argument("--keys", type=int, default=5)
    s.add_argument("--timeout", type=float, default=300)
    s.add_argument("--poll", type=float, default=2)
    s.set_defaults(func=cmd_sentinel)

    b = sub.add_parser("both", help="both definitions, side by side")
    b.add_argument("ident")
    b.add_argument("--keys", type=int, default=5)
    b.add_argument("--minutes", type=float, default=10)
    b.add_argument("--interval", type=float, default=5)
    b.add_argument("--timeout", type=float, default=300)
    b.add_argument("--poll", type=float, default=2)
    b.set_defaults(func=cmd_both)

    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
