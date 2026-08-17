"""The one delete-file counter for this repository. Reads manifests.

Four labs produced delete-file counts by four methods. `dq/fluss_measure.py`
read `total-equality-deletes` / `total-position-deletes` / `total-delete-files`
from snapshot summary properties; the dlt, ingestr and RisingWave numbers came
from ad-hoc code that was never committed. One number, four methods, no shared
instrument.

Summary properties are not a second opinion, they are a wrong one. The
RisingWave run found `total-delete-files = 0` in the summary of a table carrying
49 equality-delete files, and `summary_vs_manifest` below reproduces that in one
command rather than describing it.

Manifest inspection does not read data, so this works on tables no reader will
open: `ingestr.customers` raises in PyIceberg and OOMs DuckDB, and still counts
here in about a second.

    docker compose run --rm verify python delete_files.py count ingestr.customers
    docker compose run --rm verify python delete_files.py summary-vs-manifest risingwave.customers
    docker compose run --rm verify python delete_files.py curve risingwave.customers --minutes 18
"""
import argparse
import dataclasses
import json
import os
import sys
import time

from pyiceberg.catalog import load_catalog

# DataFileContent, restated so the mapping is visible where it is used
DATA = 0
POSITION_DELETES = 1
EQUALITY_DELETES = 2

# A V3 deletion vector is a position delete stored in a Puffin blob. Nothing
# else in the manifest distinguishes it, so the file format is the signal.
PUFFIN = "PUFFIN"


@dataclasses.dataclass
class FileCounts:
    """Manifest-derived counts for one snapshot of one table."""

    data_files: int = 0
    data_records: int = 0
    data_bytes: int = 0
    eq_delete_files: int = 0
    eq_delete_records: int = 0
    eq_delete_bytes: int = 0
    pos_delete_files: int = 0
    pos_delete_records: int = 0
    pos_delete_bytes: int = 0
    deletion_vectors: int = 0
    dv_records: int = 0
    dv_bytes: int = 0

    @property
    def delete_files(self) -> int:
        """Every file that carries deletes, whatever its encoding.

        This is the number that reads against the snapshot summary's
        `total-delete-files`, and the one the notes compare across labs."""
        return self.eq_delete_files + self.pos_delete_files + self.deletion_vectors

    def as_dict(self) -> dict:
        d = dataclasses.asdict(self)
        d["delete_files"] = self.delete_files
        return d


def classify_files(rows) -> FileCounts:
    """Fold manifest file entries into counts.

    `rows` is any iterable of mappings carrying `content`, `file_format`,
    `record_count` and `file_size_in_bytes` — the columns PyIceberg's
    `inspect.files()` family returns. Kept free of catalog and pyarrow types so
    it can be tested without a stand, which is the whole reason the note can
    claim its numbers are reproducible.

    Deletion vectors are counted separately from classic position deletes and
    are *not* added to `pos_delete_files`: a run that converts equality deletes
    into DVs must show the move, not a total that hides it."""
    c = FileCounts()
    for row in rows:
        content = row.get("content")
        records = row.get("record_count") or 0
        size = row.get("file_size_in_bytes") or 0
        fmt = (row.get("file_format") or "").upper()

        if content == DATA:
            c.data_files += 1
            c.data_records += records
            c.data_bytes += size
        elif content == EQUALITY_DELETES:
            c.eq_delete_files += 1
            c.eq_delete_records += records
            c.eq_delete_bytes += size
        elif content == POSITION_DELETES:
            if fmt == PUFFIN:
                c.deletion_vectors += 1
                c.dv_records += records
                c.dv_bytes += size
            else:
                c.pos_delete_files += 1
                c.pos_delete_records += records
                c.pos_delete_bytes += size
    return c


def diff_counts(before: dict, after: dict) -> dict:
    """Field-by-field delta, for before/after around a rewrite."""
    keys = sorted(set(before) | set(after))
    return {
        k: (after.get(k, 0) or 0) - (before.get(k, 0) or 0)
        for k in keys
        if isinstance(after.get(k, 0), (int, float))
        and isinstance(before.get(k, 0), (int, float))
    }


SUMMARY_KEYS = (
    "total-data-files",
    "total-delete-files",
    "total-equality-deletes",
    "total-position-deletes",
    "total-records",
)


def _operation(snapshot) -> str:
    """The snapshot's operation as a bare lowercase string.

    PyIceberg hands back an Operation enum whose str() is 'Operation.REPLACE'.
    Comparing that to 'replace' fails silently and reports zero rewrite commits
    on a table that has them, which is the exact claim this branch exists to
    make, so it is worth a named function."""
    op = snapshot.summary.operation
    return str(getattr(op, "value", op)).lower()


def summary_counts(snapshot) -> dict:
    """What the snapshot summary claims. Present only to be contradicted."""
    if snapshot is None:
        return {k: None for k in SUMMARY_KEYS}
    props = snapshot.summary.additional_properties
    return {k: props.get(k) for k in SUMMARY_KEYS}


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
    """`ident` is 'namespace.table'."""
    ns, _, name = ident.rpartition(".")
    if not ns:
        raise SystemExit(f"expected 'namespace.table', got {ident!r}")
    return catalog().load_table((ns, name))


def _rows(arrow_table):
    """Only the columns classify_files needs, as plain dicts."""
    wanted = ["content", "file_format", "record_count", "file_size_in_bytes"]
    have = [c for c in wanted if c in arrow_table.column_names]
    return arrow_table.select(have).to_pylist()


def count_table(table) -> FileCounts:
    """Manifest counts for the table's current snapshot.

    `inspect.files()` covers data and delete manifests for the current
    snapshot; on a table with no snapshot it is empty rather than an error."""
    if table.current_snapshot() is None:
        return FileCounts()
    return classify_files(_rows(table.inspect.files()))


def _print_counts(ident: str, c: FileCounts, table=None):
    print(f"{ident}  (manifest-derived)")
    print(f"  data files            : {c.data_files:>8}   "
          f"records={c.data_records:<12} bytes={c.data_bytes:,}")
    print(f"  equality-delete files : {c.eq_delete_files:>8}   "
          f"records={c.eq_delete_records:<12} bytes={c.eq_delete_bytes:,}")
    print(f"  position-delete files : {c.pos_delete_files:>8}   "
          f"records={c.pos_delete_records:<12} bytes={c.pos_delete_bytes:,}")
    print(f"  deletion vectors      : {c.deletion_vectors:>8}   "
          f"records={c.dv_records:<12} bytes={c.dv_bytes:,}")
    print(f"  delete files (total)  : {c.delete_files:>8}")
    if table is not None:
        print(f"  format-version        : v{table.metadata.format_version}")
        print(f"  snapshots             : {len(table.metadata.snapshots)}")


def cmd_count(args):
    table = load(args.ident)
    c = count_table(table)
    if args.json:
        payload = {
            "table": args.ident,
            "at": time.time(),
            "format_version": table.metadata.format_version,
            "snapshots": len(table.metadata.snapshots),
            "snapshot_id": table.current_snapshot().snapshot_id
            if table.current_snapshot()
            else None,
            **c.as_dict(),
        }
        out = json.dumps(payload, indent=2)
        if args.json != "-":
            with open(args.json, "w") as fh:
                fh.write(out + "\n")
            print(f"wrote {args.json}")
        else:
            print(out)
    else:
        _print_counts(args.ident, c, table)


def cmd_summary_vs_manifest(args):
    """The snapshot summary's numbers next to the manifests'.

    A note that claims the summary lies should be able to show it."""
    table = load(args.ident)
    manifest = count_table(table)
    summary = summary_counts(table.current_snapshot())

    pairs = [
        ("data files", summary["total-data-files"], manifest.data_files),
        ("delete files", summary["total-delete-files"], manifest.delete_files),
        ("equality deletes", summary["total-equality-deletes"], manifest.eq_delete_records),
        ("position deletes", summary["total-position-deletes"], manifest.pos_delete_records),
        ("records", summary["total-records"], manifest.data_records),
    ]
    print(f"{args.ident}")
    print(f"  {'quantity':<20} {'summary':>14} {'manifests':>12}   agrees")
    disagreements = 0
    for name, s, m in pairs:
        s_int = None if s is None else int(s)
        agrees = s_int == m
        if not agrees:
            disagreements += 1
        print(f"  {name:<20} {('-' if s is None else s):>14} {m:>12}   "
              f"{'yes' if agrees else 'NO'}")
    print()
    print(f"disagreements: {disagreements} of {len(pairs)}")
    # non-zero exit makes the discrepancy assertable from a Makefile target
    return 1 if disagreements else 0


def cmd_operations(args):
    """Snapshot history with the operation that produced each one.

    `replace` is what a successful RewriteDataFiles commit looks like from the
    outside, so this is the direct analogue of the Fluss run's "zero REPLACE
    snapshots across 22 consecutive snapshots". Counts here are the snapshot's
    own summary, because a historical snapshot's manifests are not what the
    note quotes — the before/after totals come from `count`, which reads them."""
    table = load(args.ident)
    # metadata.snapshots is in table order, not clock order — taking a tail of
    # it without sorting silently mixes an hour-old snapshot into "the last 30"
    ordered = sorted(table.metadata.snapshots, key=lambda s: s.timestamp_ms)
    snaps = ordered[-args.limit:]
    ops = {}
    print(f"{args.ident}: last {len(snaps)} of {len(table.metadata.snapshots)} snapshots")
    print(f"  {'utc':<10} {'operation':<10} {'snapshot_id':>21} {'records':>10} {'files':>7}")
    for s in snaps:
        p = s.summary.additional_properties
        op = _operation(s)
        ops[op] = ops.get(op, 0) + 1
        print(f"  {time.strftime('%H:%M:%S', time.gmtime(s.timestamp_ms / 1000)):<10} "
              f"{op:<10} {s.snapshot_id:>21} "
              f"{p.get('total-records', '-'):>10} {p.get('total-data-files', '-'):>7}")
    print()
    for op, n in sorted(ops.items(), key=lambda kv: -kv[1]):
        print(f"  {op:<12} {n:>4}  ({n}/{len(snaps)})")
    replaces = ops.get("replace", 0)
    print(f"\nreplace (rewrite commits): {replaces} of {len(snaps)} snapshots observed")
    print(f"window: {time.strftime('%H:%M:%S', time.gmtime(snaps[0].timestamp_ms / 1000))}"
          f" - {time.strftime('%H:%M:%S', time.gmtime(snaps[-1].timestamp_ms / 1000))} UTC")


def cmd_curve(args):
    """Delete-file counts sampled over time.

    RisingWave's untreated curve went 153 -> 300 equality-delete files in
    eighteen minutes. Re-running this with maintenance on is measurement 4, and
    it only means something if the interval and window are identical."""
    table_ident = args.ident
    deadline = time.time() + args.minutes * 60
    samples = []
    print(f"sampling {table_ident} every {args.interval}s for {args.minutes} min "
          f"(manifest-derived)")
    print(f"  {'time':<10} {'data':>6} {'eq-del':>7} {'pos-del':>8} {'dv':>4} "
          f"{'del-total':>10} {'records':>12}")
    while True:
        table = load(table_ident)
        c = count_table(table)
        snap = table.current_snapshot()
        row = {
            "at": time.time(),
            "snapshot_id": snap.snapshot_id if snap else None,
            **c.as_dict(),
        }
        samples.append(row)
        print(f"  {time.strftime('%H:%M:%S'):<10} {c.data_files:>6} "
              f"{c.eq_delete_files:>7} {c.pos_delete_files:>8} "
              f"{c.deletion_vectors:>4} {c.delete_files:>10} {c.data_records:>12}")
        if time.time() >= deadline:
            break
        time.sleep(args.interval)

    first, last = samples[0], samples[-1]
    span = (last["at"] - first["at"]) / 60 or 1
    print()
    print(f"samples            : {len(samples)} over {span:.1f} min")
    for k in ("data_files", "eq_delete_files", "pos_delete_files",
              "deletion_vectors", "delete_files", "data_records"):
        d = last[k] - first[k]
        print(f"  {k:<18} {first[k]:>8} -> {last[k]:<8} "
              f"({d:+}, {d / span:+.1f}/min)")
    if args.json:
        with open(args.json, "w") as fh:
            json.dump({"table": table_ident, "samples": samples}, fh, indent=2)
        print(f"wrote {args.json}")


def cmd_compare(args):
    before = json.load(open(args.before))
    after = json.load(open(args.after))
    print(f"{before.get('table')}  before -> after")
    for k, d in diff_counts(before, after).items():
        if k in ("at",):
            continue
        print(f"  {k:<20} {before.get(k):>12} -> {after.get(k):<12} ({d:+})")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("count", help="manifest-derived file counts")
    c.add_argument("ident")
    c.add_argument("--json", help="write JSON here, or '-' for stdout")
    c.set_defaults(func=cmd_count)

    s = sub.add_parser("summary-vs-manifest",
                       help="snapshot summary next to the manifests")
    s.add_argument("ident")
    s.set_defaults(func=cmd_summary_vs_manifest)

    o = sub.add_parser("operations", help="snapshot history with its operations")
    o.add_argument("ident")
    o.add_argument("--limit", type=int, default=30)
    o.set_defaults(func=cmd_operations)

    v = sub.add_parser("curve", help="counts sampled over time")
    v.add_argument("ident")
    v.add_argument("--minutes", type=float, default=18)
    v.add_argument("--interval", type=float, default=30)
    v.add_argument("--json")
    v.set_defaults(func=cmd_curve)

    d = sub.add_parser("compare", help="diff two `count --json` outputs")
    d.add_argument("--before", required=True)
    d.add_argument("--after", required=True)
    d.set_defaults(func=cmd_compare)

    args = ap.parse_args()
    sys.exit(args.func(args) or 0)


if __name__ == "__main__":
    main()
