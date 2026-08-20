"""OLake's two checkpoints, printed side by side.

Every other transport in this series keeps its position and its data in two
places and hopes the gap between them is short. OLake writes a 2PC payload into
the Iceberg table's own properties, in the same commit as the data
(`IcebergTableOperator.updateJsonState`, committed through
`transaction.updateProperties()`), and separately writes `state.json` after
acknowledging the slot.

Two writes still, but one of them is inside the target's transaction. Whether
that closes the "committed but not recorded" window is the question measurement
5 exists for, and answering it means reading both and comparing them by LSN
rather than by string — `0/FFFFFFFF` sorts after `1/00000001` as text and is
behind it as a position.

The property key is `olake_2pc` (not `olake_2pc_state`, which is the name of the
gRPC response field the Go side reads). Its internal shape is OLake's, so this
prints it verbatim and matches LSNs by shape rather than by key path.

    docker compose run --rm olake-verify python olake_state.py --db olake
    docker compose run --rm olake-verify python olake_state.py --db olake --raw
"""
import argparse
import json
import re
import sys

import olake_watch

# cdc_rows drags in pyiceberg and duckdb, and the unit tests import this module
# to reach lsn_to_int/find_lsns/verdict. Imported inside main() so the pure
# functions stay importable wherever survival_watch and cdc_watch are.

STATE_KEY = "olake_2pc"
LSN_RE = re.compile(r"^[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}$")
TABLES = ("customers", "products", "products_on_hand", "orders")


def lsn_to_int(lsn):
    """Postgres LSN text to a comparable integer. None when it is not one."""
    if not isinstance(lsn, str) or not LSN_RE.match(lsn):
        return None
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


FIND_LSNS_MAX_DEPTH = 10


def find_lsns(obj, _depth=0):
    """Every LSN-shaped string in the parsed payload, in traversal order.

    OLake double-encodes: `olake_2pc.state` is not a nested object, it is a
    JSON *string* holding another JSON document
    (`"state":"{\\"lsn\\":\\"1/C80CDB8\\"}"`). A string that is not itself an
    LSN is given one chance to parse as JSON and, if it parses, is walked the
    same way — still by value shape, never by key path, so a further layout
    change still surfaces as a different LSN rather than a silent `None`. A
    string that merely looks JSON-ish but does not parse is left as a plain
    string that yields no LSN, not an error. `_depth` bounds the recursion so
    a pathological or self-referential payload cannot spin.
    """
    out = []
    if _depth > FIND_LSNS_MAX_DEPTH:
        return out
    if isinstance(obj, str):
        if LSN_RE.match(obj):
            out.append(obj)
        else:
            try:
                parsed = json.loads(obj)
            except (json.JSONDecodeError, ValueError):
                parsed = None
            if isinstance(parsed, (dict, list, str)):
                out.extend(find_lsns(parsed, _depth + 1))
    elif isinstance(obj, dict):
        for v in obj.values():
            out.extend(find_lsns(v, _depth + 1))
    elif isinstance(obj, list):
        for v in obj:
            out.extend(find_lsns(v, _depth + 1))
    return out


def table_state(catalog, ident: str) -> dict:
    """The `olake_2pc` property of one table: verbatim, its size, its LSNs."""
    tbl = catalog.load_table(ident)
    props = dict(tbl.properties)
    raw = props.get(STATE_KEY)
    lsns = []
    if raw:
        try:
            lsns = find_lsns(json.loads(raw))
        except Exception:
            lsns = find_lsns(raw)
    snap = tbl.current_snapshot()
    return {
        "raw": raw,
        "bytes": len(raw.encode()) if raw else 0,
        "lsns": lsns,
        "properties": props,
        "snapshots": len(list(tbl.snapshots())),
        "current_snapshot_id": snap.snapshot_id if snap else None,
    }


def verdict(table_lsns: dict, file_lsn) -> dict:
    """Which tables sit ahead of, behind, or without the file's position.

    `ahead` is the interesting one: a table whose Iceberg commit holds a newer
    position than state.json is the "committed but not recorded" window, and it
    is the sentence the whole measurement is for."""
    file_i = lsn_to_int(file_lsn)
    out = {"agree": True, "ahead": [], "behind": [], "missing": []}
    for ident, lsn in table_lsns.items():
        i = lsn_to_int(lsn)
        if i is None:
            out["missing"].append(ident)
        elif file_i is None or i > file_i:
            out["ahead"].append(ident)
        elif i < file_i:
            out["behind"].append(ident)
    out["agree"] = not (out["ahead"] or out["behind"] or out["missing"])
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", default="olake")
    ap.add_argument("--state", default="/mnt/config/state.json")
    ap.add_argument("--raw", action="store_true", help="print olake_2pc verbatim")
    args = ap.parse_args()

    import cdc_rows

    cat = cdc_rows._catalog()
    file_state = olake_watch.read_state(args.state)
    print(f"state.json      {args.state}")
    print(f"  lsn           {file_state.get('lsn')}")
    print(f"  bytes         {file_state.get('bytes')}")
    if file_state.get("error"):
        print(f"  error         {file_state['error']}")
    print()

    table_lsns = {}
    print(f"{'table':<20} {'2pc bytes':>10} {'snapshots':>10}  lsns in olake_2pc")
    for t in TABLES:
        ident = f"{args.db}.{t}"
        try:
            st = table_state(cat, ident)
        except Exception as exc:
            print(f"{t:<20} {'-':>10} {'-':>10}  ERROR {type(exc).__name__}: {exc}")
            table_lsns[ident] = None
            continue
        table_lsns[ident] = st["lsns"][-1] if st["lsns"] else None
        print(f"{t:<20} {st['bytes']:>10} {st['snapshots']:>10}  {st['lsns']}")
        if args.raw:
            print(f"  {STATE_KEY} = {st['raw']}")
    print()

    v = verdict(table_lsns, file_state.get("lsn"))
    print(f"agree           {v['agree']}")
    for k in ("ahead", "behind", "missing"):
        if v[k]:
            print(f"{k:<15} {', '.join(v[k])}")
    return 0 if v["agree"] else 1


if __name__ == "__main__":
    sys.exit(main())
