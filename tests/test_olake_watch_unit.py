"""Pure-function tests for the OLake watcher.

OLake has no API to ask "is a sync running". What it has is a replication slot
whose `active` flag is true for exactly as long as a drain holds it, so the
cycle boundaries are derived, and a derivation is exactly the thing that is easy
to get subtly wrong. These cover the four reductions the note quotes.
"""
import olake_watch as ow


def _pt(at, active, xmin_age, slot="olake_slot"):
    return {"at": at, "slots": [{
        "slot_name": slot, "active": active, "catalog_xmin_age": xmin_age,
        "flush_lag_bytes": None, "restart_lag_bytes": None,
    }]}


def test_slot_points_picks_the_named_slot():
    points = [{"at": 1.0, "slots": [
        {"slot_name": "rw_slot", "active": True, "catalog_xmin_age": 5,
         "flush_lag_bytes": None, "restart_lag_bytes": None},
        {"slot_name": "olake_slot", "active": False, "catalog_xmin_age": 900,
         "flush_lag_bytes": None, "restart_lag_bytes": None},
    ]}]
    got = ow.slot_points(points, "olake_slot")
    assert got == [{"at": 1.0, "active": False, "xmin_age": 900,
                    "flush_lag": None, "restart_lag": None}]


def test_slot_points_skips_ticks_without_the_slot():
    points = [{"at": 1.0, "slots": []}, _pt(2.0, True, 3)]
    assert [p["at"] for p in ow.slot_points(points, "olake_slot")] == [2.0]


def test_cycles_from_active_transitions():
    points = [_pt(0, False, 10), _pt(5, True, 4), _pt(10, True, 4),
              _pt(15, False, 20), _pt(20, True, 5), _pt(25, False, 9)]
    assert ow.cycles(points, "olake_slot") == [
        {"start": 5.0, "end": 15.0, "seconds": 10.0},
        {"start": 20.0, "end": 25.0, "seconds": 5.0},
    ]


def test_cycle_still_open_at_the_end_has_no_duration():
    points = [_pt(0, False, 10), _pt(5, True, 4), _pt(10, True, 4)]
    assert ow.cycles(points, "olake_slot") == [
        {"start": 5.0, "end": None, "seconds": None}
    ]


def test_a_series_that_starts_active_opens_a_cycle_at_its_first_tick():
    points = [_pt(0, True, 4), _pt(5, False, 9)]
    assert ow.cycles(points, "olake_slot") == [
        {"start": 0.0, "end": 5.0, "seconds": 5.0}
    ]


def test_duty_cycle_is_the_fraction_of_active_ticks():
    points = [_pt(0, False, 10), _pt(5, True, 4), _pt(10, False, 8), _pt(15, False, 12)]
    assert ow.duty_cycle(points, "olake_slot") == 0.25


def test_duty_cycle_of_nothing_is_none():
    assert ow.duty_cycle([], "olake_slot") is None


def test_sawtooth_peak_trough_and_rising_rate():
    # age climbs 10 -> 40 over 30 s (1.0/s), drops to 5, climbs again at 1.0/s
    points = [_pt(0, False, 10), _pt(30, False, 40), _pt(60, True, 5), _pt(90, False, 35)]
    got = ow.sawtooth(points, "olake_slot")
    assert got["peak"] == 40
    assert got["trough"] == 5
    assert got["rising_rate"] == 1.0


def test_sawtooth_ignores_the_falling_edge_in_the_rate():
    points = [_pt(0, False, 10), _pt(10, False, 20), _pt(20, True, 1)]
    assert ow.sawtooth(points, "olake_slot")["rising_rate"] == 1.0


def test_sawtooth_of_a_flat_series_has_a_zero_rate():
    points = [_pt(0, True, 7), _pt(10, True, 7)]
    got = ow.sawtooth(points, "olake_slot")
    assert got == {"peak": 7, "trough": 7, "rising_rate": 0.0}


def test_format_point_reports_the_named_slot_not_the_worst_one():
    # debezium's age is far worse than olake_slot's; the printed line must
    # still describe olake_slot, never silently switch to whichever slot is
    # worst on the instance (survival_watch.format_point's worst_slot()).
    point = {
        "at": 1000.0,
        "slots": [
            {"slot_name": "debezium", "active": True, "catalog_xmin_age": 900000,
             "flush_lag_bytes": 1024, "restart_lag_bytes": 1024, "wal_status": "reserved"},
            {"slot_name": "olake_slot", "active": False, "catalog_xmin_age": 47,
             "flush_lag_bytes": 2048, "restart_lag_bytes": 2048, "wal_status": "reserved"},
        ],
        "pg_wal_bytes": 0, "relfrozenxid_age": {}, "vacuum_in_progress": [],
    }
    line = ow.format_point(point, "olake_slot")
    assert "olake_slot active=f" in line
    assert "xmin_age=47" in line
    assert "900000" not in line
    assert "debezium" not in line


def test_format_point_reports_absent_when_the_named_slot_is_missing():
    point = {"at": 1000.0, "slots": [], "pg_wal_bytes": 0,
             "relfrozenxid_age": {}, "vacuum_in_progress": []}
    assert "olake_slot absent" in ow.format_point(point, "olake_slot")


def test_read_state_of_a_missing_file_reports_the_error(tmp_path):
    got = ow.read_state(str(tmp_path / "nope.json"))
    assert "error" in got and got.get("lsn") is None


def test_read_state_extracts_the_global_lsn(tmp_path):
    p = tmp_path / "state.json"
    p.write_text('{"type": "GLOBAL", "global": {"lsn": "0/1A2B3C4D"}, "streams": []}')
    got = ow.read_state(str(p))
    assert got["lsn"] == "0/1A2B3C4D"
    assert got["bytes"] > 0
    assert got["mtime"] is not None
