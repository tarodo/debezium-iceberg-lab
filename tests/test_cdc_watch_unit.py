"""Pure-function tests for the one-clock watcher.

The Flink CDC cell quotes three reductions from it: which job a tick is about,
the per-slot spread (never summed across the four slots), and the checkpoint
deltas over a window. Each is small and each would mislead quietly if wrong.
"""
import cdc_watch as cw


def test_pick_job_prefers_a_live_job_over_a_newer_finished_one():
    jobs = [
        {"jid": "old-running", "state": "RUNNING", "start-time": 100},
        {"jid": "new-canceled", "state": "CANCELED", "start-time": 200},
    ]
    assert cw.pick_job(jobs)["jid"] == "old-running"


def test_pick_job_takes_the_newest_live_job_when_two_are_live():
    jobs = [
        {"jid": "a", "state": "RESTARTING", "start-time": 100},
        {"jid": "b", "state": "RUNNING", "start-time": 300},
    ]
    assert cw.pick_job(jobs)["jid"] == "b"


def test_pick_job_falls_back_to_the_newest_terminal_job():
    jobs = [
        {"jid": "a", "state": "FAILED", "start-time": 100},
        {"jid": "b", "state": "CANCELED", "start-time": 300},
    ]
    assert cw.pick_job(jobs)["jid"] == "b"
    assert cw.pick_job([]) is None


def _tick(at, slots, completed, failed, restarts=0, job="j1", state="RUNNING"):
    return {
        "at": at,
        "pg": {"slots": slots, "pg_wal_bytes": 0, "walsenders": len(slots), "relfrozenxid_age": {}},
        "flink": {"job_id": job, "job_state": state, "num_restarts": restarts,
                  "counts": {"completed": completed, "failed": failed, "in_progress": 0,
                             "restored": 0, "total": completed + failed},
                  "latest_completed": {"id": completed, "end_to_end_duration": 400}},
    }


def _slot(name, flush, restart, xmin, active=True):
    return {"slot_name": name, "flush_lag_bytes": flush, "restart_lag_bytes": restart,
            "catalog_xmin_age": xmin, "active": active}


def test_per_slot_stats_keeps_slots_apart_and_never_sums():
    ticks = [
        _tick(0, [_slot("flinkcdc_a", 100, 200, 10), _slot("flinkcdc_b", 1000, 2000, 300, active=False)], 1, 0),
        _tick(10, [_slot("flinkcdc_a", 300, 400, 30), _slot("flinkcdc_b", 1000, 2000, 300, active=False)], 2, 0),
    ]
    s = cw.per_slot_stats(ticks)
    assert set(s) == {"flinkcdc_a", "flinkcdc_b"}
    assert s["flinkcdc_a"]["flush_lag_bytes"] == {"n": 2, "min": 100, "p50": 300, "p90": 300, "max": 300}
    assert s["flinkcdc_a"]["catalog_xmin_age"]["max"] == 30
    assert s["flinkcdc_b"]["catalog_xmin_age"]["max"] == 300
    assert s["flinkcdc_a"]["active_ticks"] == 2 and s["flinkcdc_b"]["active_ticks"] == 0


def test_checkpoint_stats_reports_deltas_within_one_job():
    ticks = [_tick(0, [], 10, 0, restarts=0), _tick(10, [], 12, 1, restarts=2)]
    cs = cw.checkpoint_stats(ticks)
    assert cs["completed_delta"] == 2
    assert cs["failed_delta"] == 1
    assert cs["restarts_delta"] == 2
    assert cs["states"] == {"RUNNING": 2}


def test_checkpoint_stats_refuses_to_subtract_across_two_jobs():
    """A resubmitted job starts its counters at zero; a delta across job ids is
    not a number, and the summary must say so rather than print a negative."""
    ticks = [_tick(0, [], 40, 0, job="j1"), _tick(10, [], 1, 0, job="j2")]
    cs = cw.checkpoint_stats(ticks)
    assert cs["completed_delta"] is None
    assert cs["job_ids"] == ["j1", "j2"]


def test_recovery_timeline_measures_each_slot_from_the_moment_the_lake_returned():
    """Two slots, the lake back at t=100: one recovers flush at +20 and xmin at
    +40, the other never recovers xmin inside the window. Peaks are over the
    whole window, including before the lake returned."""
    ticks = [
        _tick(90,  [_slot("flinkcdc_a", 2_000_000, 0, 300, active=False), _slot("flinkcdc_b", 2_500_000, 0, 310, active=False)], 9, 0, state="RESTARTING"),
        _tick(110, [_slot("flinkcdc_a", 2_100_000, 0, 310, active=True),  _slot("flinkcdc_b", 2_600_000, 0, 320, active=False)], 9, 0),
        _tick(120, [_slot("flinkcdc_a", 10_000, 0, 320, active=True),     _slot("flinkcdc_b", 2_700_000, 0, 330, active=True)], 10, 0),
        _tick(140, [_slot("flinkcdc_a", 20_000, 0, 12, active=True),      _slot("flinkcdc_b", 30_000, 0, 340, active=True)], 11, 0),
    ]
    r = cw.recovery_timeline(ticks, down=0, back=100)
    a, b = r["slots"]["flinkcdc_a"], r["slots"]["flinkcdc_b"]
    assert (a["active_after_s"], a["flush_ok_after_s"], a["xmin_ok_after_s"]) == (10, 20, 40)
    assert (b["active_after_s"], b["flush_ok_after_s"], b["xmin_ok_after_s"]) == (20, 40, None)
    assert a["peak_flush_lag_bytes"] == 2_100_000 and b["peak_catalog_xmin_age"] == 340
    assert r["running_after_s"] == 10


def test_format_tick_shows_every_slot_and_an_unreachable_side():
    t = _tick(0, [_slot("flinkcdc_customers", 2048, 4096, 30), _slot("flinkcdc_orders", 0, 0, 1, active=False)], 3, 0)
    line = cw.format_tick(t)
    assert "customers f=2k x=30 A" in line
    assert "orders f=0k x=1 -" in line
    assert "cp ok=3 fail=0" in line
    t["flink"] = {"error": "URLError: refused"}
    assert "flink=UNREACHABLE" in cw.format_tick(t)
    t["pg"] = {"error": "OperationalError: refused"}
    assert "pg=UNREACHABLE" in cw.format_tick(t)
