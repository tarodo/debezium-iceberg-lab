"""The metric that would have caught the outage earliest.

`catalog_xmin` age growth rate has no reason to move when everything is healthy:
a transport that keeps confirming its LSN holds the horizon near the current
transaction whatever the load. A sustained rate near 1.0 means the horizon is
standing still while the database advances -- the state a dead sink puts the
source in, visible long before WAL size looks alarming.
"""
import source_metrics as sm


def test_first_observation_has_no_rate():
    h = {}
    assert sm.xmin_age_rate("s", 100, 1000.0, h) is None
    assert h["s"] == (1000.0, 100)


def test_a_healthy_slot_reports_about_zero():
    """A transport that keeps confirming holds the age flat."""
    h = {}
    sm.xmin_age_rate("s", 40, 1000.0, h)
    assert sm.xmin_age_rate("s", 41, 1060.0, h) < 0.05


def test_a_stalled_slot_reports_about_one_per_second():
    """The horizon standing still while the database advances one xid a second."""
    h = {}
    sm.xmin_age_rate("s", 1000, 1000.0, h)
    assert abs(sm.xmin_age_rate("s", 1060, 1060.0, h) - 1.0) < 0.01


def test_recovery_shows_a_large_negative_rate():
    """Dropping the slot released 900k of age in 31s on this stand."""
    h = {}
    sm.xmin_age_rate("s", 900220, 1000.0, h)
    assert sm.xmin_age_rate("s", 217, 1031.0, h) < -1000


def test_zero_or_negative_interval_yields_no_rate():
    h = {}
    sm.xmin_age_rate("s", 10, 1000.0, h)
    assert sm.xmin_age_rate("s", 20, 1000.0, h) is None


def test_slots_are_tracked_independently():
    h = {}
    sm.xmin_age_rate("a", 0, 1000.0, h)
    sm.xmin_age_rate("b", 0, 1000.0, h)
    assert abs(sm.xmin_age_rate("a", 60, 1060.0, h) - 1.0) < 0.01
    assert abs(sm.xmin_age_rate("b", 0, 1060.0, h)) < 0.01
