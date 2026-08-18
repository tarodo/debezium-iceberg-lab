"""Pure-function tests for the freshness instrument. No stand, no catalog.

These cover the statistics the notes quote. The sampling and sentinel paths need
a running lake and are exercised by the measurements themselves.
"""
import freshness


def test_percentile_of_empty_is_none():
    assert freshness.percentile([], 0.5) is None


def test_percentile_is_nearest_rank():
    """No interpolation: with a dozen samples an interpolated p90 invents
    precision the run does not have."""
    values = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    assert freshness.percentile(values, 0.9) == 10
    assert freshness.percentile(values, 0.0) == 1


def test_percentile_does_not_mutate_input():
    values = [3, 1, 2]
    freshness.percentile(values, 0.5)
    assert values == [3, 1, 2]


def test_percentile_clamps_at_the_top():
    assert freshness.percentile([1, 2, 3], 1.0) == 3


def test_describe_empty():
    assert freshness.describe_values([]) == {"n": 0}


def test_describe_reports_the_distribution():
    s = freshness.describe_values([10, 20, 30])
    assert s["n"] == 3
    assert s["min"] == 10
    assert s["max"] == 30
    assert s["p50"] == 20
    assert s["mean"] == 20


def test_intervals_between_commits():
    assert freshness.intervals([100, 130, 160]) == [30, 30]


def test_intervals_sorts_first():
    """Snapshot timestamps arrive in discovery order, not clock order."""
    assert freshness.intervals([160, 100, 130]) == [30, 30]


def test_intervals_of_a_single_commit_is_empty():
    assert freshness.intervals([100]) == []


def test_format_stats_says_so_when_there_are_no_samples():
    assert "no samples" in freshness.format_stats("x", {"n": 0})


def test_format_stats_renders_the_summary():
    out = freshness.format_stats("age", freshness.describe_values([10.0, 20.0]))
    assert "n=2" in out
    assert "p50=15.0s" in out
