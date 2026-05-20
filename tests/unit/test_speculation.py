"""Tests for master.speculation.

Pure logic tests — no K8s, no Manager service. Each test feeds in a
synthetic worker list and a pinned `now`, then asserts which indices
the policy flags as stragglers.
"""
from datetime import datetime, timedelta, timezone

from master.speculation import (
    DEFAULT_PROGRESS_THRESHOLD,
    median,
    stragglers_to_speculate,
)


NOW = datetime(2026, 4, 11, 12, 0, 0, tzinfo=timezone.utc)


def _w(role, index, status, *, started_offset=None, duration=None):
    """Build a worker dict in the shape the Manager would return."""
    started = NOW - timedelta(seconds=started_offset) if started_offset is not None else None
    return {
        "role": role,
        "index": index,
        "status": status,
        "started_at": started,
        "finished_at": None,
        "duration_seconds": duration,
        "error_message": None,
    }


class TestMedian:
    def test_odd(self):
        assert median([1, 2, 3]) == 2
    def test_even(self):
        assert median([1, 2, 3, 4]) == 2.5
    def test_empty(self):
        assert median([]) == 0
    def test_unsorted(self):
        assert median([5, 1, 3]) == 3


class TestThreshold:
    def test_no_speculation_below_progress_threshold(self):
        # 2/4 done = 50%, below the 75% default — even though one
        # running worker is hugely slow.
        workers = [
            _w("mapper", 0, "COMPLETE", duration=10),
            _w("mapper", 1, "COMPLETE", duration=10),
            _w("mapper", 2, "RUNNING", started_offset=600),  # 10 minutes
            _w("mapper", 3, "RUNNING", started_offset=10),
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == []

    def test_speculates_at_progress_threshold(self):
        # 3/4 done = 75% — exactly at the threshold, speculation enabled.
        workers = [
            _w("mapper", 0, "COMPLETE", duration=10),
            _w("mapper", 1, "COMPLETE", duration=10),
            _w("mapper", 2, "COMPLETE", duration=10),
            _w("mapper", 3, "RUNNING", started_offset=600),
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == [3]


class TestStragglerDetection:
    def test_running_worker_below_2x_median_not_a_straggler(self):
        # Median = 100s, running worker is at 150s = 1.5× median.
        workers = [
            _w("mapper", 0, "COMPLETE", duration=100),
            _w("mapper", 1, "COMPLETE", duration=100),
            _w("mapper", 2, "COMPLETE", duration=100),
            _w("mapper", 3, "RUNNING", started_offset=150),
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == []

    def test_running_worker_above_2x_median_is_straggler(self):
        # Median = 100s, running worker at 250s = 2.5× median.
        workers = [
            _w("mapper", 0, "COMPLETE", duration=100),
            _w("mapper", 1, "COMPLETE", duration=100),
            _w("mapper", 2, "COMPLETE", duration=100),
            _w("mapper", 3, "RUNNING", started_offset=250),
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == [3]

    def test_floor_prevents_speculation_on_fast_jobs(self):
        # Median = 5s, running worker at 15s = 3× median, but absolute
        # elapsed (15s) is below the 30s floor, so no speculation. This
        # is the "don't speculate on 200ms workers" guard.
        workers = [
            _w("mapper", 0, "COMPLETE", duration=5),
            _w("mapper", 1, "COMPLETE", duration=5),
            _w("mapper", 2, "COMPLETE", duration=5),
            _w("mapper", 3, "RUNNING", started_offset=15),
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == []

    def test_already_speculated_skipped(self):
        workers = [
            _w("mapper", 0, "COMPLETE", duration=10),
            _w("mapper", 1, "COMPLETE", duration=10),
            _w("mapper", 2, "COMPLETE", duration=10),
            _w("mapper", 3, "RUNNING", started_offset=300),
        ]
        # We already launched a duplicate of mapper 3 in a previous tick.
        result = stragglers_to_speculate(
            workers, "mapper", already_speculated={3}, now=NOW
        )
        assert result == []

    def test_role_isolation(self):
        # Mapper phase done, reducers running with one straggler. The
        # mapper completions must not influence the reducer median.
        workers = [
            _w("mapper", 0, "COMPLETE", duration=5),
            _w("mapper", 1, "COMPLETE", duration=5),
            _w("reducer", 0, "COMPLETE", duration=200),
            _w("reducer", 1, "COMPLETE", duration=200),
            _w("reducer", 2, "COMPLETE", duration=200),
            _w("reducer", 3, "RUNNING", started_offset=500),  # 2.5× reducer median
        ]
        # Asking about mappers: nothing running, no stragglers.
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == []
        # Asking about reducers: index 3 is the straggler.
        assert stragglers_to_speculate(workers, "reducer", now=NOW) == [3]

    def test_iso_string_started_at(self):
        # The Manager serializes timestamps as ISO strings over the wire;
        # the policy should accept both string and datetime forms.
        workers = [
            {"role": "mapper", "index": 0, "status": "COMPLETE",
             "duration_seconds": 100, "started_at": None,
             "finished_at": None, "error_message": None},
            {"role": "mapper", "index": 1, "status": "COMPLETE",
             "duration_seconds": 100, "started_at": None,
             "finished_at": None, "error_message": None},
            {"role": "mapper", "index": 2, "status": "COMPLETE",
             "duration_seconds": 100, "started_at": None,
             "finished_at": None, "error_message": None},
            {"role": "mapper", "index": 3, "status": "RUNNING",
             "duration_seconds": None,
             "started_at": (NOW - timedelta(seconds=300)).isoformat(),
             "finished_at": None, "error_message": None},
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == [3]


class TestEdgeCases:
    def test_empty_workers(self):
        assert stragglers_to_speculate([], "mapper", now=NOW) == []

    def test_no_running_workers(self):
        workers = [
            _w("mapper", 0, "COMPLETE", duration=10),
            _w("mapper", 1, "COMPLETE", duration=10),
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == []

    def test_no_completions_yet(self):
        # All running, no completed worker to base a median on.
        workers = [_w("mapper", i, "RUNNING", started_offset=10) for i in range(4)]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == []

    def test_failed_workers_not_speculated(self):
        # FAILED isn't a straggler — it's a job-level failure handled by
        # the Job's backoffLimit, not by speculation.
        workers = [
            _w("mapper", 0, "COMPLETE", duration=10),
            _w("mapper", 1, "COMPLETE", duration=10),
            _w("mapper", 2, "COMPLETE", duration=10),
            _w("mapper", 3, "FAILED",   duration=5),
        ]
        assert stragglers_to_speculate(workers, "mapper", now=NOW) == []
