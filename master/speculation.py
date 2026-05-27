"""Straggler-detection policy for speculative execution.

Pulled out of the Master into its own module so the policy is unit-
testable in isolation — no K8s, no SFS, no clocks. The Master calls
`stragglers_to_speculate()` with a snapshot of worker rows and the
function returns the list of (role, index) tuples that should be
duplicated.

Algorithm (cribbed from Hadoop and Spark, simplified):

  1. Don't speculate until "enough" workers have finished. Otherwise
     we have no median to compare against and we'd duplicate everything.
     Threshold: at least 75% of workers in the phase have completed.
  2. Compute the median elapsed time of the COMPLETE workers in this
     phase.
  3. For each still-RUNNING worker, compute its elapsed time. If it's
     greater than `slow_multiplier × median` AND greater than a small
     absolute floor (so we don't speculate on 200ms workers because
     one took 600ms), the worker is a straggler and gets duplicated.
  4. Don't speculate on a worker that already has a speculative copy
     in flight — caller tracks `already_speculated`.

The Master never speculates on COMPLETE or FAILED workers. FAILED is
a separate concern handled by Job backoffLimit.
"""
from datetime import datetime, timezone
from typing import List, Optional, Set, Tuple


# Tunables. Public so tests can monkey with them via kwargs rather than
# patching module-level constants.
DEFAULT_PROGRESS_THRESHOLD = 0.75   # 75% complete before we start speculating
DEFAULT_SLOW_MULTIPLIER = 2.0       # 2× median elapsed = straggler
DEFAULT_MIN_ELAPSED_SECONDS = 30.0  # don't speculate on workers <30s old


def _elapsed(started: datetime, now: datetime) -> float:
    if started is None:
        return 0.0
    if started.tzinfo is None:
        started = started.replace(tzinfo=timezone.utc)
    return (now - started).total_seconds()


def median(values: List[float]) -> float:
    """Plain median, no statistics import. Empty list -> 0."""
    if not values:
        return 0.0
    s = sorted(values)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return s[mid]
    return (s[mid - 1] + s[mid]) / 2.0


def stragglers_to_speculate(
    workers: List[dict],
    role: str,
    *,
    already_speculated: Optional[Set[int]] = None,
    now: Optional[datetime] = None,
    progress_threshold: float = DEFAULT_PROGRESS_THRESHOLD,
    slow_multiplier: float = DEFAULT_SLOW_MULTIPLIER,
    min_elapsed_seconds: float = DEFAULT_MIN_ELAPSED_SECONDS,
) -> List[int]:
    """Return the worker indices in `role` that should be speculated.

    `workers` is a list of dicts in the shape returned by the Manager's
    GET /manager/jobs/{id}/workers endpoint — each has at least
    {role, index, status, started_at, finished_at, duration_seconds}.

    `now` defaults to UTC now; tests pin it to a known value.

    Returns indices in ascending order. Empty list means "no action".
    """
    already_speculated = already_speculated or set()
    now = now or datetime.now(timezone.utc)

    in_phase = [w for w in workers if w.get("role") == role]
    if not in_phase:
        return []

    completed = [w for w in in_phase if w["status"] == "COMPLETE"]
    progress = len(completed) / len(in_phase)
    if progress < progress_threshold:
        return []

    # Median elapsed of the workers we already have data for.
    finished_durations = [
        w["duration_seconds"] for w in completed
        if w.get("duration_seconds") is not None
    ]
    if not finished_durations:
        return []
    threshold = max(
        slow_multiplier * median(finished_durations),
        min_elapsed_seconds,
    )

    out: List[int] = []
    for w in in_phase:
        if w["status"] != "RUNNING":
            continue
        idx = w["index"]
        if idx in already_speculated:
            continue
        started = w.get("started_at")
        if started is None:
            continue
        if isinstance(started, str):
            # The Manager serializes timestamps as ISO strings; tolerate
            # both that and real datetime objects so the test fixture
            # can pass either.
            started = datetime.fromisoformat(started.replace("Z", "+00:00"))
        elapsed = _elapsed(started, now)
        if elapsed >= threshold:
            out.append(idx)

    return sorted(out)
