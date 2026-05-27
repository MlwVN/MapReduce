"""Integration test for the Master's speculation hook factory.

The pure-policy tests in test_speculation.py prove the algorithm flags
the right stragglers. This file proves the hook wired into the Master
actually:

  1. Calls cp.list_workers() each tick.
  2. Builds a K8s Job for each straggler the policy returns.
  3. Renames it with the `-spec` suffix and `mr-speculative=true` label.
  4. Calls batch.create_namespaced_job for the duplicate.
  5. Threads the new job name into the live name_to_idx map so the
     phase's result-accounting can attribute the duplicate's outcome.
  6. Tracks already_speculated so the same straggler isn't duplicated
     twice on consecutive ticks.

Mocks are minimal: a fake cp that returns a canned worker list, a fake
batch with a recording create_namespaced_job, and a tiny build_job
function that mimics the real builder's output shape.
"""
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

from kubernetes import client

from master.main import _make_speculation_hook


NOW = datetime(2026, 4, 11, 12, 0, 0, tzinfo=timezone.utc)


def _fake_build_job(*, index, **kwargs):
    """Mimics build_mapper_job's output: a V1Job with the canonical
    `mapper-{job_id}-{index}` name and the standard label set."""
    name = f"mapper-testjob-{index}"
    labels = {
        "mr-job-id": "testjob",
        "mr-role": "mapper",
        "mr-index": str(index),
    }
    return client.V1Job(
        metadata=client.V1ObjectMeta(name=name, labels=labels),
        spec=client.V1JobSpec(
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels=dict(labels)),
                spec=client.V1PodSpec(containers=[]),
            ),
        ),
    )


def _worker(role, index, status, *, started_offset=None, duration=None):
    started = NOW - timedelta(seconds=started_offset) if started_offset else None
    return {
        "role": role, "index": index, "status": status,
        "started_at": started.isoformat() if started else None,
        "finished_at": None,
        "duration_seconds": duration,
        "error_message": None,
    }


class TestSpeculationHook:
    def _setup(self, workers):
        cp = MagicMock()
        cp.list_workers.return_value = {"workers": workers}
        batch = MagicMock()
        batch.create_namespaced_job.return_value = None
        name_to_idx = {f"mapper-testjob-{i}": i for i in range(4)}
        hook = _make_speculation_hook(
            "mapper",
            cp=cp, batch=batch, namespace="test",
            build_job=_fake_build_job,
            build_kwargs={},
            name_to_idx=name_to_idx,
            now_fn=lambda: NOW,  # pin clock so elapsed math is deterministic
        )
        return hook, cp, batch, name_to_idx

    def test_no_stragglers_creates_nothing(self):
        # 3/4 done at 100s each, runner at 100s = 1× median, not slow.
        workers = [
            _worker("mapper", 0, "COMPLETE", duration=100),
            _worker("mapper", 1, "COMPLETE", duration=100),
            _worker("mapper", 2, "COMPLETE", duration=100),
            _worker("mapper", 3, "RUNNING", started_offset=100),
        ]
        hook, cp, batch, name_to_idx = self._setup(workers)
        added = hook(set(name_to_idx.keys()))
        assert added == []
        batch.create_namespaced_job.assert_not_called()
        assert "mapper-testjob-3-spec" not in name_to_idx

    def test_straggler_triggers_speculative_job_creation(self):
        # Median 100s, runner at 300s = 3× median, well past floor.
        workers = [
            _worker("mapper", 0, "COMPLETE", duration=100),
            _worker("mapper", 1, "COMPLETE", duration=100),
            _worker("mapper", 2, "COMPLETE", duration=100),
            _worker("mapper", 3, "RUNNING", started_offset=300),
        ]
        hook, cp, batch, name_to_idx = self._setup(workers)
        added = hook(set(name_to_idx.keys()))
        # Hook returned the new spec name.
        assert added == ["mapper-testjob-3-spec"]
        # Spec name registered in name_to_idx so the result accounting
        # can attribute the duplicate's outcome to index 3.
        assert name_to_idx["mapper-testjob-3-spec"] == 3
        # K8s create was called exactly once with a Job named -spec
        # and the speculative label.
        assert batch.create_namespaced_job.call_count == 1
        call = batch.create_namespaced_job.call_args
        created_job = call.kwargs.get("body") or call.args[1]
        assert created_job.metadata.name == "mapper-testjob-3-spec"
        assert created_job.metadata.labels["mr-speculative"] == "true"
        assert (
            created_job.spec.template.metadata.labels["mr-speculative"] == "true"
        )

    def test_straggler_only_speculated_once_across_ticks(self):
        """Two consecutive ticks with the same straggler should only
        result in one K8s Job creation. The hook tracks already_speculated
        in its closure-local state."""
        workers = [
            _worker("mapper", 0, "COMPLETE", duration=100),
            _worker("mapper", 1, "COMPLETE", duration=100),
            _worker("mapper", 2, "COMPLETE", duration=100),
            _worker("mapper", 3, "RUNNING", started_offset=300),
        ]
        hook, cp, batch, name_to_idx = self._setup(workers)
        # First tick: straggler detected, spec job created.
        added1 = hook(set(name_to_idx.keys()))
        assert added1 == ["mapper-testjob-3-spec"]
        assert batch.create_namespaced_job.call_count == 1
        # Second tick: same workers, but already_speculated should
        # prevent a duplicate spec job.
        added2 = hook(set(name_to_idx.keys()))
        assert added2 == []
        assert batch.create_namespaced_job.call_count == 1

    def test_list_workers_failure_does_not_raise(self):
        """If the Manager is briefly unreachable, the hook should log
        and return [], not crash the phase loop."""
        hook, cp, batch, name_to_idx = self._setup([])
        cp.list_workers.side_effect = ConnectionError("manager down")
        added = hook(set())
        assert added == []
        batch.create_namespaced_job.assert_not_called()

    def test_create_409_conflict_is_idempotent(self):
        """If the spec job already exists from a previous Master pod,
        the create call returns 409. The hook should treat that as
        success (the job is the same one, by deterministic naming)."""
        workers = [
            _worker("mapper", 0, "COMPLETE", duration=100),
            _worker("mapper", 1, "COMPLETE", duration=100),
            _worker("mapper", 2, "COMPLETE", duration=100),
            _worker("mapper", 3, "RUNNING", started_offset=300),
        ]
        hook, cp, batch, name_to_idx = self._setup(workers)
        # _create_idempotent in master/main.py catches 409 and continues.
        # Simulate that path.
        from kubernetes.client import ApiException
        batch.create_namespaced_job.side_effect = ApiException(status=409)
        added = hook(set(name_to_idx.keys()))
        # Hook still returned the spec name and registered it.
        assert added == ["mapper-testjob-3-spec"]
        assert "mapper-testjob-3-spec" in name_to_idx
