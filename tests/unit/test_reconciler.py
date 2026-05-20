"""Tests for the JobReconciler state machine.

These tests drive `reconcile_once()` directly against an in-memory
SQLite database, with a mocked K8s BatchV1Api client that simulates
child Job state transitions.

The key invariants being tested:
  1. A PENDING job launches its mapper Jobs and moves to MAPPING.
  2. A MAPPING job with all mappers complete launches reducer Jobs
     and moves to REDUCING.
  3. A REDUCING job with all reducers complete moves to COMPLETE.
  4. A job with any failed mapper transitions to FAILED with a
     diagnostic error_message, not stuck in MAPPING forever.
  5. reconcile_once is idempotent under retries — two ticks on the
     same PENDING job don't create two sets of K8s Jobs (the 409
     conflict path handles it).
  6. CANCELLED jobs are never touched by the reconciler.
"""
import sys
import uuid
from unittest.mock import MagicMock

import pytest
from kubernetes.client import ApiException


@pytest.fixture
def reconciler_env(monkeypatch, tmp_path):
    # ---- 1. Postgres-compatible type patches (same dance as test_manager_api)
    for mod in list(sys.modules):
        if mod.startswith("services.manager"):
            sys.modules.pop(mod, None)

    import sqlalchemy.dialects.postgresql as pg
    from sqlalchemy import JSON, String
    from sqlalchemy.types import TypeDecorator

    class _StrUUID(TypeDecorator):
        impl = String(36)
        cache_ok = True
        def __init__(self, *args, **kwargs):
            super().__init__()
        def process_bind_param(self, value, dialect):
            return None if value is None else str(value)
        def process_result_value(self, value, dialect):
            if value is None:
                return None
            if isinstance(value, uuid.UUID):
                return value
            return uuid.UUID(value)

    monkeypatch.setattr(pg, "JSONB", JSON)
    monkeypatch.setattr(pg, "UUID", _StrUUID)

    # ---- 2. Fresh SQLite
    db_path = tmp_path / "test.db"
    monkeypatch.setenv("MANAGER_DATABASE_URL", f"sqlite:///{db_path}")
    monkeypatch.setenv("MR_NAMESPACE", "test")
    monkeypatch.setenv("MR_WORKER_IMAGE", "mr-worker:test")
    monkeypatch.setenv("MR_MANAGER_URL", "http://test-manager")
    monkeypatch.setenv("SFS_ENDPOINT", "x")
    monkeypatch.setenv("SFS_ACCESS_KEY", "x")
    monkeypatch.setenv("SFS_SECRET_KEY", "x")

    from services.manager.database import Base, engine, SessionLocal
    from services.manager import models as _m  # noqa: F401  registers tables
    Base.metadata.create_all(bind=engine)

    # ---- 3. Mock K8s batch client
    fake_batch = MagicMock()
    fake_batch._jobs = {}      # name -> status ('running'|'succeeded'|'failed')
    fake_batch._created = []   # history of create calls

    def fake_create(*, namespace, body):
        name = body.metadata.name
        if name in fake_batch._jobs:
            raise ApiException(status=409)
        fake_batch._jobs[name] = "running"
        fake_batch._created.append(name)
    fake_batch.create_namespaced_job.side_effect = fake_create

    def fake_read_status(*, name, namespace):
        if name not in fake_batch._jobs:
            raise ApiException(status=404)
        state = fake_batch._jobs[name]
        k8s_job = MagicMock()
        cond = MagicMock()
        if state == "succeeded":
            cond.type, cond.status = "Complete", "True"
            k8s_job.status.conditions = [cond]
        elif state == "failed":
            cond.type, cond.status = "Failed", "True"
            k8s_job.status.conditions = [cond]
        else:
            k8s_job.status.conditions = []
        return k8s_job
    fake_batch.read_namespaced_job_status.side_effect = fake_read_status

    # ---- 4. Reconciler wired to the fakes
    from services.manager.reconciler import JobReconciler
    reconciler = JobReconciler(
        session_factory=SessionLocal,
        batch_client_factory=lambda: fake_batch,
        namespace="test",
        worker_image="mr-worker:test",
        intermediate_bucket="mr-intermediate",
    )

    yield {
        "reconciler": reconciler,
        "batch": fake_batch,
        "SessionLocal": SessionLocal,
        "models": _m,
    }


def _seed_job(SessionLocal, models, *, num_mappers=2, num_reducers=2, status="PENDING"):
    with SessionLocal() as db:
        job = models.Job(
            user_id=uuid.uuid4(),
            status=status,
            num_mappers=num_mappers,
            num_reducers=num_reducers,
            input_bucket="b", input_path="in",
            mapper_path="m.py", reducer_path="r.py",
            output_path="out",
        )
        db.add(job)
        db.flush()  # assign job.id so the checkpoint FK is satisfied
        db.add(models.Checkpoint(job_id=job.id))
        db.commit()
        db.refresh(job)
        return job.id


class TestReconciler:
    def test_pending_launches_mappers_and_moves_to_mapping(self, reconciler_env):
        r = reconciler_env["reconciler"]
        batch = reconciler_env["batch"]
        job_id = _seed_job(
            reconciler_env["SessionLocal"], reconciler_env["models"],
            num_mappers=3, num_reducers=2,
        )
        r.reconcile_once()

        # 3 mapper Jobs created, named mapper-{id}-{i}.
        mapper_names = {n for n in batch._created if n.startswith("mapper-")}
        assert mapper_names == {f"mapper-{job_id}-{i}" for i in range(3)}

        # Job row advanced to MAPPING.
        with reconciler_env["SessionLocal"]() as db:
            job = db.get(reconciler_env["models"].Job, job_id)
            assert job.status == "MAPPING"

    def test_idempotent_across_ticks(self, reconciler_env):
        """Two ticks in PENDING wouldn't happen in practice (first tick
        moves to MAPPING), but if the Manager crashed mid-tick and
        another replica re-entered PENDING logic, the 409 path must
        prevent duplicate K8s Job creation."""
        r = reconciler_env["reconciler"]
        batch = reconciler_env["batch"]
        job_id = _seed_job(
            reconciler_env["SessionLocal"], reconciler_env["models"],
        )
        r.reconcile_once()
        initial_count = len(batch._created)
        # Force the job back to PENDING to simulate a racing replica.
        with reconciler_env["SessionLocal"]() as db:
            job = db.get(reconciler_env["models"].Job, job_id)
            job.status = "PENDING"
            db.commit()
        r.reconcile_once()
        # No new Jobs created — fake_create raises 409 and the
        # reconciler swallows it.
        assert len(batch._created) == initial_count

    def test_all_mappers_complete_advances_to_reducing(self, reconciler_env):
        r = reconciler_env["reconciler"]
        batch = reconciler_env["batch"]
        job_id = _seed_job(
            reconciler_env["SessionLocal"], reconciler_env["models"],
            num_mappers=2, num_reducers=2,
        )
        r.reconcile_once()
        # Simulate both mappers succeeding.
        for name in list(batch._jobs):
            batch._jobs[name] = "succeeded"
        r.reconcile_once()

        # Reducer Jobs created.
        reducer_names = {n for n in batch._created if n.startswith("reducer-")}
        assert reducer_names == {f"reducer-{job_id}-{i}" for i in range(2)}

        # Job is now REDUCING.
        with reconciler_env["SessionLocal"]() as db:
            job = db.get(reconciler_env["models"].Job, job_id)
            assert job.status == "REDUCING"

    def test_all_reducers_complete_moves_to_complete(self, reconciler_env):
        r = reconciler_env["reconciler"]
        batch = reconciler_env["batch"]
        job_id = _seed_job(
            reconciler_env["SessionLocal"], reconciler_env["models"],
        )
        r.reconcile_once()
        for name in list(batch._jobs):
            batch._jobs[name] = "succeeded"
        r.reconcile_once()  # -> REDUCING
        for name in [n for n in batch._jobs if n.startswith("reducer-")]:
            batch._jobs[name] = "succeeded"
        r.reconcile_once()  # -> COMPLETE

        with reconciler_env["SessionLocal"]() as db:
            job = db.get(reconciler_env["models"].Job, job_id)
            assert job.status == "COMPLETE"

    def test_failed_mapper_fails_the_job(self, reconciler_env):
        r = reconciler_env["reconciler"]
        batch = reconciler_env["batch"]
        job_id = _seed_job(
            reconciler_env["SessionLocal"], reconciler_env["models"],
            num_mappers=2,
        )
        r.reconcile_once()
        mapper_names = [n for n in batch._jobs if n.startswith("mapper-")]
        batch._jobs[mapper_names[0]] = "succeeded"
        batch._jobs[mapper_names[1]] = "failed"
        r.reconcile_once()

        with reconciler_env["SessionLocal"]() as db:
            job = db.get(reconciler_env["models"].Job, job_id)
            assert job.status == "FAILED"
            assert job.error_message and "mapper" in job.error_message

    def test_cancelled_job_not_touched(self, reconciler_env):
        r = reconciler_env["reconciler"]
        batch = reconciler_env["batch"]
        job_id = _seed_job(
            reconciler_env["SessionLocal"], reconciler_env["models"],
            status="CANCELLED",
        )
        r.reconcile_once()
        assert batch._created == []  # nothing created
        with reconciler_env["SessionLocal"]() as db:
            job = db.get(reconciler_env["models"].Job, job_id)
            assert job.status == "CANCELLED"  # unchanged

    def test_worker_status_rows_stamped(self, reconciler_env):
        r = reconciler_env["reconciler"]
        batch = reconciler_env["batch"]
        job_id = _seed_job(
            reconciler_env["SessionLocal"], reconciler_env["models"],
            num_mappers=2, num_reducers=1,
        )
        r.reconcile_once()  # launch mappers
        # worker_status rows exist for both mappers, in RUNNING.
        with reconciler_env["SessionLocal"]() as db:
            rows = db.query(reconciler_env["models"].WorkerStatus).filter_by(
                job_id=job_id, role="mapper",
            ).all()
            assert len(rows) == 2
            assert all(w.status == "RUNNING" for w in rows)
            assert all(w.started_at is not None for w in rows)
            assert all(w.finished_at is None for w in rows)

        # Simulate both succeeding, reconcile.
        for name in list(batch._jobs):
            batch._jobs[name] = "succeeded"
        r.reconcile_once()

        with reconciler_env["SessionLocal"]() as db:
            rows = db.query(reconciler_env["models"].WorkerStatus).filter_by(
                job_id=job_id, role="mapper",
            ).all()
            assert all(w.status == "COMPLETE" for w in rows)
            assert all(w.finished_at is not None for w in rows)
