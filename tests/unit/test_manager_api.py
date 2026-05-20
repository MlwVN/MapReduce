"""Tests for Manager Service list/cancel/status endpoints.

Uses FastAPI TestClient against an in-memory SQLite DB. We patch the
postgres-specific JSONB/UUID types BEFORE the manager modules are
imported so SQLAlchemy builds SQLite-compatible tables.
"""
import sys
import uuid
from typing import List

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def client(monkeypatch, tmp_path):
    # --- 1. Clear any previously-loaded manager modules so a fresh import
    #       picks up the patched types below.
    for mod in list(sys.modules):
        if mod.startswith("services.manager"):
            sys.modules.pop(mod, None)

    # --- 2. Replace postgres-specific column types with SQLite-friendly ones
    #       BEFORE models.py is imported. Using TypeDecorator gives us full
    #       SQLAlchemy compatibility (bind/result processing in WHERE, JOIN,
    #       RETURNING, etc).
    import sqlalchemy.dialects.postgresql as pg
    from sqlalchemy import JSON, String
    from sqlalchemy.types import TypeDecorator

    class _StrUUID(TypeDecorator):
        impl = String(36)
        cache_ok = True

        def __init__(self, *args, **kwargs):
            # Swallow `as_uuid=True` etc.
            super().__init__()

        def process_bind_param(self, value, dialect):
            if value is None:
                return None
            return str(value)

        def process_result_value(self, value, dialect):
            if value is None:
                return None
            if isinstance(value, uuid.UUID):
                return value
            return uuid.UUID(value)

    monkeypatch.setattr(pg, "JSONB", JSON)
    monkeypatch.setattr(pg, "UUID", _StrUUID)

    # --- 3. Env vars point at an on-disk SQLite file (in-memory would be
    #       per-connection). Any scratch path works; tmp_path is isolated.
    db_path = tmp_path / "test.db"
    monkeypatch.setenv("MANAGER_DATABASE_URL", f"sqlite:///{db_path}")
    monkeypatch.setenv("MR_NAMESPACE", "test")
    monkeypatch.setenv("MR_WORKER_IMAGE", "mr-worker:test")
    monkeypatch.setenv("MR_MANAGER_URL", "http://test-manager")
    monkeypatch.setenv("SFS_ENDPOINT", "localhost:9000")
    monkeypatch.setenv("SFS_ACCESS_KEY", "test")
    monkeypatch.setenv("SFS_SECRET_KEY", "test")

    # --- 4. Fresh import. Startup event will run create_all against SQLite.
    import services.manager.main as main_mod

    # --- 5. Stub out external dependencies (SFS + K8s).
    monkeypatch.setattr(main_mod.sfs_admin, "ensure_buckets", lambda: None)
    monkeypatch.setattr(
        main_mod.sfs_admin,
        "allocate_upload",
        lambda kind, uid, fn: ("bucket", f"obj-{kind}", "http://presigned", 3600),
    )
    created: List[str] = []
    deleted: List[str] = []
    monkeypatch.setattr(
        main_mod.k8s_launcher,
        "create_master_job",
        lambda job_id, **kw: (created.append(str(job_id)) or f"master-{job_id.hex}"),
    )
    monkeypatch.setattr(
        main_mod.k8s_launcher,
        "delete_jobs_for",
        lambda job_id, namespace: (deleted.append(str(job_id)) or 3),
    )

    with TestClient(main_mod.app) as c:
        c.created_jobs = created
        c.deleted_jobs = deleted
        yield c


# ------------------------------------------------------------------ helpers
def _create_job(client, user_id: str | None = None) -> dict:
    payload = {
        "user_id": user_id or str(uuid.uuid4()),
        "num_mappers": 2,
        "num_reducers": 3,
        "input_bucket": "b", "input_path": "in.txt",
        "mapper_bucket": "b", "mapper_path": "m.py",
        "reducer_bucket": "b", "reducer_path": "r.py",
        "output_bucket": "b", "output_path": "out",
    }
    r = client.post("/manager/jobs", json=payload)
    assert r.status_code == 201, r.text
    return r.json()


# ================================================================== create
class TestCreate:
    def test_creates_job_and_master(self, client):
        job = _create_job(client)
        assert job["status"] == "PENDING"
        assert job["master_job_name"] is not None
        assert len(client.created_jobs) == 1

    def test_idempotency_key_returns_same_job(self, client):
        """Two POSTs with the same Idempotency-Key share one job row."""
        payload = {
            "user_id": str(uuid.uuid4()),
            "num_mappers": 2, "num_reducers": 3,
            "input_bucket": "b", "input_path": "in.txt",
            "mapper_bucket": "b", "mapper_path": "m.py",
            "reducer_bucket": "b", "reducer_path": "r.py",
            "output_bucket": "b", "output_path": "out",
        }
        headers = {"Idempotency-Key": "abc-123"}
        r1 = client.post("/manager/jobs", json=payload, headers=headers)
        r2 = client.post("/manager/jobs", json=payload, headers=headers)
        assert r1.status_code == 201
        # On the duplicate path FastAPI still returns the response model;
        # both should reference the same row.
        assert r1.json()["id"] == r2.json()["id"]
        # K8s create called once, not twice — this is the key safety win.
        assert len(client.created_jobs) == 1

    def test_idempotency_key_different_keys_different_jobs(self, client):
        payload = {
            "user_id": str(uuid.uuid4()),
            "num_mappers": 2, "num_reducers": 3,
            "input_bucket": "b", "input_path": "in.txt",
            "mapper_bucket": "b", "mapper_path": "m.py",
            "reducer_bucket": "b", "reducer_path": "r.py",
            "output_bucket": "b", "output_path": "out",
        }
        r1 = client.post("/manager/jobs", json=payload, headers={"Idempotency-Key": "k1"})
        r2 = client.post("/manager/jobs", json=payload, headers={"Idempotency-Key": "k2"})
        assert r1.json()["id"] != r2.json()["id"]
        assert len(client.created_jobs) == 2


# ==================================================================== list
class TestList:
    def test_empty(self, client):
        body = client.get("/manager/jobs").json()
        assert body == {"total": 0, "limit": 50, "offset": 0, "items": []}

    def test_filters_by_user(self, client):
        alice = str(uuid.uuid4())
        bob = str(uuid.uuid4())
        _create_job(client, user_id=alice)
        _create_job(client, user_id=alice)
        _create_job(client, user_id=bob)

        body = client.get(f"/manager/jobs?user_id={alice}").json()
        assert body["total"] == 2
        assert all(j["user_id"] == alice for j in body["items"])

    def test_pagination(self, client):
        uid = str(uuid.uuid4())
        for _ in range(5):
            _create_job(client, user_id=uid)
        body = client.get(f"/manager/jobs?user_id={uid}&limit=2&offset=1").json()
        assert body["total"] == 5
        assert body["limit"] == 2
        assert body["offset"] == 1
        assert len(body["items"]) == 2

    def test_filter_by_status(self, client):
        uid = str(uuid.uuid4())
        _create_job(client, user_id=uid)
        _create_job(client, user_id=uid)
        assert client.get(f"/manager/jobs?user_id={uid}&status=PENDING").json()["total"] == 2
        assert client.get(f"/manager/jobs?user_id={uid}&status=COMPLETE").json()["total"] == 0

    def test_newest_first(self, client):
        import time
        uid = str(uuid.uuid4())
        first = _create_job(client, user_id=uid)
        # SQLite CURRENT_TIMESTAMP is only second-accurate. Force a
        # measurable gap so the ORDER BY desc(created_at) is decisive.
        time.sleep(1.1)
        second = _create_job(client, user_id=uid)
        body = client.get(f"/manager/jobs?user_id={uid}").json()
        assert body["items"][0]["id"] == second["id"]
        assert body["items"][1]["id"] == first["id"]


# ================================================================== status
class TestStatus:
    def test_combined_view_on_pending(self, client):
        job = _create_job(client)
        body = client.get(f"/manager/jobs/{job['id']}/status").json()
        assert body["status"] == "PENDING"
        assert body["phase"] == "PENDING"
        assert body["completed_mappers"] == []
        assert body["completed_reducers"] == []
        assert body["num_mappers"] == 2
        assert body["num_reducers"] == 3

    def test_reflects_checkpoint_updates(self, client):
        job = _create_job(client)
        r = client.post(
            f"/manager/jobs/{job['id']}/checkpoint",
            json={"phase": "MAPPING", "status": "MAPPING", "completed_mappers": [0]},
        )
        assert r.status_code == 200
        body = client.get(f"/manager/jobs/{job['id']}/status").json()
        assert body["phase"] == "MAPPING"
        assert body["status"] == "MAPPING"
        assert body["completed_mappers"] == [0]

    def test_404_unknown(self, client):
        r = client.get(f"/manager/jobs/{uuid.uuid4()}/status")
        assert r.status_code == 404


# ================================================================== cancel
class TestCancel:
    def test_cancel_running(self, client):
        job = _create_job(client)
        r = client.delete(f"/manager/jobs/{job['id']}")
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["status"] == "CANCELLED"
        assert body["deleted_k8s_resources"] == 3
        assert client.deleted_jobs[-1] == job["id"]

        after = client.get(f"/manager/jobs/{job['id']}").json()
        assert after["status"] == "CANCELLED"

    def test_cancel_terminal_is_noop(self, client):
        """Cancelling a COMPLETE job should NOT call k8s delete."""
        job = _create_job(client)
        client.post(
            f"/manager/jobs/{job['id']}/checkpoint",
            json={"status": "COMPLETE", "phase": "COMPLETE"},
        )
        client.deleted_jobs.clear()
        body = client.delete(f"/manager/jobs/{job['id']}").json()
        assert body["status"] == "COMPLETE"
        assert body["deleted_k8s_resources"] == 0
        assert client.deleted_jobs == []

    def test_cancel_unknown_404(self, client):
        r = client.delete(f"/manager/jobs/{uuid.uuid4()}")
        assert r.status_code == 404

    def test_checkpoint_post_after_cancel_is_rejected(self, client):
        """If the Master races the cancel, its next checkpoint POST should
        bounce with 409 rather than resurrecting the job."""
        job = _create_job(client)
        client.delete(f"/manager/jobs/{job['id']}")
        r = client.post(
            f"/manager/jobs/{job['id']}/checkpoint",
            json={"completed_mappers": [0, 1]},
        )
        assert r.status_code == 409


# =========================================================== worker_status
class TestWorkerStatus:
    def test_initial_list_is_empty(self, client):
        job = _create_job(client)
        body = client.get(f"/manager/jobs/{job['id']}/workers").json()
        assert body["workers"] == []
        assert body["pending"] == body["running"] == 0
        assert body["complete"] == body["failed"] == 0

    def test_running_then_complete_stamps_timing(self, client):
        job = _create_job(client)
        # Start worker.
        r = client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "mapper", "index": 0, "status": "RUNNING"},
        )
        assert r.status_code == 200
        running = r.json()
        assert running["status"] == "RUNNING"
        assert running["started_at"] is not None
        assert running["finished_at"] is None
        assert running["duration_seconds"] is None

        # Finish it.
        r = client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "mapper", "index": 0, "status": "COMPLETE"},
        )
        done = r.json()
        assert done["status"] == "COMPLETE"
        assert done["finished_at"] is not None
        assert done["duration_seconds"] is not None and done["duration_seconds"] >= 0

    def test_fast_worker_skips_running_state(self, client):
        """A worker that completes between checkpoint pings (so the
        Master never sees a RUNNING transition) still gets a duration —
        we backfill started_at on the COMPLETE write."""
        job = _create_job(client)
        r = client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "mapper", "index": 5, "status": "COMPLETE"},
        )
        body = r.json()
        assert body["started_at"] is not None
        assert body["finished_at"] is not None
        assert body["duration_seconds"] == 0  # backfill case

    def test_failure_records_error_message(self, client):
        job = _create_job(client)
        r = client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={
                "role": "reducer", "index": 2, "status": "FAILED",
                "error_message": "OOM at key 'foo'",
            },
        )
        body = r.json()
        assert body["status"] == "FAILED"
        assert body["error_message"] == "OOM at key 'foo'"

    def test_aggregate_counts(self, client):
        job = _create_job(client)
        # 2 mappers complete, 1 reducer running, 1 reducer failed.
        for i in range(2):
            client.post(
                f"/manager/jobs/{job['id']}/workers",
                json={"role": "mapper", "index": i, "status": "COMPLETE"},
            )
        client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "reducer", "index": 0, "status": "RUNNING"},
        )
        client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "reducer", "index": 1, "status": "FAILED"},
        )
        body = client.get(f"/manager/jobs/{job['id']}/workers").json()
        assert body["complete"] == 2
        assert body["running"] == 1
        assert body["failed"] == 1
        assert len(body["workers"]) == 4
        # Sorted by (role, index): mapper 0, 1, reducer 0, 1.
        assert [(w["role"], w["index"]) for w in body["workers"]] == [
            ("mapper", 0), ("mapper", 1), ("reducer", 0), ("reducer", 1),
        ]

    def test_upsert_safe_under_concurrent_writes(self, client):
        """Two POSTs for the same (role, index) — second wins, no
        duplicate row, no AssertionError on the primary key."""
        job = _create_job(client)
        for status in ("RUNNING", "COMPLETE"):
            client.post(
                f"/manager/jobs/{job['id']}/workers",
                json={"role": "mapper", "index": 0, "status": status},
            )
        body = client.get(f"/manager/jobs/{job['id']}/workers").json()
        assert len(body["workers"]) == 1
        assert body["workers"][0]["status"] == "COMPLETE"

    def test_404_unknown_job(self, client):
        r = client.post(
            f"/manager/jobs/{uuid.uuid4()}/workers",
            json={"role": "mapper", "index": 0, "status": "COMPLETE"},
        )
        assert r.status_code == 404

    def test_409_after_cancel(self, client):
        """Worker reports for a cancelled job bounce with 409, mirroring
        the legacy checkpoint endpoint."""
        job = _create_job(client)
        client.delete(f"/manager/jobs/{job['id']}")
        r = client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "mapper", "index": 0, "status": "COMPLETE"},
        )
        assert r.status_code == 409

    def test_invalid_role_400(self, client):
        job = _create_job(client)
        r = client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "grouper", "index": 0, "status": "COMPLETE"},
        )
        assert r.status_code == 400

    def test_invalid_status_400(self, client):
        job = _create_job(client)
        r = client.post(
            f"/manager/jobs/{job['id']}/workers",
            json={"role": "mapper", "index": 0, "status": "DONE"},
        )
        assert r.status_code == 400
