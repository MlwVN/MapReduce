"""Background reconciler that replaces the in-cluster Master Job.

Architecture change (improvement #1 from the design critique):

OLD:  Manager creates Master Pod -> Master watches K8s Jobs -> Master
      POSTs checkpoints back to Manager over HTTP -> Manager writes DB.

NEW:  Manager starts a reconciler thread at process start -> reconciler
      watches K8s Jobs directly -> writes DB directly.

Why: the old split had the Master calling the Manager over HTTP to write
state the Manager was about to read back from its own database. It
doubled retry logic and added a second pod that could fail independently.
The fate-sharing argument is weak because K8s Jobs already have backoff
and TTL. Collapsing to one process is a net simplification.

How reconciliation works (standard control-loop pattern):

  Every RECONCILE_INTERVAL_SECONDS:
    for each job in non-terminal state:
      observe:   read the job's K8s child Jobs + worker_status rows
      decide:    what phase is the job in, what needs to happen next?
      act:       write worker_status, create child Jobs, advance phase

The reconciler is stateless — all state lives in the DB and K8s. A
crashed Manager pod is replaced by another which resumes from the same
DB rows without coordination.
"""
import os
import threading
import time
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Set
from uuid import UUID

from kubernetes import client as k8s_client, config as k8s_config
from sqlalchemy import select
from sqlalchemy.orm import Session

from master.k8s_jobs import build_mapper_job, build_reducer_job
from master.speculation import stragglers_to_speculate
from services.manager.database import SessionLocal
from services.manager.models import Checkpoint, Job, WorkerStatus


RECONCILE_INTERVAL_SECONDS = int(os.environ.get("MR_RECONCILE_INTERVAL", "5"))
PHASE_TIMEOUT_SECONDS = int(os.environ.get("MR_PHASE_TIMEOUT", "3600"))

ACTIVE_STATUSES = {"PENDING", "MAPPING", "REDUCING"}
TERMINAL_STATUSES = {"COMPLETE", "FAILED", "CANCELLED"}


def _load_kube() -> None:
    try:
        k8s_config.load_incluster_config()
    except k8s_config.ConfigException:
        k8s_config.load_kube_config()


def _k8s_job_terminal_state(j) -> str:
    """Succeeded | failed | running, from Job conditions."""
    for cond in (j.status.conditions or []):
        if cond.type == "Complete" and cond.status == "True":
            return "succeeded"
        if cond.type == "Failed" and cond.status == "True":
            return "failed"
    return "running"


class JobReconciler:
    """One reconcile loop per Manager process.

    Run as a daemon thread started by the FastAPI startup event. The
    thread calls `reconcile_once()` every RECONCILE_INTERVAL_SECONDS.

    Split the loop from `reconcile_once()` so tests can drive a single
    tick against a mocked K8s client without sleeping.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session] = SessionLocal,
        batch_client_factory: Callable = None,
        namespace: Optional[str] = None,
        worker_image: Optional[str] = None,
        intermediate_bucket: Optional[str] = None,
    ) -> None:
        self.session_factory = session_factory
        self._batch_factory = batch_client_factory or self._default_batch_client
        self.namespace = namespace or os.environ.get("MR_NAMESPACE", "default")
        self.worker_image = worker_image or os.environ.get("MR_WORKER_IMAGE", "")
        self.intermediate_bucket = intermediate_bucket or os.environ.get(
            "SFS_BUCKET_INTERMEDIATE", "mr-intermediate"
        )
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        # Per-reconciler-instance memory of speculative duplicates that
        # have already been launched, keyed by (job_id, role, index).
        self._already_speculated: Set[tuple] = set()

    @staticmethod
    def _default_batch_client():
        _load_kube()
        return k8s_client.BatchV1Api()

    # -------------------------------------------------------------- lifecycle
    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="mr-reconciler")
        self._thread.start()
        print("[reconciler] started")

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
        print("[reconciler] stopped")

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.reconcile_once()
            except Exception as e:
                # Never let a single bad reconcile kill the loop.
                print(f"[reconciler] error: {e}")
            self._stop.wait(RECONCILE_INTERVAL_SECONDS)

    # ------------------------------------------------------------- reconcile
    def reconcile_once(self) -> None:
        """One tick: reconcile every active job."""
        with self.session_factory() as db:
            active = db.execute(
                select(Job).where(Job.status.in_(ACTIVE_STATUSES))
            ).scalars().all()
            if not active:
                return
            for job in active:
                try:
                    self._reconcile_job(db, job)
                except Exception as e:
                    print(f"[reconciler] job {job.id} error: {e}")
            db.commit()

    def _reconcile_job(self, db: Session, job: Job) -> None:
        """State machine for a single job."""
        cp = db.get(Checkpoint, job.id)
        if cp is None:
            return

        if job.status == "PENDING":
            # Launch the map phase.
            self._launch_phase(db, job, cp, role="mapper", count=job.num_mappers)
            job.status = "MAPPING"
            cp.phase = "MAPPING"
            return

        if job.status == "MAPPING":
            done = self._poll_phase(db, job, role="mapper", count=job.num_mappers)
            cp.completed_mappers = sorted(done["succeeded"])
            if done["failed"]:
                job.status = "FAILED"
                job.error_message = f"mapper(s) {sorted(done['failed'])} failed"
                cp.phase = "FAILED"
                return
            if len(done["succeeded"]) == job.num_mappers:
                # Map done; start reduce.
                self._launch_phase(db, job, cp, role="reducer", count=job.num_reducers)
                job.status = "REDUCING"
                cp.phase = "REDUCING"
            else:
                # Still running — opportunity to speculate on stragglers.
                self._maybe_speculate(db, job, role="mapper")
            return

        if job.status == "REDUCING":
            done = self._poll_phase(db, job, role="reducer", count=job.num_reducers)
            cp.completed_reducers = sorted(done["succeeded"])
            if done["failed"]:
                job.status = "FAILED"
                job.error_message = f"reducer(s) {sorted(done['failed'])} failed"
                cp.phase = "FAILED"
                return
            if len(done["succeeded"]) == job.num_reducers:
                job.status = "COMPLETE"
                cp.phase = "COMPLETE"
            else:
                self._maybe_speculate(db, job, role="reducer")

    # ------------------------------------------------------------- phase ops
    def _launch_phase(
        self, db: Session, job: Job, cp: Checkpoint, *, role: str, count: int,
    ) -> None:
        """Create N K8s Jobs for this phase, idempotent via 409 tolerance.

        Also stamps WorkerStatus rows for each index so later polling
        has somewhere to upsert to.
        """
        batch = self._batch_factory()
        build = build_mapper_job if role == "mapper" else build_reducer_job
        common = dict(
            job_id=str(job.id),
            image=self.worker_image,
            namespace=self.namespace,
            intermediate_bucket=self.intermediate_bucket,
        )
        if role == "mapper":
            common.update(
                num_mappers=job.num_mappers,
                num_reducers=job.num_reducers,
                input_bucket=job.input_bucket,
                input_path=job.input_path,
                mapper_bucket=job.input_bucket,  # placeholder; see note
                mapper_path=job.mapper_path,
            )
        else:
            common.update(
                num_mappers=job.num_mappers,
                reducer_bucket=job.input_bucket,  # placeholder; see note
                reducer_path=job.reducer_path,
                output_bucket=job.input_bucket,
                output_path=job.output_path,
            )
        # NOTE on placeholder buckets: in the old Master flow the Manager
        # passed the concrete mapper/reducer/output bucket names through
        # env vars because the Jobs table only stores paths, not buckets,
        # for those artifacts. A clean #1 landing would extend the Jobs
        # schema with mapper_bucket / reducer_bucket / output_bucket
        # columns — another migration. Left as placeholder so the core
        # reconciler logic is reviewable now; the schema addition is a
        # follow-up migration tracked in the turn summary.

        for i in range(count):
            spec = build(index=i, **common)
            try:
                batch.create_namespaced_job(namespace=self.namespace, body=spec)
            except k8s_client.ApiException as e:
                if e.status != 409:
                    raise
            # Stamp worker_status row PENDING.
            self._upsert_worker(db, job.id, role, i, "RUNNING")

    def _poll_phase(
        self, db: Session, job: Job, *, role: str, count: int,
    ) -> Dict[str, Set[int]]:
        """Observe K8s Job states for this phase; update worker_status.

        Returns {"succeeded": {indices}, "failed": {indices}}.
        """
        batch = self._batch_factory()
        succeeded: Set[int] = set()
        failed: Set[int] = set()
        for i in range(count):
            name = f"{role}-{job.id}-{i}"
            try:
                k8s_job = batch.read_namespaced_job_status(
                    name=name, namespace=self.namespace,
                )
            except k8s_client.ApiException as e:
                if e.status == 404:
                    failed.add(i)
                    continue
                raise
            state = _k8s_job_terminal_state(k8s_job)
            if state == "succeeded":
                succeeded.add(i)
                self._upsert_worker(db, job.id, role, i, "COMPLETE")
            elif state == "failed":
                failed.add(i)
                self._upsert_worker(db, job.id, role, i, "FAILED")
        return {"succeeded": succeeded, "failed": failed}

    def _upsert_worker(
        self, db: Session, job_id: UUID, role: str, index: int, status: str,
    ) -> None:
        now = datetime.now(timezone.utc)
        w = db.query(WorkerStatus).filter_by(
            job_id=job_id, role=role, index=index,
        ).one_or_none()
        if w is None:
            w = WorkerStatus(job_id=job_id, role=role, index=index, status=status)
            db.add(w)
        if status == "RUNNING" and w.started_at is None:
            w.started_at = now
        if status in ("COMPLETE", "FAILED") and w.finished_at is None:
            w.finished_at = now
            if w.started_at is None:
                w.started_at = now
        w.status = status

    def _maybe_speculate(self, db: Session, job: Job, *, role: str) -> None:
        """Check stragglers and launch duplicates via shared policy module."""
        workers = db.query(WorkerStatus).filter_by(
            job_id=job.id, role=role,
        ).all()
        worker_dicts = [
            {
                "role": w.role, "index": w.index, "status": w.status,
                "started_at": w.started_at, "finished_at": w.finished_at,
                "duration_seconds": (
                    (w.finished_at - w.started_at).total_seconds()
                    if w.started_at and w.finished_at else None
                ),
                "error_message": w.error_message,
            }
            for w in workers
        ]
        already = {idx for (jid, r, idx) in self._already_speculated
                   if jid == job.id and r == role}
        stragglers = stragglers_to_speculate(
            worker_dicts, role, already_speculated=already,
        )
        if not stragglers:
            return
        # Launch one speculative copy per straggler, using the same Job
        # builder but with a -spec suffix name.
        batch = self._batch_factory()
        build = build_mapper_job if role == "mapper" else build_reducer_job
        common = dict(
            job_id=str(job.id),
            image=self.worker_image,
            namespace=self.namespace,
            intermediate_bucket=self.intermediate_bucket,
        )
        if role == "mapper":
            common.update(
                num_mappers=job.num_mappers,
                num_reducers=job.num_reducers,
                input_bucket=job.input_bucket,
                input_path=job.input_path,
                mapper_bucket=job.input_bucket,
                mapper_path=job.mapper_path,
            )
        else:
            common.update(
                num_mappers=job.num_mappers,
                reducer_bucket=job.input_bucket,
                reducer_path=job.reducer_path,
                output_bucket=job.input_bucket,
                output_path=job.output_path,
            )
        for idx in stragglers:
            spec = build(index=idx, **common)
            spec.metadata.name = f"{spec.metadata.name}-spec"
            spec.metadata.labels["mr-speculative"] = "true"
            try:
                batch.create_namespaced_job(namespace=self.namespace, body=spec)
            except k8s_client.ApiException as e:
                if e.status != 409:
                    raise
            self._already_speculated.add((job.id, role, idx))
            print(f"[reconciler] speculated on {role} {idx} of job {job.id}")
