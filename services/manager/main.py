"""Manager Service FastAPI app.

Internal-facing. Called by:
  - User Service (announce/*, jobs CRUD)
  - Master K8s Job (checkpoint GET/POST)

Endpoints:
  POST   /manager/announce/data
  POST   /manager/announce/mapper
  POST   /manager/announce/reducer
  POST   /manager/jobs
  GET    /manager/jobs                      ← list with filters
  GET    /manager/jobs/{id}                 ← basic
  GET    /manager/jobs/{id}/status          ← jobs + checkpoint combined
  DELETE /manager/jobs/{id}                 ← cancel (NEW)
  GET    /manager/jobs/{id}/checkpoint
  POST   /manager/jobs/{id}/checkpoint
"""
import os
from contextlib import asynccontextmanager
from typing import List, Optional
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from services.manager import k8s_launcher, sfs_admin
from services.manager.database import Base, engine, get_db
from services.manager.models import Checkpoint, Job, WorkerStatus
from services.manager.schemas import (
    AnnounceRequest,
    AnnounceResponse,
    CheckpointResponse,
    CheckpointUpdate,
    JobCreateRequest,
    JobDeleteResponse,
    JobListResponse,
    JobResponse,
    JobStatusResponse,
    WorkerStatusListResponse,
    WorkerStatusResponse,
    WorkerStatusUpdate,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: create tables and ensure SFS buckets. In production you'd
    # run Alembic instead of create_all, but for a student project
    # create_all is fine — both tables are small and rarely change.
    Base.metadata.create_all(bind=engine)
    try:
        sfs_admin.ensure_buckets()
    except Exception as e:
        # Don't crash the service if MinIO isn't up yet.
        print(f"[manager] ensure_buckets failed at startup: {e}")
    yield
    # Shutdown: nothing to clean up — SQLAlchemy handles its own pool.


app = FastAPI(title="MR Manager Service", lifespan=lifespan)


# Statuses considered "already finished" — cancelling these is a no-op on K8s.
TERMINAL_STATUSES = {"COMPLETE", "FAILED", "CANCELLED"}


# ============================================================ helpers
def _presplit_input(
    *, input_bucket: str, input_path: str, num_chunks: int, job_id: str
) -> str:
    """Read the input object once, split into N line-aligned chunks,
    write each chunk back to SFS as `chunks/{job_id}/chunk-{i:05d}`.

    Returns the chunk-prefix that mappers will use to find their chunk.
    Raises on any SFS or splitter error — caller decides whether to
    fall back to legacy mode.
    """
    from common.sfs_client import SFSClient
    from services.manager.splitter import chunk_lines

    sfs = SFSClient()
    text = sfs.get_text(input_bucket, input_path)
    chunks = chunk_lines(text, num_chunks)
    prefix = f"chunks/{job_id}"
    sfs.ensure_bucket(input_bucket)
    for i, chunk in enumerate(chunks):
        sfs.put_text(input_bucket, f"{prefix}/chunk-{i:05d}", chunk)
    return prefix


# ============================================================ announce/*
def _announce(kind, body: AnnounceRequest) -> AnnounceResponse:
    try:
        bucket, obj, url, ttl = sfs_admin.allocate_upload(
            kind, str(body.user_id), body.filename
        )
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"SFS allocation failed: {e}")
    return AnnounceResponse(
        bucket=bucket, object_path=obj, upload_url=url, expires_in=ttl
    )


@app.post("/manager/announce/data", response_model=AnnounceResponse)
def announce_data(body: AnnounceRequest) -> AnnounceResponse:
    return _announce("data", body)


@app.post("/manager/announce/mapper", response_model=AnnounceResponse)
def announce_mapper(body: AnnounceRequest) -> AnnounceResponse:
    return _announce("mapper", body)


@app.post("/manager/announce/reducer", response_model=AnnounceResponse)
def announce_reducer(body: AnnounceRequest) -> AnnounceResponse:
    return _announce("reducer", body)


# ================================================================= create
@app.post("/manager/jobs", response_model=JobResponse, status_code=201)
def create_job(
    body: JobCreateRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    db: Session = Depends(get_db),
) -> JobResponse:
    # Idempotency: if the client supplied an Idempotency-Key and we've
    # seen it before, return the previously-created job instead of
    # making a new one. This makes /manager/jobs safe to retry and lets
    # the Manager Deployment scale past replicas: 1 without two replicas
    # double-creating on the same retried request.
    if idempotency_key:
        existing = db.query(Job).filter(
            Job.idempotency_key == idempotency_key
        ).one_or_none()
        if existing is not None:
            return existing

    job = Job(
        id=uuid4(),
        user_id=body.user_id,
        status="PENDING",
        num_mappers=body.num_mappers,
        num_reducers=body.num_reducers,
        input_bucket=body.input_bucket,
        input_path=body.input_path,
        mapper_path=body.mapper_path,
        reducer_path=body.reducer_path,
        output_path=body.output_path,
        idempotency_key=idempotency_key,
    )
    db.add(job)
    db.add(Checkpoint(job_id=job.id))
    db.commit()
    db.refresh(job)

    # Pre-split the input into N chunks at job creation time, so each
    # mapper later pulls only its own chunk instead of the whole file.
    # This drops total wire traffic from N×input_size to ~input_size.
    #
    # If splitting fails (SFS unavailable, source object missing, etc),
    # we fall back to the legacy "every mapper downloads the whole
    # file" path by leaving chunk_prefix empty. The mapper detects the
    # absence of INPUT_CHUNK_PREFIX at runtime and slices the input
    # itself, exactly as before.
    chunk_prefix = ""
    try:
        chunk_prefix = _presplit_input(
            input_bucket=job.input_bucket,
            input_path=job.input_path,
            num_chunks=job.num_mappers,
            job_id=str(job.id),
        )
        print(f"[manager] pre-split input into {job.num_mappers} chunks at {chunk_prefix}")
    except Exception as e:
        # Splitter is best-effort. Log loudly so operators notice the
        # falloff to legacy mode but don't fail the whole submission.
        print(f"[manager] WARNING: pre-split failed, falling back to legacy mode: {e}")

    try:
        master_name = k8s_launcher.create_master_job(
            job.id,
            namespace=os.environ.get("MR_NAMESPACE", "default"),
            worker_image=os.environ["MR_WORKER_IMAGE"],
            num_mappers=job.num_mappers,
            num_reducers=job.num_reducers,
            input_bucket=job.input_bucket,
            input_path=job.input_path,
            input_chunk_prefix=chunk_prefix,  # NEW
            mapper_bucket=body.mapper_bucket,
            mapper_path=job.mapper_path,
            reducer_bucket=body.reducer_bucket,
            reducer_path=job.reducer_path,
            intermediate_bucket=sfs_admin.BUCKET_INTERMEDIATE,
            output_bucket=body.output_bucket,
            output_path=job.output_path,
            manager_url=os.environ["MR_MANAGER_URL"],
        )
    except Exception as e:
        job.status = "FAILED"
        job.error_message = f"failed to launch master job: {e}"
        db.commit()
        raise HTTPException(status_code=500, detail=str(e))

    job.master_job_name = master_name
    db.commit()
    db.refresh(job)
    return job


# =================================================================== list
@app.get("/manager/jobs", response_model=JobListResponse)
def list_jobs(
    user_id: Optional[UUID] = Query(None, description="filter by owner"),
    status_filter: Optional[str] = Query(None, alias="status"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
) -> JobListResponse:
    """Paginated list of jobs, ordered newest-first.

    Query params:
      - user_id: filter to a specific owner. The User Service ALWAYS
        supplies this from the JWT's `uid` claim. Leaving it unset from
        the Manager-internal caller is intentional — some operator
        tooling may want a global view.
      - status: filter by status value (PENDING, MAPPING, ...).
    """
    q = select(Job)
    cq = select(Job)  # count query

    if user_id is not None:
        q = q.where(Job.user_id == user_id)
        cq = cq.where(Job.user_id == user_id)
    if status_filter is not None:
        q = q.where(Job.status == status_filter)
        cq = cq.where(Job.status == status_filter)

    total = len(db.execute(cq).scalars().all())
    q = q.order_by(desc(Job.created_at)).limit(limit).offset(offset)
    items = db.execute(q).scalars().all()
    return JobListResponse(
        total=total, limit=limit, offset=offset,
        items=[JobResponse.model_validate(j) for j in items],
    )


# ==================================================================== get
@app.get("/manager/jobs/{job_id}", response_model=JobResponse)
def get_job(job_id: UUID, db: Session = Depends(get_db)) -> JobResponse:
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job


@app.get("/manager/jobs/{job_id}/status", response_model=JobStatusResponse)
def get_job_status(job_id: UUID, db: Session = Depends(get_db)) -> JobStatusResponse:
    """Combined jobs + checkpoint view for the CLI `watch` command.

    A single round-trip instead of two — matters when the CLI polls every
    few seconds. The checkpoint row is always present (created in a
    transaction alongside the jobs row) so we treat its absence as a 500.
    """
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    cp = db.get(Checkpoint, job_id)
    if cp is None:
        raise HTTPException(status_code=500, detail="checkpoint row missing")
    return JobStatusResponse(
        id=job.id,
        user_id=job.user_id,
        status=job.status,
        num_mappers=job.num_mappers,
        num_reducers=job.num_reducers,
        master_job_name=job.master_job_name,
        error_message=job.error_message,
        created_at=job.created_at,
        updated_at=job.updated_at,
        phase=cp.phase,
        completed_mappers=list(cp.completed_mappers or []),
        completed_reducers=list(cp.completed_reducers or []),
    )


# ================================================================== cancel
@app.delete("/manager/jobs/{job_id}", response_model=JobDeleteResponse)
def cancel_job(job_id: UUID, db: Session = Depends(get_db)) -> JobDeleteResponse:
    """Cancel a running job.

    Steps:
      1. Mark the jobs row as CANCELLED.
      2. Delete every K8s Job labelled with this job_id. The label
         selector catches the master and all mapper/reducer children in
         one call.
      3. Return the count of K8s resources we asked K8s to delete.

    Idempotent: cancelling an already-terminal job (COMPLETE/FAILED/
    CANCELLED) updates nothing and returns 0 resources deleted.
    """
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")

    if job.status in TERMINAL_STATUSES:
        return JobDeleteResponse(
            id=job.id, status=job.status, deleted_k8s_resources=0
        )

    namespace = os.environ.get("MR_NAMESPACE", "default")
    try:
        deleted = k8s_launcher.delete_jobs_for(job.id, namespace=namespace)
    except Exception as e:
        # Don't leave the DB in an inconsistent state if K8s delete fails
        # halfway. The job is probably still running — surface the error.
        raise HTTPException(
            status_code=502, detail=f"k8s delete failed: {e}"
        )

    job.status = "CANCELLED"
    db.commit()
    db.refresh(job)
    return JobDeleteResponse(
        id=job.id, status=job.status, deleted_k8s_resources=deleted
    )


# ========================================================== checkpoints
@app.get("/manager/jobs/{job_id}/checkpoint", response_model=CheckpointResponse)
def get_checkpoint(job_id: UUID, db: Session = Depends(get_db)) -> CheckpointResponse:
    cp = db.get(Checkpoint, job_id)
    if cp is None:
        raise HTTPException(status_code=404, detail="checkpoint not found")
    return cp


@app.post("/manager/jobs/{job_id}/checkpoint", response_model=CheckpointResponse)
def update_checkpoint(
    job_id: UUID, body: CheckpointUpdate, db: Session = Depends(get_db)
) -> CheckpointResponse:
    cp = db.get(Checkpoint, job_id)
    if cp is None:
        raise HTTPException(status_code=404, detail="checkpoint not found")

    # Refuse to progress a cancelled job. Protects against a racing Master
    # pod that was mid-phase when cancel was issued: if the Manager gets
    # the cancel first, the Master's next checkpoint POST bounces.
    parent = db.get(Job, job_id)
    if parent is not None and parent.status == "CANCELLED":
        raise HTTPException(status_code=409, detail="job is cancelled")

    if body.phase is not None:
        cp.phase = body.phase
    if body.completed_mappers is not None:
        cp.completed_mappers = body.completed_mappers
    if body.completed_reducers is not None:
        cp.completed_reducers = body.completed_reducers

    if body.status is not None or body.error_message is not None:
        if parent is not None:
            if body.status is not None:
                parent.status = body.status
            if body.error_message is not None:
                parent.error_message = body.error_message

    db.commit()
    db.refresh(cp)
    return cp


# ======================================================== worker_status
def _to_worker_response(w: WorkerStatus) -> WorkerStatusResponse:
    duration = None
    if w.started_at and w.finished_at:
        duration = (w.finished_at - w.started_at).total_seconds()
    return WorkerStatusResponse(
        job_id=w.job_id, role=w.role, index=w.index, status=w.status,
        started_at=w.started_at, finished_at=w.finished_at,
        duration_seconds=duration, error_message=w.error_message,
        updated_at=w.updated_at,
    )


@app.post(
    "/manager/jobs/{job_id}/workers", response_model=WorkerStatusResponse
)
def update_worker_status(
    job_id: UUID, body: WorkerStatusUpdate, db: Session = Depends(get_db),
) -> WorkerStatusResponse:
    """Upsert a per-worker status report.

    Called by the Master each time a child Job transitions state. Unlike
    the legacy checkpoint POST (which mutates JSONB arrays), this is
    insert-or-update on the (job_id, role, index) primary key, so it's
    safe under concurrent reports — though in the current architecture
    only the Master writes here.

    Status transitions also stamp `started_at` (on PENDING -> RUNNING)
    and `finished_at` (on RUNNING -> COMPLETE | FAILED), which gives us
    per-worker timing for free.
    """
    from datetime import datetime, timezone

    # Refuse to write into a cancelled job — same race protection as the
    # legacy checkpoint endpoint.
    parent = db.get(Job, job_id)
    if parent is None:
        raise HTTPException(status_code=404, detail="job not found")
    if parent.status == "CANCELLED":
        raise HTTPException(status_code=409, detail="job is cancelled")

    if body.role not in ("mapper", "reducer"):
        raise HTTPException(
            status_code=400, detail=f"invalid role: {body.role}"
        )
    if body.status not in ("PENDING", "RUNNING", "COMPLETE", "FAILED"):
        raise HTTPException(
            status_code=400, detail=f"invalid status: {body.status}"
        )

    now = datetime.now(timezone.utc)
    w = (
        db.query(WorkerStatus)
        .filter_by(job_id=job_id, role=body.role, index=body.index)
        .one_or_none()
    )
    if w is None:
        w = WorkerStatus(
            job_id=job_id, role=body.role, index=body.index, status=body.status,
        )
        db.add(w)

    # Timestamp transitions:
    # PENDING -> RUNNING stamps started_at if not already set.
    # RUNNING -> COMPLETE/FAILED stamps finished_at.
    if body.status == "RUNNING" and w.started_at is None:
        w.started_at = now
    if body.status in ("COMPLETE", "FAILED") and w.finished_at is None:
        w.finished_at = now
        # Backfill started_at for very-fast workers that never sent
        # an explicit RUNNING update.
        if w.started_at is None:
            w.started_at = now

    w.status = body.status
    if body.error_message is not None:
        w.error_message = body.error_message

    db.commit()
    db.refresh(w)
    return _to_worker_response(w)


@app.get(
    "/manager/jobs/{job_id}/workers", response_model=WorkerStatusListResponse
)
def list_worker_status(
    job_id: UUID, db: Session = Depends(get_db),
) -> WorkerStatusListResponse:
    """All worker rows for a job, with aggregate counts.

    Used by the CLI for a future `mr workers <id>` command and (more
    importantly) by the Master at startup to recompute its set of
    completed indices when resuming after a pod restart.
    """
    if db.get(Job, job_id) is None:
        raise HTTPException(status_code=404, detail="job not found")
    workers = (
        db.query(WorkerStatus)
        .filter(WorkerStatus.job_id == job_id)
        .order_by(WorkerStatus.role, WorkerStatus.index)
        .all()
    )
    counts = {"PENDING": 0, "RUNNING": 0, "COMPLETE": 0, "FAILED": 0}
    for w in workers:
        counts[w.status] = counts.get(w.status, 0) + 1
    return WorkerStatusListResponse(
        job_id=job_id,
        workers=[_to_worker_response(w) for w in workers],
        pending=counts["PENDING"],
        running=counts["RUNNING"],
        complete=counts["COMPLETE"],
        failed=counts["FAILED"],
    )
