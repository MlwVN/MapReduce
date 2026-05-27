"""Manager Service FastAPI app.
Role: API Gateway. Manages Job state and triggers Master Jobs.
"""
import os
from contextlib import asynccontextmanager
from uuid import UUID, uuid4
 
from fastapi import Depends, FastAPI, HTTPException, Header, Query
from sqlalchemy import desc, select
from sqlalchemy.orm import Session
 
from services.manager import k8s_launcher, sfs_admin
from services.manager.database import Base, engine, get_db
from datetime import datetime, timezone
from services.manager.models import Checkpoint, Job, WorkerStatus
from services.manager.schemas import (
    AnnounceRequest, AnnounceResponse, JobCreateRequest,
    JobResponse, JobListResponse, JobStatusResponse,
    CheckpointUpdate, WorkerStatusUpdate,
)
from common.sfs_client import SFSClient
from services.manager.splitter import chunk_lines
 
@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    try:
        sfs_admin.ensure_buckets()
    except Exception as e:
        print(f"[manager] ensure_buckets failed: {e}")
    yield
 
app = FastAPI(title="MR Manager Service", lifespan=lifespan)
 
# --- Endpoints ---
@app.post("/manager/announce/data", response_model=AnnounceResponse)
def announce_data(body: AnnounceRequest):
    return _announce("data", body)
 
@app.post("/manager/announce/mapper", response_model=AnnounceResponse)
def announce_mapper(body: AnnounceRequest):
    return _announce("mapper", body)
 
@app.post("/manager/announce/reducer", response_model=AnnounceResponse)
def announce_reducer(body: AnnounceRequest):
    return _announce("reducer", body)
 
def _announce(kind, body: AnnounceRequest):
    bucket, obj, url, ttl = sfs_admin.allocate_upload(kind, str(body.user_id), body.filename)
    return AnnounceResponse(bucket=bucket, object_path=obj, upload_url=url, expires_in=ttl)
 
@app.post("/manager/jobs", response_model=JobResponse, status_code=201)
def create_job(body: JobCreateRequest, db: Session = Depends(get_db)):
    job = Job(
        id=uuid4(), user_id=body.user_id, status="PENDING",
        num_mappers=body.num_mappers, num_reducers=body.num_reducers,
        input_bucket=body.input_bucket, input_path=body.input_path,
        mapper_path=body.mapper_path, reducer_path=body.reducer_path,
        output_path=body.output_path
    )
    db.add(job)
    db.add(Checkpoint(job_id=job.id))
    db.commit()
    db.refresh(job)
 
    input_chunk_prefix = ""
    try:
        sfs = SFSClient()
        print("[Manager] Splitting input file for the Mappers...")
        text = sfs.get_text(body.input_bucket, body.input_path)
        chunks = chunk_lines(text, body.num_mappers)
        input_chunk_prefix = f"jobs/{job.id}/chunks"
        for i, chunk_data in enumerate(chunks):
            sfs.put_bytes(body.input_bucket, f"{input_chunk_prefix}/chunk-{i:05d}", chunk_data.encode('utf-8'))
    except Exception as e:
        print(f"[Manager] Skipping pre-split, falling back to legacy mode: {e}")
 
    # --- Launch the Master K8s Job -----------------------------------------
    # Previously this was unguarded: any failure here (missing env var,
    # kube-config/RBAC error, stale worker image) bubbled up as a bare
    # HTTP 500, which the User Service then re-wrapped as an opaque 502.
    # The job row was also left orphaned in PENDING. Now we fail loudly:
    # the row is marked FAILED with a human-readable reason, and the
    # endpoint returns a 500 carrying that reason so it survives the
    # User Service's error forwarding.
    missing_env = [
        name for name in ("MR_WORKER_IMAGE", "MR_MANAGER_URL")
        if not os.environ.get(name)
    ]
    if missing_env:
        reason = (
            f"manager misconfigured: missing env var(s) {', '.join(missing_env)} "
            f"— re-apply k8s/31-manager.yaml and restart the manager deployment"
        )
        job.status = "FAILED"
        job.error_message = reason
        db.commit()
        raise HTTPException(status_code=500, detail=reason)
 
    try:
        master_name = k8s_launcher.create_master_job(
            job.id,
            namespace=os.environ.get("MR_NAMESPACE", "default"),
            worker_image=os.environ["MR_WORKER_IMAGE"],
            num_mappers=job.num_mappers,
            num_reducers=job.num_reducers,
            input_bucket=job.input_bucket,
            input_path=job.input_path,
            input_chunk_prefix=input_chunk_prefix,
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
        reason = f"failed to launch master K8s job: {type(e).__name__}: {e}"
        print(f"[Manager] {reason}")
        job.status = "FAILED"
        job.error_message = reason
        db.commit()
        raise HTTPException(status_code=500, detail=reason)
 
    job.master_job_name = master_name
    db.commit()
    db.refresh(job)
    return job
 
@app.get("/manager/jobs", response_model=JobListResponse)
def list_jobs(user_id: UUID, status: str = None, limit: int = 50, offset: int = 0, db: Session = Depends(get_db)):
    query = db.query(Job).filter(Job.user_id == user_id)
    if status:
        query = query.filter(Job.status == status)
    total = query.count()
    items = query.order_by(desc(Job.created_at)).offset(offset).limit(limit).all()
    return {"total": total, "limit": limit, "offset": offset, "items": items}
 
@app.get("/manager/jobs/{job_id}", response_model=JobResponse)
def get_job(job_id: UUID, db: Session = Depends(get_db)):
    job = db.query(Job).filter(Job.id == job_id).one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job
 
@app.get("/manager/jobs/{job_id}/status", response_model=JobStatusResponse)
def get_job_status(job_id: UUID, db: Session = Depends(get_db)):
    job = db.query(Job).filter(Job.id == job_id).one_or_none()
    checkpoint = db.query(Checkpoint).filter(Checkpoint.job_id == job_id).one_or_none()
    if not job or not checkpoint:
        raise HTTPException(status_code=404, detail="Not found")
    
    return {
        "id": job.id,
        "user_id": job.user_id,
        "status": job.status,
        "num_mappers": job.num_mappers,
        "num_reducers": job.num_reducers,
        "master_job_name": job.master_job_name,
        "error_message": job.error_message,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
        "phase": checkpoint.phase,
        "completed_mappers": checkpoint.completed_mappers,
        "completed_reducers": checkpoint.completed_reducers
    }
 
@app.delete("/manager/jobs/{job_id}")
def delete_job(job_id: UUID, db: Session = Depends(get_db)):
    job = db.query(Job).filter(Job.id == job_id).one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    job.status = "CANCELLED"
    db.commit()
    deleted_count = k8s_launcher.delete_jobs_for(job_id, os.environ.get("MR_NAMESPACE", "default"))
    return {"id": job_id, "status": "CANCELLED", "deleted_k8s_resources": deleted_count}
 
# --- Checkpoint endpoints (called by the Master Job) ---------------------
@app.get("/manager/jobs/{job_id}/checkpoint")
def get_checkpoint(job_id: UUID, db: Session = Depends(get_db)):
    """Return the job's checkpoint. The Master reads this on startup to
    resume, and polls it during execution."""
    cp = db.query(Checkpoint).filter(Checkpoint.job_id == job_id).one_or_none()
    if not cp:
        raise HTTPException(status_code=404, detail="checkpoint not found")
    return {
        "job_id": cp.job_id,
        "phase": cp.phase,
        "completed_mappers": cp.completed_mappers or [],
        "completed_reducers": cp.completed_reducers or [],
        "updated_at": cp.updated_at,
    }


@app.post("/manager/jobs/{job_id}/checkpoint")
def update_checkpoint(job_id: UUID, body: CheckpointUpdate,
                      db: Session = Depends(get_db)):
    """Single-writer progress update from the Master Job. Updates the
    checkpoint row and, when status/phase change, the job row too."""
    cp = db.query(Checkpoint).filter(Checkpoint.job_id == job_id).one_or_none()
    job = db.query(Job).filter(Job.id == job_id).one_or_none()
    if not cp or not job:
        raise HTTPException(status_code=404, detail="job or checkpoint not found")

    if body.phase is not None:
        cp.phase = body.phase
    if body.completed_mappers is not None:
        cp.completed_mappers = body.completed_mappers
    if body.completed_reducers is not None:
        cp.completed_reducers = body.completed_reducers
    if body.status is not None:
        job.status = body.status
    if body.error_message is not None:
        job.error_message = body.error_message
    db.commit()
    db.refresh(cp)
    return {
        "job_id": cp.job_id,
        "phase": cp.phase,
        "completed_mappers": cp.completed_mappers or [],
        "completed_reducers": cp.completed_reducers or [],
        "updated_at": cp.updated_at,
    }


# --- Per-worker status endpoints (called by the Master Job) --------------
@app.post("/manager/jobs/{job_id}/workers")
def upsert_worker(job_id: UUID, body: WorkerStatusUpdate,
                  db: Session = Depends(get_db)):
    """Upsert one worker's status row, keyed by (job_id, role, index)."""
    if not db.query(Job).filter(Job.id == job_id).one_or_none():
        raise HTTPException(status_code=404, detail="job not found")

    w = (
        db.query(WorkerStatus)
        .filter(
            WorkerStatus.job_id == job_id,
            WorkerStatus.role == body.role,
            WorkerStatus.index == body.index,
        )
        .one_or_none()
    )
    now = datetime.now(timezone.utc)
    if w is None:
        w = WorkerStatus(
            job_id=job_id, role=body.role, index=body.index,
            status=body.status, error_message=body.error_message,
        )
        if body.status == "RUNNING":
            w.started_at = now
        if body.status in ("COMPLETE", "FAILED"):
            w.finished_at = now
        db.add(w)
    else:
        w.status = body.status
        if body.error_message is not None:
            w.error_message = body.error_message
        if body.status == "RUNNING" and w.started_at is None:
            w.started_at = now
        if body.status in ("COMPLETE", "FAILED"):
            w.finished_at = now
    db.commit()
    return {"job_id": job_id, "role": body.role,
            "index": body.index, "status": body.status}


@app.get("/manager/jobs/{job_id}/workers")
def get_workers(job_id: UUID, db: Session = Depends(get_db)):
    """List all worker rows for a job, with aggregate counts."""
    rows = db.query(WorkerStatus).filter(WorkerStatus.job_id == job_id).all()
    counts = {"PENDING": 0, "RUNNING": 0, "COMPLETE": 0, "FAILED": 0}
    workers = []
    for w in rows:
        counts[w.status] = counts.get(w.status, 0) + 1
        dur = None
        if w.started_at and w.finished_at:
            dur = (w.finished_at - w.started_at).total_seconds()
        workers.append({
            "job_id": w.job_id, "role": w.role, "index": w.index,
            "status": w.status, "started_at": w.started_at,
            "finished_at": w.finished_at, "duration_seconds": dur,
            "error_message": w.error_message, "updated_at": w.updated_at,
        })
    return {
        "job_id": job_id, "workers": workers,
        "pending": counts["PENDING"], "running": counts["RUNNING"],
        "complete": counts["COMPLETE"], "failed": counts["FAILED"],
    }