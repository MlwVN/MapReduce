"""Pydantic schemas for the Manager Service API."""
from datetime import datetime
from typing import List, Optional
from uuid import UUID

from pydantic import BaseModel, Field


# -------------------------------------------------------------- announce/*
class AnnounceRequest(BaseModel):
    user_id: UUID
    size: int = Field(gt=0, description="size in bytes")
    filename: Optional[str] = None
    content_type: Optional[str] = None


class AnnounceResponse(BaseModel):
    bucket: str
    object_path: str
    upload_url: str
    expires_in: int  # seconds


# ------------------------------------------------------------------- jobs
class JobCreateRequest(BaseModel):
    user_id: UUID
    num_mappers: int = Field(ge=1, le=1000)
    num_reducers: int = Field(ge=1, le=1000)

    input_bucket: str
    input_path: str
    mapper_bucket: str
    mapper_path: str
    reducer_bucket: str
    reducer_path: str
    output_bucket: str
    output_path: str


class JobResponse(BaseModel):
    id: UUID
    user_id: UUID
    status: str
    num_mappers: int
    num_reducers: int
    input_bucket: str
    input_path: str
    mapper_path: str
    reducer_path: str
    output_path: str
    master_job_name: Optional[str]
    error_message: Optional[str]
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class JobListResponse(BaseModel):
    """Paginated list. `total` is the full count matching the filter;
    `items` is the page. Used by `mr list`."""
    total: int
    limit: int
    offset: int
    items: List[JobResponse]


class JobStatusResponse(BaseModel):
    """Combined jobs + checkpoint view. Used by `mr watch` so the CLI can
    show phase-level progress (e.g. "MAPPING 3/8") in a single request."""
    id: UUID
    user_id: UUID
    status: str
    num_mappers: int
    num_reducers: int
    master_job_name: Optional[str]
    error_message: Optional[str]
    created_at: datetime
    updated_at: datetime

    phase: str
    completed_mappers: List[int]
    completed_reducers: List[int]


class JobDeleteResponse(BaseModel):
    id: UUID
    status: str
    deleted_k8s_resources: int


# ----------------------------------------------------------- checkpoints
class CheckpointUpdate(BaseModel):
    phase: Optional[str] = None
    completed_mappers: Optional[List[int]] = None
    completed_reducers: Optional[List[int]] = None
    status: Optional[str] = None
    error_message: Optional[str] = None


class CheckpointResponse(BaseModel):
    job_id: UUID
    phase: str
    completed_mappers: List[int]
    completed_reducers: List[int]
    updated_at: datetime

    model_config = {"from_attributes": True}


# ----------------------------------------------------------- worker status
class WorkerStatusUpdate(BaseModel):
    """Single per-worker report. POSTed by the Master each time a child
    job transitions state. The Manager upserts on (job_id, role, index)."""
    role: str  # 'mapper' | 'reducer'
    index: int
    status: str  # PENDING | RUNNING | COMPLETE | FAILED
    error_message: Optional[str] = None


class WorkerStatusResponse(BaseModel):
    job_id: UUID
    role: str
    index: int
    status: str
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    duration_seconds: Optional[float]  # convenience: finished_at - started_at
    error_message: Optional[str]
    updated_at: datetime


class WorkerStatusListResponse(BaseModel):
    job_id: UUID
    workers: List[WorkerStatusResponse]
    # Aggregate counts so the CLI doesn't have to scan the list:
    pending: int
    running: int
    complete: int
    failed: int
