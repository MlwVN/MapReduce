"""Pydantic schemas for the public User Service API."""
from datetime import datetime
from typing import List, Optional
from uuid import UUID

from pydantic import BaseModel, Field


class LoginRequest(BaseModel):
    username: str
    password: str


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int


class UploadInstructions(BaseModel):
    bucket: str
    object_path: str
    upload_url: str
    expires_in: int


class JobSubmitRequest(BaseModel):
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


class JobSubmitResponse(BaseModel):
    job_id: UUID
    status: str
    master_job_name: Optional[str]


class JobSummary(BaseModel):
    """Shape of an item in the `mr list` output. Smaller than the full
    job record — intentionally leaves out paths and other clutter."""
    id: UUID
    status: str
    num_mappers: int
    num_reducers: int
    created_at: datetime
    updated_at: datetime


class JobListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    items: List[JobSummary]


class JobStatus(BaseModel):
    id: UUID
    status: str
    phase: str
    num_mappers: int
    num_reducers: int
    completed_mappers: List[int]
    completed_reducers: List[int]
    error_message: Optional[str]
    created_at: datetime
    updated_at: datetime


class JobCancelResponse(BaseModel):
    id: UUID
    status: str
    deleted_k8s_resources: int
