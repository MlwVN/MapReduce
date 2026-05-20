"""User Service — public-facing API.

Public endpoints:
  POST   /api/login
  POST   /api/data
  POST   /api/mappers
  POST   /api/reducers
  POST   /api/jobs
  GET    /api/jobs                 ← list caller's jobs
  GET    /api/jobs/{id}            ← basic row
  GET    /api/jobs/{id}/status     ← jobs + checkpoint combined (for `mr watch`)
  DELETE /api/jobs/{id}            ← cancel

Ownership enforcement: every `/api/jobs*` endpoint scopes to the JWT's
`uid` claim. A request for another user's job gets 404 (not 403) so we
don't leak the existence of the job.
"""
from typing import Annotated, Optional

from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError

from services.auth import security
from services.user import clients
from services.user.schemas import (
    JobCancelResponse,
    JobListResponse,
    JobStatus,
    JobSubmitRequest,
    JobSubmitResponse,
    JobSummary,
    LoginRequest,
    LoginResponse,
    UploadInstructions,
)


app = FastAPI(title="MR User Service")

bearer = HTTPBearer(auto_error=False)


# ---------------------------------------------------------------- helpers
def _require_user(
    creds: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> dict:
    if creds is None or creds.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="missing bearer token"
        )
    try:
        payload = security.decode_token(creds.credentials)
    except JWTError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid or expired token",
        )
    if "uid" not in payload:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="malformed token"
        )
    return payload


def _forward_service_error(e: clients.ServiceError) -> HTTPException:
    if e.status_code in (400, 401, 403, 404, 409, 503):
        return HTTPException(status_code=e.status_code, detail=e.detail)
    return HTTPException(status_code=502, detail=f"upstream error: {e.detail}")


def _owns_or_404(job_record: dict, user: dict) -> None:
    """Raise 404 if the JWT's uid doesn't match the job's owner. 404 (not
    403) avoids leaking whether the job exists."""
    if job_record.get("user_id") != user["uid"]:
        raise HTTPException(status_code=404, detail="job not found")


# ================================================================== login
@app.post("/api/login", response_model=LoginResponse)
def login(body: LoginRequest) -> LoginResponse:
    try:
        verified = clients.auth_verify(body.username, body.password)
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    try:
        token = clients.auth_token(
            username=verified["username"],
            user_id=verified["user_id"],
            scopes=["mapreduce:submit"],
        )
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    return LoginResponse(
        access_token=token["access_token"], expires_in=token["expires_in"]
    )


# ============================================================== announce
def _announce(kind: str, size: int, filename: str, user: dict) -> UploadInstructions:
    if size <= 0:
        raise HTTPException(status_code=400, detail="empty payload")
    try:
        result = clients.manager_announce(
            kind=kind, user_id=user["uid"], size=size, filename=filename
        )
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    return UploadInstructions(**result)


@app.post("/api/data", response_model=UploadInstructions)
def announce_data(
    size: int, filename: str,
    user: Annotated[dict, Depends(_require_user)],
) -> UploadInstructions:
    return _announce("data", size, filename, user)


@app.post("/api/mappers", response_model=UploadInstructions)
def announce_mapper(
    size: int, filename: str,
    user: Annotated[dict, Depends(_require_user)],
) -> UploadInstructions:
    return _announce("mapper", size, filename, user)


@app.post("/api/reducers", response_model=UploadInstructions)
def announce_reducer(
    size: int, filename: str,
    user: Annotated[dict, Depends(_require_user)],
) -> UploadInstructions:
    return _announce("reducer", size, filename, user)


# =================================================================== jobs
@app.post("/api/jobs", response_model=JobSubmitResponse, status_code=201)
def submit_job(
    body: JobSubmitRequest,
    user: Annotated[dict, Depends(_require_user)],
) -> JobSubmitResponse:
    for field, value in (
        ("input_path", body.input_path),
        ("mapper_path", body.mapper_path),
        ("reducer_path", body.reducer_path),
    ):
        if not value:
            raise HTTPException(status_code=400, detail=f"{field} is required")

    payload = body.model_dump()
    payload["user_id"] = user["uid"]

    try:
        result = clients.manager_create_job(payload)
    except clients.ServiceError as e:
        raise _forward_service_error(e)

    return JobSubmitResponse(
        job_id=result["id"],
        status=result["status"],
        master_job_name=result.get("master_job_name"),
    )


@app.get("/api/jobs", response_model=JobListResponse)
def list_jobs(
    user: Annotated[dict, Depends(_require_user)],
    status_filter: Optional[str] = Query(None, alias="status"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> JobListResponse:
    """List the caller's jobs. Manager does the filtering — we just pin
    user_id to the JWT subject so users can't enumerate others' jobs by
    passing a different query param."""
    try:
        result = clients.manager_list_jobs(
            user_id=user["uid"], status=status_filter, limit=limit, offset=offset,
        )
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    items = [
        JobSummary(
            id=j["id"],
            status=j["status"],
            num_mappers=j["num_mappers"],
            num_reducers=j["num_reducers"],
            created_at=j["created_at"],
            updated_at=j["updated_at"],
        )
        for j in result["items"]
    ]
    return JobListResponse(
        total=result["total"], limit=result["limit"], offset=result["offset"],
        items=items,
    )


@app.get("/api/jobs/{job_id}")
def get_job(
    job_id: str,
    user: Annotated[dict, Depends(_require_user)],
) -> dict:
    try:
        job = clients.manager_get_job(job_id)
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    _owns_or_404(job, user)
    return job


@app.get("/api/jobs/{job_id}/status", response_model=JobStatus)
def get_job_status(
    job_id: str,
    user: Annotated[dict, Depends(_require_user)],
) -> JobStatus:
    """Combined jobs + checkpoint view. Used by `mr watch` for polling."""
    try:
        status_payload = clients.manager_get_status(job_id)
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    _owns_or_404(status_payload, user)
    return JobStatus(
        id=status_payload["id"],
        status=status_payload["status"],
        phase=status_payload["phase"],
        num_mappers=status_payload["num_mappers"],
        num_reducers=status_payload["num_reducers"],
        completed_mappers=status_payload["completed_mappers"],
        completed_reducers=status_payload["completed_reducers"],
        error_message=status_payload.get("error_message"),
        created_at=status_payload["created_at"],
        updated_at=status_payload["updated_at"],
    )


@app.delete("/api/jobs/{job_id}", response_model=JobCancelResponse)
def cancel_job(
    job_id: str,
    user: Annotated[dict, Depends(_require_user)],
) -> JobCancelResponse:
    """Cancel a running job. Ownership check runs before the delete so
    users can't cancel each other's jobs (or even probe for their existence).
    """
    try:
        job = clients.manager_get_job(job_id)
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    _owns_or_404(job, user)

    try:
        result = clients.manager_cancel_job(job_id)
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    return JobCancelResponse(**result)


@app.get("/api/jobs/{job_id}/workers")
def list_workers(
    job_id: str,
    user: Annotated[dict, Depends(_require_user)],
) -> dict:
    """Per-worker status with timing — proxies to the Manager.

    Ownership check first so users can't probe for other users' job IDs
    via this endpoint, same pattern as the other /api/jobs/{id}/* routes.
    """
    try:
        job = clients.manager_get_job(job_id)
    except clients.ServiceError as e:
        raise _forward_service_error(e)
    _owns_or_404(job, user)
    try:
        return clients.manager_list_workers(job_id)
    except clients.ServiceError as e:
        raise _forward_service_error(e)
