from fastapi import APIRouter, Depends
from auth import get_current_user
from models import LoginRequest, JobRequest
from clients import login_user, submit_job

router = APIRouter()


@router.post("/auth/login")
async def login(data: LoginRequest):
    return await login_user(data.username, data.password)


@router.post("/jobs")
async def create_job(job: JobRequest, user=Depends(get_current_user)):
    return await submit_job(job.model_dump(), user)


@router.get("/jobs")
async def list_jobs(user=Depends(get_current_user)):
    return {"message": "list jobs"}