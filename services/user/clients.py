"""HTTP clients for Auth and Manager services."""
import os
from typing import Any, Dict, List, Optional

import requests


AUTH_URL = os.environ.get("AUTH_SERVICE_URL", "http://localhost:8001").rstrip("/")
MANAGER_URL = os.environ.get("MANAGER_SERVICE_URL", "http://localhost:8002").rstrip("/")
TIMEOUT = 10


class ServiceError(Exception):
    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def _raise(resp: requests.Response) -> None:
    if resp.status_code >= 400:
        try:
            detail = resp.json().get("detail", resp.text)
        except Exception:
            detail = resp.text
        raise ServiceError(resp.status_code, detail)


# ================================================================== auth
def auth_verify(username: str, password: str) -> Dict[str, Any]:
    r = requests.post(
        f"{AUTH_URL}/auth/verify",
        json={"username": username, "password": password},
        timeout=TIMEOUT,
    )
    _raise(r)
    return r.json()


def auth_token(
    username: str, user_id: str, scopes: Optional[List[str]] = None
) -> Dict[str, Any]:
    r = requests.post(
        f"{AUTH_URL}/auth/token",
        json={"username": username, "user_id": user_id, "scopes": scopes or []},
        timeout=TIMEOUT,
    )
    _raise(r)
    return r.json()


# =============================================================== manager
def manager_announce(kind: str, user_id: str, size: int, filename: str) -> Dict[str, Any]:
    assert kind in ("data", "mapper", "reducer")
    r = requests.post(
        f"{MANAGER_URL}/manager/announce/{kind}",
        json={"user_id": user_id, "size": size, "filename": filename},
        timeout=TIMEOUT,
    )
    _raise(r)
    return r.json()


def manager_create_job(payload: Dict[str, Any]) -> Dict[str, Any]:
    r = requests.post(f"{MANAGER_URL}/manager/jobs", json=payload, timeout=TIMEOUT)
    _raise(r)
    return r.json()


def manager_list_jobs(
    user_id: str,
    status: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
) -> Dict[str, Any]:
    params: Dict[str, Any] = {"user_id": user_id, "limit": limit, "offset": offset}
    if status:
        params["status"] = status
    r = requests.get(f"{MANAGER_URL}/manager/jobs", params=params, timeout=TIMEOUT)
    _raise(r)
    return r.json()


def manager_get_job(job_id: str) -> Dict[str, Any]:
    r = requests.get(f"{MANAGER_URL}/manager/jobs/{job_id}", timeout=TIMEOUT)
    _raise(r)
    return r.json()


def manager_get_status(job_id: str) -> Dict[str, Any]:
    r = requests.get(f"{MANAGER_URL}/manager/jobs/{job_id}/status", timeout=TIMEOUT)
    _raise(r)
    return r.json()


def manager_cancel_job(job_id: str) -> Dict[str, Any]:
    r = requests.delete(f"{MANAGER_URL}/manager/jobs/{job_id}", timeout=TIMEOUT)
    _raise(r)
    return r.json()


def manager_list_workers(job_id: str) -> Dict[str, Any]:
    r = requests.get(
        f"{MANAGER_URL}/manager/jobs/{job_id}/workers", timeout=TIMEOUT
    )
    _raise(r)
    return r.json()
