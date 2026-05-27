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


def _request(method: str, url: str, *, service: str, **kwargs) -> requests.Response:
    """Wrapper around requests that converts transport-level failures
    (connection refused, DNS, timeout) into a ServiceError(503) instead
    of letting them bubble up as an unhandled 500 from the gateway.

    Without this, a down/crash-looping Manager or Auth pod produced an
    opaque 500 with no indication of which upstream was unreachable.
    """
    try:
        return requests.request(method, url, timeout=TIMEOUT, **kwargs)
    except requests.exceptions.Timeout:
        raise ServiceError(503, f"{service} service timed out after {TIMEOUT}s")
    except requests.exceptions.ConnectionError:
        raise ServiceError(503, f"{service} service unreachable at {url}")
    except requests.exceptions.RequestException as e:
        raise ServiceError(503, f"{service} service request failed: {e}")


def _raise(resp: requests.Response) -> None:
    if resp.status_code >= 400:
        try:
            detail = resp.json().get("detail", resp.text)
        except Exception:
            detail = resp.text
        raise ServiceError(resp.status_code, detail)


# ================================================================== auth
def auth_verify(username: str, password: str) -> Dict[str, Any]:
    r = _request(
        "POST", f"{AUTH_URL}/auth/verify", service="auth",
        json={"username": username, "password": password},
    )
    _raise(r)
    return r.json()


def auth_token(
    username: str, user_id: str, scopes: Optional[List[str]] = None
) -> Dict[str, Any]:
    r = _request(
        "POST", f"{AUTH_URL}/auth/token", service="auth",
        json={"username": username, "user_id": user_id, "scopes": scopes or []},
    )
    _raise(r)
    return r.json()


# =============================================================== manager
def manager_announce(kind: str, user_id: str, size: int, filename: str) -> Dict[str, Any]:
    assert kind in ("data", "mapper", "reducer")
    r = _request(
        "POST", f"{MANAGER_URL}/manager/announce/{kind}", service="manager",
        json={"user_id": user_id, "size": size, "filename": filename},
    )
    _raise(r)
    return r.json()


def manager_create_job(payload: Dict[str, Any]) -> Dict[str, Any]:
    r = _request("POST", f"{MANAGER_URL}/manager/jobs", service="manager", json=payload)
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
    r = _request("GET", f"{MANAGER_URL}/manager/jobs", service="manager", params=params)
    _raise(r)
    return r.json()


def manager_get_job(job_id: str) -> Dict[str, Any]:
    r = _request("GET", f"{MANAGER_URL}/manager/jobs/{job_id}", service="manager")
    _raise(r)
    return r.json()


def manager_get_status(job_id: str) -> Dict[str, Any]:
    r = _request("GET", f"{MANAGER_URL}/manager/jobs/{job_id}/status", service="manager")
    _raise(r)
    return r.json()


def manager_cancel_job(job_id: str) -> Dict[str, Any]:
    r = _request("DELETE", f"{MANAGER_URL}/manager/jobs/{job_id}", service="manager")
    _raise(r)
    return r.json()


def manager_list_workers(job_id: str) -> Dict[str, Any]:
    r = _request("GET", f"{MANAGER_URL}/manager/jobs/{job_id}/workers", service="manager")
    _raise(r)
    return r.json()