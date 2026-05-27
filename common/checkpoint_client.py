"""HTTP client for the Manager Service checkpoint endpoint.

Only the Master Job talks to this — worker jobs are stateless and just
succeed/fail via their K8s Job status, which the Master watches. This keeps
writes to the `checkpoints` table single-writer and avoids the lost-update
hazard of N mapper pods concurrently appending to a JSONB array.
"""
import os
from typing import Any, Dict, List, Optional

import requests


class CheckpointClient:
    def __init__(self, job_id: str) -> None:
        self.base = os.environ["MANAGER_URL"].rstrip("/")
        self.job_id = job_id
        self.token = os.environ.get("MANAGER_TOKEN", "")
        self.timeout = 10

    def _headers(self) -> Dict[str, str]:
        h = {"Content-Type": "application/json"}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        return h

    def get(self) -> Dict[str, Any]:
        r = requests.get(
            f"{self.base}/manager/jobs/{self.job_id}/checkpoint",
            headers=self._headers(),
            timeout=self.timeout,
        )
        r.raise_for_status()
        return r.json()

    def update(
        self,
        phase: Optional[str] = None,
        completed_mappers: Optional[List[int]] = None,
        completed_reducers: Optional[List[int]] = None,
        status: Optional[str] = None,
        error_message: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload = {
            k: v
            for k, v in {
                "phase": phase,
                "completed_mappers": completed_mappers,
                "completed_reducers": completed_reducers,
                "status": status,
                "error_message": error_message,
            }.items()
            if v is not None
        }
        r = requests.post(
            f"{self.base}/manager/jobs/{self.job_id}/checkpoint",
            json=payload,
            headers=self._headers(),
            timeout=self.timeout,
        )
        r.raise_for_status()
        return r.json()

    def update_worker(
        self,
        role: str,
        index: int,
        status: str,
        error_message: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Report a single worker's status transition.

        This is the per-worker companion to `update()`. The Master calls
        this each time it observes a child Job transition state, in
        addition to (not instead of) the legacy bulk checkpoint update.
        Both writes happen because callers reading the legacy
        `completed_mappers` JSONB array still work, while new code can
        use the worker_status table for richer queries.
        """
        payload = {"role": role, "index": index, "status": status}
        if error_message is not None:
            payload["error_message"] = error_message
        r = requests.post(
            f"{self.base}/manager/jobs/{self.job_id}/workers",
            json=payload,
            headers=self._headers(),
            timeout=self.timeout,
        )
        r.raise_for_status()
        return r.json()

    def list_workers(self) -> Dict[str, Any]:
        """List all workers for this job. Used by the Master at startup
        to recompute resume state from the worker_status table."""
        r = requests.get(
            f"{self.base}/manager/jobs/{self.job_id}/workers",
            headers=self._headers(),
            timeout=self.timeout,
        )
        r.raise_for_status()
        return r.json()
