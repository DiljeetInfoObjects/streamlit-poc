"""Write employees via Fabric Notebook REST API (Delta MERGE / INSERT).

The Lakehouse SQL analytics endpoint is read-only. Creates and updates are
submitted as parameterized notebook jobs (``jobType=RunNotebook``), then polled
until a terminal state is observed. Poll timeouts are reported as UNKNOWN —
never as confirmed failure.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional

import requests

from config.settings import Settings, get_settings
from services.auth import AuthError, FabricAuthenticator, get_authenticator
from services.employee_models import EmployeeCreate, EmployeeUpdate
from services.logging_config import get_logger

logger = get_logger(__name__)

FABRIC_API_BASE = "https://api.fabric.microsoft.com/v1"

# Core Job Scheduler job type for Notebook items (not RunOnDemand).
# POST .../items/{notebookId}/jobs/instances?jobType=RunNotebook
NOTEBOOK_JOB_TYPE = "RunNotebook"

# Notebook raises ValueError("ERROR_CODE=CONFLICT ...") etc.; surfaced in failureReason
_ERROR_CODE_RE = re.compile(r"ERROR_CODE=([A-Z_]+)")


class JobStatus(str, Enum):
    """Normalized notebook job lifecycle states."""

    NOT_STARTED = "NotStarted"
    IN_PROGRESS = "InProgress"
    COMPLETED = "Completed"
    FAILED = "Failed"
    CANCELLED = "Cancelled"
    DEDUPED = "Deduped"
    UNKNOWN = "Unknown"

    @classmethod
    def from_api(cls, value: Optional[str]) -> "JobStatus":
        if not value:
            return cls.UNKNOWN
        normalized = value.replace(" ", "")
        for member in cls:
            if member.value.lower() == normalized.lower():
                return member
        return cls.UNKNOWN

    @property
    def is_terminal(self) -> bool:
        return self in {
            JobStatus.COMPLETED,
            JobStatus.FAILED,
            JobStatus.CANCELLED,
            JobStatus.DEDUPED,
        }

    @property
    def is_success(self) -> bool:
        return self == JobStatus.COMPLETED


class WriteExecutionState(str, Enum):
    """Logical write outcome for callers (distinct from raw job status)."""

    SUCCESS = "success"
    FAILED = "failed"
    UNKNOWN = "unknown"


class FabricWriteError(Exception):
    """Raised when a notebook write operation fails."""


@dataclass
class NotebookJobResult:
    """Result of submitting and/or polling a notebook job."""

    job_id: str
    status: JobStatus
    workspace_id: str
    notebook_id: str
    success: bool
    message: str
    execution_state: WriteExecutionState = WriteExecutionState.FAILED
    raw_status: Optional[str] = None
    failure_reason: Optional[str] = None
    error_code: Optional[str] = None

    @property
    def is_unknown(self) -> bool:
        return self.execution_state == WriteExecutionState.UNKNOWN

    @property
    def is_confirmed_failure(self) -> bool:
        return self.execution_state == WriteExecutionState.FAILED


def parse_notebook_error_code(text: Optional[str]) -> Optional[str]:
    """Extract ERROR_CODE=... from notebook failure text, if present."""
    if not text:
        return None
    match = _ERROR_CODE_RE.search(text)
    return match.group(1) if match else None


def _notebook_params_payload(params: dict[str, Any]) -> dict[str, Any]:
    """Convert a flat param dict into Fabric notebook executionParameters."""
    typed: dict[str, Any] = {}
    for key, value in params.items():
        if isinstance(value, bool):
            typed[key] = {"value": str(value).lower(), "type": "bool"}
        elif isinstance(value, int) and not isinstance(value, bool):
            typed[key] = {"value": str(value), "type": "int"}
        elif isinstance(value, float):
            typed[key] = {"value": str(value), "type": "float"}
        else:
            typed[key] = {"value": str(value), "type": "string"}
    return typed


class FabricWriteService:
    """Submit and poll Fabric notebook jobs for employee inserts/merges."""

    def __init__(
        self,
        settings: Optional[Settings] = None,
        authenticator: Optional[FabricAuthenticator] = None,
        session: Optional[requests.Session] = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._auth = authenticator or get_authenticator(self._settings)
        self._session = session or requests.Session()

    def _auth_headers(self) -> dict[str, str]:
        token = self._auth.get_fabric_api_token()
        return {
            "Authorization": f"Bearer {token.token}",
            "Content-Type": "application/json",
        }

    def _jobs_url(self, job_id: Optional[str] = None) -> str:
        self._settings.require_write_config()
        assert self._settings.fabric_workspace_id
        assert self._settings.fabric_notebook_id
        base = (
            f"{FABRIC_API_BASE}/workspaces/{self._settings.fabric_workspace_id}"
            f"/items/{self._settings.fabric_notebook_id}/jobs/instances"
        )
        if job_id:
            return f"{base}/{job_id}"
        return base

    def _context_params(self) -> dict[str, Any]:
        params: dict[str, Any] = {
            "target_table": self._settings.fabric_employees_table,
            "target_schema": self._settings.fabric_schema,
        }
        if self._settings.fabric_lakehouse_id:
            params["lakehouse_id"] = self._settings.fabric_lakehouse_id
        if self._settings.fabric_workspace_id:
            params["workspace_id"] = self._settings.fabric_workspace_id
        return params

    def submit_notebook_job(self, parameters: dict[str, Any]) -> str:
        """Start a notebook ``RunNotebook`` job. Returns the job instance id.

        Uses the Core Job Scheduler item API:
        ``POST .../items/{notebookId}/jobs/instances?jobType=RunNotebook``.

        Does **not** wait for completion.
        """
        self._settings.require_write_config()
        url = f"{self._jobs_url()}?jobType={NOTEBOOK_JOB_TYPE}"
        body = {
            "executionData": {
                "parameters": _notebook_params_payload(parameters),
            }
        }

        if self._settings.fabric_lakehouse_id:
            body["executionData"]["configuration"] = {
                "useStarterPool": True,
            }

        logger.info(
            "Submitting notebook job notebook_id=%s jobType=%s operation=%s",
            self._settings.fabric_notebook_id,
            NOTEBOOK_JOB_TYPE,
            parameters.get("operation"),
        )

        try:
            response = self._session.post(
                url,
                headers=self._auth_headers(),
                json=body,
                timeout=60,
            )
        except AuthError:
            raise
        except requests.RequestException as exc:
            raise FabricWriteError(f"Notebook submit request failed: {exc}") from exc

        if response.status_code not in (200, 201, 202):
            logger.error(
                "Notebook submit failed status=%s body=%s",
                response.status_code,
                response.text[:500],
            )
            raise FabricWriteError(
                f"Notebook submit failed (HTTP {response.status_code}): "
                f"{response.text[:300]}"
            )

        job_id = self._extract_job_id(response)
        if not job_id:
            raise FabricWriteError(
                "Notebook job submitted but no job instance id was returned. "
                "Check Location header / response body."
            )

        logger.info("Notebook job submitted job_id=%s", job_id)
        return job_id

    @staticmethod
    def _extract_job_id(response: requests.Response) -> Optional[str]:
        """Extract job instance id from Location header or JSON body."""
        location = response.headers.get("Location") or response.headers.get("location")
        if location:
            parts = location.rstrip("/").split("/")
            if parts:
                return parts[-1]

        try:
            payload = response.json()
        except ValueError:
            return None

        for key in ("id", "jobInstanceId", "jobId"):
            if key in payload and payload[key]:
                return str(payload[key])
        return None

    def get_job_status(self, job_id: str) -> NotebookJobResult:
        """Fetch current status for a notebook job instance."""
        if not job_id or not job_id.strip():
            raise ValueError("job_id is required")

        url = self._jobs_url(job_id.strip())
        try:
            response = self._session.get(
                url, headers=self._auth_headers(), timeout=60
            )
        except AuthError:
            raise
        except requests.RequestException as exc:
            raise FabricWriteError(f"Job status request failed: {exc}") from exc

        if response.status_code != 200:
            logger.error(
                "Job status failed job_id=%s status=%s body=%s",
                job_id,
                response.status_code,
                response.text[:500],
            )
            raise FabricWriteError(
                f"Job status failed (HTTP {response.status_code}): "
                f"{response.text[:300]}"
            )

        payload = response.json()
        raw_status = payload.get("status") or payload.get("jobStatus")
        status = JobStatus.from_api(raw_status)
        failure = None
        if isinstance(payload.get("failureReason"), dict):
            failure = payload["failureReason"].get("message") or str(
                payload["failureReason"]
            )
        elif payload.get("failureReason"):
            failure = str(payload["failureReason"])

        error_code = parse_notebook_error_code(failure)

        if status == JobStatus.COMPLETED:
            execution_state = WriteExecutionState.SUCCESS
            message = "Notebook job completed successfully"
            success = True
        elif status == JobStatus.FAILED:
            execution_state = WriteExecutionState.FAILED
            message = f"Notebook job failed: {failure or 'unknown reason'}"
            success = False
        elif status.is_terminal:
            execution_state = WriteExecutionState.FAILED
            message = f"Notebook job ended with status={status.value}"
            success = False
        else:
            execution_state = WriteExecutionState.UNKNOWN
            message = f"Notebook job in progress (status={status.value})"
            success = False

        return NotebookJobResult(
            job_id=job_id,
            status=status,
            workspace_id=self._settings.fabric_workspace_id or "",
            notebook_id=self._settings.fabric_notebook_id or "",
            success=success,
            message=message,
            execution_state=execution_state,
            raw_status=raw_status,
            failure_reason=failure,
            error_code=error_code,
        )

    def wait_for_job(
        self,
        job_id: str,
        *,
        poll_interval: Optional[int] = None,
        timeout: Optional[int] = None,
    ) -> NotebookJobResult:
        """Poll job status until terminal or timeout.

        Timeout returns ``execution_state=UNKNOWN`` (not a confirmed failure).
        Never reports success unless the API returns Completed.
        """
        interval = poll_interval or self._settings.fabric_job_poll_interval_seconds
        max_wait = timeout or self._settings.fabric_job_poll_timeout_seconds
        deadline = time.monotonic() + max_wait

        logger.info(
            "Polling notebook job_id=%s interval=%ss timeout=%ss",
            job_id,
            interval,
            max_wait,
        )

        last: Optional[NotebookJobResult] = None
        while time.monotonic() < deadline:
            last = self.get_job_status(job_id)
            logger.info(
                "Job poll job_id=%s status=%s", job_id, last.status.value
            )
            if last.status.is_terminal:
                return last
            time.sleep(interval)

        last_status = last.status.value if last else "unknown"
        message = (
            f"Timed out after {max_wait}s waiting for job {job_id}. "
            f"Last observed status={last_status}. Outcome is UNKNOWN — "
            f"reconcile this job_id; do not submit a duplicate create."
        )
        logger.error(message)
        return NotebookJobResult(
            job_id=job_id,
            status=JobStatus.UNKNOWN,
            workspace_id=self._settings.fabric_workspace_id or "",
            notebook_id=self._settings.fabric_notebook_id or "",
            success=False,
            message=message,
            execution_state=WriteExecutionState.UNKNOWN,
            raw_status=last.raw_status if last else None,
            failure_reason=last.failure_reason if last else None,
            error_code=last.error_code if last else None,
        )

    def reconcile_job(self, job_id: str) -> NotebookJobResult:
        """Re-check a previously submitted job without starting a new one."""
        return self.get_job_status(job_id)

    def create_employee(
        self,
        employee: EmployeeCreate,
        *,
        idempotency_key: str,
    ) -> NotebookJobResult:
        """Submit insert notebook job (with idempotency key) and wait."""
        params = employee.to_notebook_params(idempotency_key=idempotency_key)
        params.update(self._context_params())
        job_id = self.submit_notebook_job(params)
        return self.wait_for_job(job_id)

    def update_employee(self, employee: EmployeeUpdate) -> NotebookJobResult:
        """Submit merge notebook job (with expected_version) and wait."""
        params = employee.to_notebook_params()
        params.update(self._context_params())
        job_id = self.submit_notebook_job(params)
        return self.wait_for_job(job_id)
