"""Fabric Lakehouse adapter implementing EmployeeRepository.

Reads via SQL analytics endpoint; writes via Notebook REST (submit + poll).
Never writes through the SQL analytics endpoint.

OCC uses integer ``version``. Create uses idempotency keys. Poll timeouts are
UNKNOWN — callers must reconcile by job_id and must not resubmit creates.
"""

from __future__ import annotations

import time
from datetime import datetime
from typing import Any, Callable, Optional

import pandas as pd

from config.settings import Settings
from services.employee_models import EmployeeCreate, EmployeeRecord, EmployeeUpdate
from services.fabric_read import ConnectionStatus, FabricReadError, FabricReadService
from services.fabric_write import (
    FabricWriteError,
    FabricWriteService,
    NotebookJobResult,
    WriteExecutionState,
)
from services.logging_config import get_logger
from services.repositories.base import (
    BackendConfigurationError,
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
    RepositoryError,
    WriteStateUnknownError,
    WriteVerificationPendingError,
)

logger = get_logger(__name__)

# Sleeps between SQL analytics visibility checks after a successful notebook job.
_SQL_VISIBILITY_BACKOFF_SECONDS = (2, 4, 8, 12)


def _coerce_datetime(value: Any) -> Optional[datetime]:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    text = str(value).strip()
    if not text or text.lower() == "nat":
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def _coerce_version(value: Any) -> int:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return 1
    try:
        return int(value)
    except (TypeError, ValueError):
        return 1


def _series_to_record(row: pd.Series) -> EmployeeRecord:
    data = row.to_dict() if hasattr(row, "to_dict") else dict(row)
    return EmployeeRecord(
        employee_id=int(data["employee_id"]),
        name=str(data["name"]),
        department=str(data["department"]),
        salary=int(data["salary"]),
        status=str(data["status"]),
        version=_coerce_version(data.get("version")),
        created_at=_coerce_datetime(data.get("created_at")),
        updated_at=_coerce_datetime(data.get("updated_at")),
    )


def _dataframe_to_records(df: pd.DataFrame) -> list[EmployeeRecord]:
    if df is None or df.empty:
        return []
    return [_series_to_record(row) for _, row in df.iterrows()]


class FabricEmployeeRepository:
    """EmployeeRepository backed by Fabric SQL read + Notebook write."""

    def __init__(
        self,
        settings: Settings,
        *,
        read_service: Optional[FabricReadService] = None,
        write_service: Optional[FabricWriteService] = None,
        sleep_fn: Optional[Callable[[float], None]] = None,
    ) -> None:
        try:
            settings.require_sql_config()
            settings.require_write_config()
        except ValueError as exc:
            raise BackendConfigurationError(str(exc)) from exc

        self._settings = settings
        self._read = read_service or FabricReadService(settings=settings)
        self._write = write_service or FabricWriteService(settings=settings)
        self._sleep = sleep_fn or time.sleep
        self.last_job_id: Optional[str] = None

    @property
    def backend_name(self) -> str:
        return "FABRIC"

    def check_connection(self) -> ConnectionStatus:
        return self._read.check_connection()

    def get_all(
        self,
        *,
        search: Optional[str] = None,
        department: Optional[str] = None,
    ) -> list[EmployeeRecord]:
        try:
            df = self._read.list_employees(search=search, department=department)
        except FabricReadError as exc:
            raise RepositoryError(str(exc)) from exc
        return _dataframe_to_records(df)

    def get_by_id(self, employee_id: int) -> Optional[EmployeeRecord]:
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        try:
            row = self._read.get_employee(employee_id)
        except FabricReadError as exc:
            raise RepositoryError(str(exc)) from exc
        if row is None:
            return None
        return _series_to_record(row)

    def create(
        self,
        employee: EmployeeCreate,
        *,
        idempotency_key: str,
    ) -> EmployeeRecord:
        if not idempotency_key or not str(idempotency_key).strip():
            raise ValueError("idempotency_key is required")
        key = str(idempotency_key).strip()

        # Always submit: notebook + employee_create_keys are authoritative for
        # same-key idempotent replay vs different-key DuplicateEmployeeError.
        # A local existence check would incorrectly treat same-key retries as
        # duplicates once the SQL endpoint shows the row.
        try:
            result = self._write.create_employee(employee, idempotency_key=key)
        except FabricWriteError as exc:
            raise RepositoryError(str(exc)) from exc

        self.last_job_id = result.job_id
        return self._finalize_create_result(
            result,
            employee_id=employee.employee_id,
            idempotency_key=key,
        )

    def reconcile_create(
        self,
        *,
        job_id: str,
        employee_id: int,
        idempotency_key: Optional[str] = None,
    ) -> EmployeeRecord:
        """Re-check a prior create job without submitting a new notebook run."""
        if not job_id or not job_id.strip():
            raise ValueError("job_id is required")
        try:
            result = self._write.reconcile_job(job_id.strip())
        except FabricWriteError as exc:
            raise RepositoryError(str(exc)) from exc

        self.last_job_id = result.job_id
        if not result.status.is_terminal:
            raise WriteStateUnknownError(
                f"Job {job_id} is still {result.status.value}; outcome UNKNOWN",
                job_id=job_id,
                employee_id=employee_id,
                idempotency_key=idempotency_key,
            )

        return self._finalize_create_result(
            result,
            employee_id=employee_id,
            idempotency_key=idempotency_key,
        )

    def _raise_for_failed_write(
        self,
        result: NotebookJobResult,
        *,
        employee_id: int,
        expected_version: Optional[int] = None,
        for_update: bool = False,
    ) -> None:
        """Map a confirmed notebook failure to a repository error.

        INTERNAL_ERROR becomes a generic RepositoryError suitable for the UI;
        detailed failureReason is logged only.
        """
        code = (result.error_code or "").upper()
        failure = result.failure_reason or result.message or ""
        message = failure.lower()

        if code == "INTERNAL_ERROR":
            logger.error(
                "Notebook INTERNAL_ERROR job_id=%s employee_id=%s detail=%s",
                result.job_id,
                employee_id,
                failure[:500],
            )
            raise RepositoryError(
                f"Notebook write failed due to an internal error "
                f"(job_id={result.job_id})"
            )

        if code == "DUPLICATE" or "already exists" in message:
            raise DuplicateEmployeeError(employee_id)

        if for_update:
            if code == "CONFLICT" or "conflict" in message or "version" in message:
                actual = None
                refreshed = self.get_by_id(employee_id)
                if refreshed is not None:
                    actual = refreshed.version
                raise ConcurrencyConflictError(
                    employee_id,
                    expected_version=expected_version or 0,
                    actual_version=actual,
                )
            if code == "NOT_FOUND" or "not found" in message:
                raise EmployeeNotFoundError(employee_id)
        else:
            if code == "CONFLICT":
                raise ConcurrencyConflictError(
                    employee_id, expected_version=0, actual_version=None
                )

        raise RepositoryError(
            f"Notebook write failed (job_id={result.job_id}): {result.message}"
        )

    def _finalize_create_result(
        self,
        result: NotebookJobResult,
        *,
        employee_id: int,
        idempotency_key: Optional[str],
    ) -> EmployeeRecord:
        if result.execution_state == WriteExecutionState.UNKNOWN or result.is_unknown:
            raise WriteStateUnknownError(
                result.message,
                job_id=result.job_id,
                employee_id=employee_id,
                idempotency_key=idempotency_key,
            )

        if result.execution_state == WriteExecutionState.FAILED:
            self._raise_for_failed_write(result, employee_id=employee_id)

        if not result.success:
            raise WriteStateUnknownError(
                f"Unexpected non-success state for job {result.job_id}: {result.message}",
                job_id=result.job_id,
                employee_id=employee_id,
                idempotency_key=idempotency_key,
            )

        logger.info(
            "Fabric create confirmed job_id=%s employee_id=%s",
            result.job_id,
            employee_id,
        )
        return self._wait_for_create_visibility(
            employee_id,
            job_id=result.job_id,
            idempotency_key=idempotency_key,
        )

    def update(self, employee_id: int, employee: EmployeeUpdate) -> EmployeeRecord:
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        if employee.employee_id != employee_id:
            raise ValueError("employee_id path/body mismatch")
        if not employee.has_updates():
            raise ValueError("At least one field to update is required")

        existing = self.get_by_id(employee_id)
        if existing is None:
            raise EmployeeNotFoundError(employee_id)

        try:
            result = self._write.update_employee(employee)
        except FabricWriteError as exc:
            raise RepositoryError(str(exc)) from exc

        self.last_job_id = result.job_id
        if result.execution_state == WriteExecutionState.UNKNOWN or result.is_unknown:
            raise WriteStateUnknownError(
                result.message,
                job_id=result.job_id,
                employee_id=employee_id,
            )

        if result.execution_state == WriteExecutionState.FAILED or not result.success:
            self._raise_for_failed_write(
                result,
                employee_id=employee_id,
                expected_version=employee.expected_version,
                for_update=True,
            )

        logger.info(
            "Fabric update confirmed job_id=%s employee_id=%s",
            result.job_id,
            employee_id,
        )
        return self._wait_for_update_visibility(
            employee_id,
            employee,
            job_id=result.job_id,
        )

    def _wait_for_create_visibility(
        self,
        employee_id: int,
        *,
        job_id: str,
        idempotency_key: Optional[str],
    ) -> EmployeeRecord:
        """Poll SQL analytics until the created employee_id is visible."""
        record = self.get_by_id(employee_id)
        if record is not None:
            return record

        for delay in _SQL_VISIBILITY_BACKOFF_SECONDS:
            logger.info(
                "SQL create visibility lag employee_id=%s job_id=%s; retry in %ss",
                employee_id,
                job_id,
                delay,
            )
            self._sleep(delay)
            record = self.get_by_id(employee_id)
            if record is not None:
                return record

        raise WriteVerificationPendingError(
            f"Notebook job {job_id} completed but employee {employee_id} "
            f"is not yet visible via SQL endpoint after retries",
            job_id=job_id,
            employee_id=employee_id,
            idempotency_key=idempotency_key,
        )

    @staticmethod
    def _update_reflected(record: EmployeeRecord, employee: EmployeeUpdate) -> bool:
        """True when SQL row shows OCC bump and submitted field values."""
        if record.version != employee.expected_version + 1:
            return False
        if employee.name is not None and record.name != employee.name:
            return False
        if employee.department is not None and record.department != employee.department:
            return False
        if employee.salary is not None and record.salary != employee.salary:
            return False
        if employee.status is not None and record.status != employee.status.value:
            return False
        return True

    def _wait_for_update_visibility(
        self,
        employee_id: int,
        employee: EmployeeUpdate,
        *,
        job_id: str,
    ) -> EmployeeRecord:
        """Poll SQL until version and updated fields match the submitted write."""
        record = self.get_by_id(employee_id)
        if record is not None and self._update_reflected(record, employee):
            return record

        for delay in _SQL_VISIBILITY_BACKOFF_SECONDS:
            logger.info(
                "SQL update visibility lag employee_id=%s job_id=%s "
                "expected_version=%s; retry in %ss",
                employee_id,
                job_id,
                employee.expected_version,
                delay,
            )
            self._sleep(delay)
            record = self.get_by_id(employee_id)
            if record is not None and self._update_reflected(record, employee):
                return record

        raise WriteVerificationPendingError(
            f"Notebook job {job_id} completed but employee {employee_id} "
            f"update (expected_version={employee.expected_version} → "
            f"{employee.expected_version + 1}) is not yet visible via SQL "
            f"endpoint after retries",
            job_id=job_id,
            employee_id=employee_id,
        )
