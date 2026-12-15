"""Application service for employee CRUD — shared business rules."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Optional

import pandas as pd
from pydantic import ValidationError

from services.employee_models import (
    EmployeeCreate,
    EmployeeRecord,
    EmployeeStatus,
    EmployeeUpdate,
    new_idempotency_key,
)
from services.fabric_read import ConnectionStatus
from services.repositories.base import (
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
    EmployeeRepository,
    RepositoryError,
    WriteStateUnknownError,
)


@dataclass
class TimedResult:
    """Wrapper that includes wall-clock duration for UI display."""

    value: Any
    duration_seconds: float
    job_id: Optional[str] = None
    idempotency_key: Optional[str] = None


class EmployeeService:
    """Validates inputs and delegates persistence to an EmployeeRepository."""

    def __init__(self, repository: EmployeeRepository) -> None:
        self._repo = repository

    @property
    def backend_name(self) -> str:
        return self._repo.backend_name

    def check_connection(self) -> ConnectionStatus:
        return self._repo.check_connection()

    def warmup_sql_read(self) -> float:
        """Optional lightweight SQL round-trip; no-op if repo lacks warm-up."""
        warmup = getattr(self._repo, "warmup_sql_read", None)
        if warmup is None:
            return 0.0
        return float(warmup())

    def list_employees(
        self,
        *,
        search: Optional[str] = None,
        department: Optional[str] = None,
    ) -> TimedResult:
        started = time.perf_counter()
        records = self._repo.get_all(search=search, department=department)
        duration = time.perf_counter() - started
        return TimedResult(value=records, duration_seconds=duration)

    def list_employees_dataframe(
        self,
        *,
        search: Optional[str] = None,
        department: Optional[str] = None,
    ) -> TimedResult:
        timed = self.list_employees(search=search, department=department)
        df = _records_to_dataframe(timed.value)
        return TimedResult(value=df, duration_seconds=timed.duration_seconds)

    def get_employee(self, employee_id: int) -> TimedResult:
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        started = time.perf_counter()
        record = self._repo.get_by_id(employee_id)
        return TimedResult(
            value=record, duration_seconds=time.perf_counter() - started
        )

    def get_employee_for_edit(self, employee_id: int) -> TimedResult:
        """Record and version used to open an edit form.

        Fabric delta_rs reads OneLake. Other backends use ``get_by_id``.
        """
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        started = time.perf_counter()
        reader = getattr(self._repo, "get_authoritative_employee", None)
        if reader is not None:
            record = reader(employee_id)
        else:
            record = self._repo.get_by_id(employee_id)
        return TimedResult(
            value=record, duration_seconds=time.perf_counter() - started
        )

    def create_employee(
        self,
        *,
        employee_id: int,
        name: str,
        department: str,
        salary: int,
        status: str | EmployeeStatus,
        idempotency_key: Optional[str] = None,
    ) -> TimedResult:
        try:
            payload = EmployeeCreate(
                employee_id=employee_id,
                name=name,
                department=department,
                salary=salary,
                status=EmployeeStatus(status)
                if not isinstance(status, EmployeeStatus)
                else status,
            )
        except ValidationError as exc:
            raise ValueError(str(exc)) from exc

        key = (idempotency_key or new_idempotency_key()).strip()
        started = time.perf_counter()
        try:
            record = self._repo.create(payload, idempotency_key=key)
        except WriteStateUnknownError as exc:
            # Preserve job_id for reconciliation; do not invent success
            raise WriteStateUnknownError(
                str(exc),
                job_id=exc.job_id,
                employee_id=exc.employee_id or employee_id,
                idempotency_key=exc.idempotency_key or key,
            ) from exc
        except (DuplicateEmployeeError, RepositoryError):
            raise
        return TimedResult(
            value=record,
            duration_seconds=time.perf_counter() - started,
            job_id=getattr(self._repo, "last_job_id", None),
            idempotency_key=key,
        )

    def update_employee(
        self,
        *,
        employee_id: int,
        expected_version: int,
        name: Optional[str] = None,
        department: Optional[str] = None,
        salary: Optional[int] = None,
        status: Optional[str | EmployeeStatus] = None,
    ) -> TimedResult:
        status_value: Optional[EmployeeStatus] = None
        if status is not None:
            status_value = (
                status
                if isinstance(status, EmployeeStatus)
                else EmployeeStatus(status)
            )
        try:
            payload = EmployeeUpdate(
                employee_id=employee_id,
                expected_version=expected_version,
                name=name,
                department=department,
                salary=salary,
                status=status_value,
            )
        except ValidationError as exc:
            raise ValueError(str(exc)) from exc

        if not payload.has_updates():
            raise ValueError("At least one field to update is required")

        started = time.perf_counter()
        try:
            record = self._repo.update(employee_id, payload)
        except (EmployeeNotFoundError, ConcurrencyConflictError, RepositoryError):
            raise
        return TimedResult(
            value=record,
            duration_seconds=time.perf_counter() - started,
            job_id=getattr(self._repo, "last_job_id", None),
        )

    def reconcile_create(
        self,
        *,
        job_id: str,
        employee_id: int,
        idempotency_key: Optional[str] = None,
    ) -> TimedResult:
        """Fabric-only: resolve a create whose poll timed out (UNKNOWN)."""
        reconcile = getattr(self._repo, "reconcile_create", None)
        if reconcile is None:
            raise RepositoryError("Create reconciliation is only supported for FABRIC")
        started = time.perf_counter()
        record = reconcile(
            job_id=job_id,
            employee_id=employee_id,
            idempotency_key=idempotency_key,
        )
        return TimedResult(
            value=record,
            duration_seconds=time.perf_counter() - started,
            job_id=job_id,
            idempotency_key=idempotency_key,
        )


def _records_to_dataframe(records: list[EmployeeRecord]) -> pd.DataFrame:
    if not records:
        return pd.DataFrame(
            columns=[
                "employee_id",
                "name",
                "department",
                "salary",
                "status",
                "version",
                "created_at",
                "updated_at",
            ]
        )
    return pd.DataFrame([r.model_dump() for r in records])
