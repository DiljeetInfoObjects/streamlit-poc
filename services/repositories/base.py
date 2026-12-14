"""Employee repository contract and shared exception semantics."""

from __future__ import annotations

from typing import Optional, Protocol, runtime_checkable

from services.employee_models import EmployeeCreate, EmployeeRecord, EmployeeUpdate
from services.fabric_read import ConnectionStatus


class RepositoryError(Exception):
    """Base error for repository operations."""


class EmployeeNotFoundError(RepositoryError):
    """Raised when an employee_id does not exist."""

    def __init__(self, employee_id: int) -> None:
        self.employee_id = employee_id
        super().__init__(f"Employee {employee_id} not found")


class DuplicateEmployeeError(RepositoryError):
    """Raised when creating an employee_id that already exists."""

    def __init__(self, employee_id: int) -> None:
        self.employee_id = employee_id
        super().__init__(f"Employee {employee_id} already exists")


class ConcurrencyConflictError(RepositoryError):
    """Raised when OCC expected_version does not match stored version."""

    def __init__(
        self,
        employee_id: int,
        *,
        expected_version: int,
        actual_version: Optional[int] = None,
    ) -> None:
        self.employee_id = employee_id
        self.expected_version = expected_version
        self.actual_version = actual_version
        actual = str(actual_version) if actual_version is not None else "unknown"
        super().__init__(
            f"Concurrency conflict for employee {employee_id}: "
            f"expected_version={expected_version}, actual_version={actual}"
        )


class WriteStateUnknownError(RepositoryError):
    """Raised when notebook execution outcome is unknown (e.g. poll timeout).

    Callers must reconcile using ``job_id`` and must not submit a duplicate create.
    """

    def __init__(
        self,
        message: str,
        *,
        job_id: str,
        employee_id: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> None:
        self.job_id = job_id
        self.employee_id = employee_id
        self.idempotency_key = idempotency_key
        super().__init__(message)


class WriteVerificationPendingError(WriteStateUnknownError):
    """Notebook completed, but SQL analytics has not yet reflected the write.

    Preserves ``job_id`` / ``idempotency_key`` so callers can reconcile without
    resubmitting the notebook job.
    """


class BackendConfigurationError(RepositoryError):
    """Raised when backend configuration is missing or invalid."""


@runtime_checkable
class EmployeeRepository(Protocol):
    """Common CRUD interface for local and Fabric backends."""

    @property
    def backend_name(self) -> str:
        """Human-readable backend label (LOCAL / FABRIC)."""
        ...

    def check_connection(self) -> ConnectionStatus:
        """Return non-sensitive connectivity / readiness status."""
        ...

    def get_all(
        self,
        *,
        search: Optional[str] = None,
        department: Optional[str] = None,
    ) -> list[EmployeeRecord]:
        """Return employees, optionally filtered."""
        ...

    def get_by_id(self, employee_id: int) -> Optional[EmployeeRecord]:
        """Return one employee or None if missing."""
        ...

    def create(
        self,
        employee: EmployeeCreate,
        *,
        idempotency_key: str,
    ) -> EmployeeRecord:
        """Insert a new employee.

        Raises DuplicateEmployeeError on confirmed duplicate employee_id.
        Raises WriteStateUnknownError when Fabric job outcome is unknown.
        """
        ...

    def update(self, employee_id: int, employee: EmployeeUpdate) -> EmployeeRecord:
        """Update an existing employee with OCC.

        Raises EmployeeNotFoundError if missing.
        Raises ConcurrencyConflictError if expected_version mismatches.
        """
        ...
