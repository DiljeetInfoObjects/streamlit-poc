"""Employee repository adapters and factory."""

from services.repositories.base import (
    BackendConfigurationError,
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
    EmployeeRepository,
    RepositoryError,
    WriteStateUnknownError,
    WriteVerificationPendingError,
)
from services.repositories.factory import create_employee_repository

__all__ = [
    "BackendConfigurationError",
    "ConcurrencyConflictError",
    "DuplicateEmployeeError",
    "EmployeeNotFoundError",
    "EmployeeRepository",
    "RepositoryError",
    "WriteStateUnknownError",
    "WriteVerificationPendingError",
    "create_employee_repository",
]
