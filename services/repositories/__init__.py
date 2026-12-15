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
def __getattr__(name: str):
    """Load the factory on first use so error types can import the base module."""
    if name == "create_employee_repository":
        from services.repositories.factory import create_employee_repository

        return create_employee_repository
    if name == "create_customer_repository":
        from services.repositories.factory import create_customer_repository

        return create_customer_repository
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "BackendConfigurationError",
    "ConcurrencyConflictError",
    "DuplicateEmployeeError",
    "EmployeeNotFoundError",
    "EmployeeRepository",
    "RepositoryError",
    "WriteStateUnknownError",
    "WriteVerificationPendingError",
    "create_customer_repository",
    "create_employee_repository",
]
