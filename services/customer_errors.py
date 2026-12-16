"""Customer write errors. Separate from the employee OCC exceptions."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional, Union

from services.customer_models import CustomerRecord
from services.repositories.base import RepositoryError


class CustomerNotFoundError(RepositoryError):
    """Raised when customer_id does not exist."""

    def __init__(self, customer_id: str) -> None:
        self.customer_id = customer_id
        super().__init__(f"Customer {customer_id} not found")


class CustomerConcurrencyConflictError(RepositoryError):
    """Raised when called no longer matches the value captured for the update.

    ``actual_called`` is None when the row is gone or the re-read failed.
    A conflict is a definite lost race. Callers must not resubmit the merge.
    """

    def __init__(
        self,
        customer_id: str,
        *,
        expected_called: Optional[bool],
        actual_called: Optional[bool] = None,
    ) -> None:
        self.customer_id = customer_id
        self.expected_called = expected_called
        self.actual_called = actual_called
        super().__init__(
            f"Concurrency conflict for customer {customer_id}: "
            f"expected_called={expected_called!r}, actual_called={actual_called!r}"
        )


CalledWriteError = Union[CustomerNotFoundError, CustomerConcurrencyConflictError]


@dataclass
class CalledBatchResult:
    """Rows saved by one called write, plus the rows that write did not change."""

    saved: list[CustomerRecord] = field(default_factory=list)
    errors: list[CalledWriteError] = field(default_factory=list)
