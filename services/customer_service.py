"""Customer directory service. Validates input and delegates persistence."""

from __future__ import annotations

import time
from typing import Any, Optional

from services.customer_errors import CalledBatchResult
from services.customer_models import (
    DEFAULT_CUSTOMER_PAGE_SIZE,
    CustomerPage,
    CustomerRecord,
    normalize_called,
)
from services.employee_service import TimedResult


class CustomerService:
    """Paged customer reads and called-only updates."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    @property
    def backend_name(self) -> str:
        return self._repo.backend_name

    def warmup_sql_read(self) -> float:
        warmup = getattr(self._repo, "warmup_sql_read", None)
        if warmup is None:
            return 0.0
        return float(warmup())

    def list_customers(
        self,
        *,
        search: Optional[str] = None,
        called_filter: str = "All",
        page_index: int = 0,
        page_size: int = DEFAULT_CUSTOMER_PAGE_SIZE,
    ) -> TimedResult:
        if page_index < 0:
            raise ValueError("page_index must be >= 0")
        if page_size < 1:
            raise ValueError("page_size must be >= 1")
        started = time.perf_counter()
        page: CustomerPage = self._repo.get_page(
            search=search,
            called_filter=called_filter,
            page_index=page_index,
            page_size=page_size,
        )
        return TimedResult(
            value=page, duration_seconds=time.perf_counter() - started
        )

    def called_by_ids(
        self, customer_ids: list[str]
    ) -> dict[str, Optional[bool]]:
        return self._repo.called_by_ids(customer_ids)

    def update_called(
        self,
        *,
        customer_id: str,
        expected_called: Optional[bool],
        called: bool,
    ) -> TimedResult:
        if not isinstance(called, bool):
            raise ValueError("called must be a boolean")
        expected = normalize_called(expected_called)
        started = time.perf_counter()
        record: CustomerRecord = self._repo.update_called(
            customer_id,
            expected_called=expected,
            called=called,
        )
        return TimedResult(
            value=record,
            duration_seconds=time.perf_counter() - started,
            job_id=getattr(self._repo, "last_job_id", None),
        )

    def update_called_many(
        self,
        updates: list[dict[str, Any]],
    ) -> TimedResult:
        """Write every changed Called value in one repository call."""
        started = time.perf_counter()
        result: CalledBatchResult = self._repo.update_called_many(updates)
        return TimedResult(
            value=result,
            duration_seconds=time.perf_counter() - started,
            job_id=getattr(self._repo, "last_job_id", None),
        )
