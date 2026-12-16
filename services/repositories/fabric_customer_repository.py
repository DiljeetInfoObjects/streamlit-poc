"""Fabric customer repository.

SQL Analytics reads pages. delta-rs updates ``called`` only.
There is no notebook writer and no SQLite fallback.
An uncertain Delta commit is returned as ``WriteStateUnknownError`` and is
not submitted again.
"""

from __future__ import annotations

from typing import Any, Optional

import pandas as pd

from config.settings import Settings
from services.customer_errors import (
    CalledBatchResult,
    CustomerConcurrencyConflictError,
    CustomerNotFoundError,
)
from services.customer_models import (
    CustomerPage,
    CustomerRecord,
    called_equal,
    normalize_called,
    prepared_called_writes,
)
from services.fabric_delta_write import (
    CustomerDeltaIntegrityError,
    DeltaCommitConflictError,
    DeltaCommitUncertainError,
    DeltaIntegrityError,
    FabricDeltaWriteError,
    FabricDeltaWriteService,
)
from services.fabric_read import FabricReadError, FabricReadService
from services.logging_config import get_logger
from services.repositories.base import (
    BackendConfigurationError,
    RepositoryError,
    WriteStateUnknownError,
)

logger = get_logger(__name__)


def _require_customer_fabric_config(settings: Settings) -> None:
    try:
        settings.require_sql_config()
    except ValueError as exc:
        raise BackendConfigurationError(str(exc)) from exc
    missing = [
        name
        for name, value in (
            ("FABRIC_WORKSPACE_ID", settings.fabric_workspace_id),
            ("FABRIC_LAKEHOUSE_ID", settings.fabric_lakehouse_id),
        )
        if not value
    ]
    if missing:
        raise BackendConfigurationError(
            "Missing required customer write configuration: " + ", ".join(missing)
        )


class FabricCustomerRepository:
    """Customer pages from SQL and called updates from OneLake Delta."""

    def __init__(
        self,
        settings: Settings,
        *,
        read_service: Optional[FabricReadService] = None,
        delta_write_service: Optional[Any] = None,
    ) -> None:
        _require_customer_fabric_config(settings)
        self._settings = settings
        self._read = read_service or FabricReadService(settings=settings)
        if delta_write_service is not None:
            self._delta = delta_write_service
        else:
            self._delta = FabricDeltaWriteService(settings=settings)
        self.last_job_id: Optional[str] = None

    @property
    def backend_name(self) -> str:
        return "FABRIC"

    def warmup_sql_read(self) -> float:
        return float(self._read.warmup_connection())

    def get_page(
        self,
        *,
        search: Optional[str],
        called_filter: str,
        page_index: int,
        page_size: int,
    ) -> CustomerPage:
        try:
            frame, total = self._read.list_customers_page(
                search=search,
                called_filter=called_filter,
                page_index=page_index,
                page_size=page_size,
            )
        except FabricReadError as exc:
            raise RepositoryError(str(exc)) from exc
        return CustomerPage(
            rows=_frame_to_records(frame),
            total=int(total),
            page_index=page_index,
            page_size=page_size,
        )

    def called_by_ids(self, customer_ids: list[str]) -> dict[str, Optional[bool]]:
        try:
            raw = self._read.customer_called_by_ids(customer_ids)
        except FabricReadError as exc:
            raise RepositoryError(str(exc)) from exc
        return {
            customer_id: normalize_called(value) for customer_id, value in raw.items()
        }

    def update_called(
        self,
        customer_id: str,
        *,
        expected_called: Optional[bool],
        called: bool,
    ) -> CustomerRecord:
        corr = f"delta_rs:customer_called:{customer_id.strip()}"
        try:
            confirmed = self._delta.update_customer_called(
                customer_id,
                expected_called=expected_called,
                called=called,
            )
        except (
            CustomerNotFoundError,
            CustomerConcurrencyConflictError,
            CustomerDeltaIntegrityError,
            DeltaIntegrityError,
        ):
            raise
        except DeltaCommitUncertainError as exc:
            self.last_job_id = corr
            raise WriteStateUnknownError(
                f"Delta-rs called update outcome uncertain for customer_id="
                f"{customer_id}: {exc}. correlation_id={corr}. "
                "Do not retry automatically.",
                job_id=corr,
            ) from exc
        except DeltaCommitConflictError as exc:
            # The merge lost the Delta log race. Re-read once. Do not merge again.
            self.last_job_id = corr
            actual = self._actual_called_after_conflict(customer_id)
            raise CustomerConcurrencyConflictError(
                customer_id.strip(),
                expected_called=normalize_called(expected_called),
                actual_called=actual,
            ) from exc
        except FabricDeltaWriteError as exc:
            raise RepositoryError(str(exc)) from exc

        self.last_job_id = corr
        logger.info(
            "Delta-rs customer called update confirmed correlation_id=%s "
            "customer_id=%s called=%s",
            corr,
            confirmed.customer_id,
            confirmed.called,
        )
        return confirmed

    def update_called_many(
        self,
        updates: list[dict[str, Any]],
    ) -> CalledBatchResult:
        """One compare-and-swap MERGE for every changed row.

        A lost commit is re-read once and is not merged again. An uncertain
        commit is not retried.
        """
        corr = "delta_rs:customer_called_batch"
        try:
            return self._delta.update_customers_called(updates)
        except (
            CustomerNotFoundError,
            CustomerConcurrencyConflictError,
            CustomerDeltaIntegrityError,
            DeltaIntegrityError,
        ):
            raise
        except DeltaCommitUncertainError as exc:
            self.last_job_id = corr
            raise WriteStateUnknownError(
                "Delta-rs called batch update outcome uncertain: "
                f"{exc}. correlation_id={corr}. Do not retry automatically.",
                job_id=corr,
            ) from exc
        except DeltaCommitConflictError:
            self.last_job_id = corr
            return self._result_after_lost_batch(updates)
        except FabricDeltaWriteError as exc:
            raise RepositoryError(str(exc)) from exc

    def _result_after_lost_batch(
        self,
        updates: list[dict[str, Any]],
    ) -> CalledBatchResult:
        prepared = prepared_called_writes(updates)
        found = self._delta.get_customers(
            [customer_id for customer_id, _, _ in prepared]
        )
        saved: list[CustomerRecord] = []
        errors: list[CustomerNotFoundError | CustomerConcurrencyConflictError] = []
        for customer_id, expected, called in prepared:
            current = found.get(customer_id)
            if current is None:
                errors.append(CustomerNotFoundError(customer_id))
                continue
            if called_equal(current.called, called):
                saved.append(current)
                continue
            errors.append(
                CustomerConcurrencyConflictError(
                    customer_id,
                    expected_called=expected,
                    actual_called=current.called,
                )
            )
        return CalledBatchResult(saved=saved, errors=errors)

    def _actual_called_after_conflict(self, customer_id: str) -> Optional[bool]:
        try:
            current = self._delta.get_customer(customer_id)
        except FabricDeltaWriteError:
            logger.warning(
                "Customer conflict re-read failed customer_id=%s",
                customer_id,
            )
            return None
        if current is None:
            return None
        return current.called


def _frame_to_records(frame: pd.DataFrame) -> list[CustomerRecord]:
    if frame is None or frame.empty:
        return []
    records: list[CustomerRecord] = []
    for _, row in frame.iterrows():
        records.append(
            CustomerRecord(
                customer_id=str(row["customer_id"]),
                customer_name=row.get("customer_name"),
                city=row.get("city"),
                segment=row.get("segment"),
                called=row.get("called"),
            )
        )
    return records
