"""Fabric Lakehouse adapter implementing EmployeeRepository.

Reads via SQL analytics endpoint. Writes via either:
- ``FABRIC_WRITE_MODE=notebook`` (default): Notebook REST submit + poll
- ``FABRIC_WRITE_MODE=delta_rs``: direct OneLake Delta via FabricDeltaWriteService

Never writes through the SQL analytics endpoint. Never falls back to SQLite.
Never silently retries a delta-rs write through the notebook writer.

OCC uses integer ``version``. Create uses idempotency keys.
Notebook poll timeouts are UNKNOWN — reconcile by job_id; do not resubmit creates.
Delta-rs uncertain commits use a ``delta_rs:…`` correlation id (not a notebook job).
"""

from __future__ import annotations

import time
from datetime import datetime
from typing import Any, Callable, Optional

import pandas as pd

from config.settings import FabricWriteMode, Settings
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

# Sleeps between SQL analytics visibility checks after a successful write.
_SQL_VISIBILITY_BACKOFF_SECONDS = (2, 4, 8, 12)

_DELTA_CORR_PREFIX = "delta_rs:"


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


def _delta_correlation_id(operation: str, employee_id: int, *, key: str = "") -> str:
    suffix = f":{key}" if key else ""
    return f"{_DELTA_CORR_PREFIX}{operation}:{employee_id}{suffix}"


class FabricEmployeeRepository:
    """EmployeeRepository backed by Fabric SQL read + mode-selected writer."""

    def __init__(
        self,
        settings: Settings,
        *,
        read_service: Optional[FabricReadService] = None,
        write_service: Optional[FabricWriteService] = None,
        delta_write_service: Optional[Any] = None,
        sleep_fn: Optional[Callable[[float], None]] = None,
    ) -> None:
        try:
            settings.require_sql_config()
            settings.require_write_config()
        except ValueError as exc:
            raise BackendConfigurationError(str(exc)) from exc

        self._settings = settings
        self._write_mode = settings.fabric_write_mode
        self._read = read_service or FabricReadService(settings=settings)
        self._sleep = sleep_fn or time.sleep
        self.last_job_id: Optional[str] = None

        self._write: Optional[FabricWriteService] = None
        self._delta_write: Any = None

        if self._write_mode == FabricWriteMode.DELTA_RS:
            # Construct delta writer only in this mode (avoids storage token init
            # and pyarrow/deltalake import when running notebook mode).
            if delta_write_service is not None:
                self._delta_write = delta_write_service
            else:
                from services.fabric_delta_write import FabricDeltaWriteService

                self._delta_write = FabricDeltaWriteService(settings=settings)
            # Do not construct FabricWriteService — no notebook credential use.
            self._write = write_service
            logger.info("Fabric write mode=delta_rs (direct OneLake Delta)")
        else:
            self._write = write_service or FabricWriteService(settings=settings)
            self._delta_write = None
            logger.info("Fabric write mode=notebook (RunNotebook jobs)")

    @property
    def backend_name(self) -> str:
        return "FABRIC"

    @property
    def write_mode(self) -> FabricWriteMode:
        return self._write_mode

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

        if self._write_mode == FabricWriteMode.DELTA_RS:
            return self._create_via_delta(employee, idempotency_key=key)

        # Notebook path: always submit — keys table is authoritative for replay.
        assert self._write is not None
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

    def _create_via_delta(
        self,
        employee: EmployeeCreate,
        *,
        idempotency_key: str,
    ) -> EmployeeRecord:
        from services.fabric_delta_write import (
            DeltaCommitConflictError,
            DeltaCommitUncertainError,
            FabricDeltaWriteError,
        )

        assert self._delta_write is not None
        corr = _delta_correlation_id(
            "create", employee.employee_id, key=idempotency_key
        )
        try:
            self._delta_write.create_employee(
                employee, idempotency_key=idempotency_key
            )
        except (
            DuplicateEmployeeError,
            ConcurrencyConflictError,
            EmployeeNotFoundError,
        ):
            raise
        except DeltaCommitUncertainError as exc:
            self.last_job_id = corr
            raise WriteStateUnknownError(
                f"Delta-rs create outcome uncertain for employee_id="
                f"{employee.employee_id}: {exc}. "
                f"Reconcile with correlation_id={corr}; do not resubmit "
                f"and do not fall back to notebook.",
                job_id=corr,
                employee_id=employee.employee_id,
                idempotency_key=idempotency_key,
            ) from exc
        except DeltaCommitConflictError as exc:
            # Definite Delta log conflict (not an uncertain commit).
            self.last_job_id = corr
            raise ConcurrencyConflictError(
                employee.employee_id,
                expected_version=0,
                actual_version=None,
            ) from exc
        except FabricDeltaWriteError as exc:
            raise RepositoryError(str(exc)) from exc

        self.last_job_id = corr
        logger.info(
            "Fabric delta_rs create confirmed correlation_id=%s employee_id=%s",
            corr,
            employee.employee_id,
        )
        return self._wait_for_create_visibility(
            employee.employee_id,
            job_id=corr,
            idempotency_key=idempotency_key,
        )

    def reconcile_create(
        self,
        *,
        job_id: str,
        employee_id: int,
        idempotency_key: Optional[str] = None,
    ) -> EmployeeRecord:
        """Re-check a prior create without submitting a new write.

        Routing is by **correlation id**, not the current ``FABRIC_WRITE_MODE``:
        - ``delta_rs:…`` → OneLake/SQL delta reconciliation (never Job Scheduler)
        - otherwise → poll existing Fabric notebook job via ``reconcile_job``

        Never starts a new notebook job. Preserves UNKNOWN + idempotency context.
        """
        if not job_id or not job_id.strip():
            raise ValueError("job_id is required")
        job_id = job_id.strip()

        if job_id.startswith(_DELTA_CORR_PREFIX):
            return self._reconcile_delta_create(
                correlation_id=job_id,
                employee_id=employee_id,
                idempotency_key=idempotency_key,
            )

        return self._reconcile_notebook_create(
            job_id=job_id,
            employee_id=employee_id,
            idempotency_key=idempotency_key,
        )

    def _reconcile_notebook_create(
        self,
        *,
        job_id: str,
        employee_id: int,
        idempotency_key: Optional[str],
    ) -> EmployeeRecord:
        """Poll an existing notebook job instance (no new submit)."""
        write = self._write
        if write is None:
            # delta_rs mode does not construct FabricWriteService by default;
            # build a one-off client so in-flight notebook UUIDs remain reconcilable
            # after a mode switch (status GET only — never submit).
            write = FabricWriteService(settings=self._settings)

        try:
            result = write.reconcile_job(job_id)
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

    def _reconcile_delta_create(
        self,
        *,
        correlation_id: str,
        employee_id: int,
        idempotency_key: Optional[str],
    ) -> EmployeeRecord:
        """Resolve a delta-rs create using the idempotency key when present.

        The idempotency key is the authoritative operation identity when provided
        and OneLake is readable. Never submits a notebook or delta write.
        """
        self.last_job_id = correlation_id
        key = (idempotency_key or "").strip() or None

        # --- Authoritative key path (when key + delta writer available) ---
        if key and self._delta_write is not None:
            try:
                key_row = self._delta_write.get_idempotency_record(key)
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "Delta-rs reconcile key read failed: %s",
                    type(exc).__name__,
                )
                # Cannot trust key state — fall through to employee visibility
                # checks, then UNKNOWN (do not assume create failed).
                key_row = None
            else:
                if key_row is not None:
                    bound_id = int(key_row["employee_id"])
                    if bound_id != int(employee_id):
                        logger.error(
                            "Delta-rs reconcile idempotency conflict key=%s "
                            "requested_employee_id=%s bound_employee_id=%s "
                            "correlation_id=%s",
                            key,
                            employee_id,
                            bound_id,
                            correlation_id,
                        )
                        raise DuplicateEmployeeError(employee_id)

                    # Key matches this employee_id — verify the employee row.
                    visible = self.get_by_id(employee_id)
                    if visible is not None:
                        return visible

                    delta_row = self._safe_delta_get_employee(employee_id)
                    if delta_row is not None:
                        return self._wait_for_create_visibility(
                            employee_id,
                            job_id=correlation_id,
                            idempotency_key=key,
                        )

                    raise WriteStateUnknownError(
                        f"Unresolved delta-rs create: idempotency key is present "
                        f"and bound to employee_id={employee_id}, but the "
                        f"employees row is missing from SQL and OneLake "
                        f"(two-table atomicity gap). "
                        f"correlation_id={correlation_id}. Do not resubmit; "
                        f"do not fall back to notebook.",
                        job_id=correlation_id,
                        employee_id=employee_id,
                        idempotency_key=key,
                    )

                # Key absent: do not assume the create failed. Check whether
                # the employee became visible anyway, else remain UNKNOWN.

        # --- Employee visibility (SQL then OneLake) ---
        visible = self.get_by_id(employee_id)
        if visible is not None:
            logger.info(
                "Delta-rs reconcile: employee_id=%s visible via SQL "
                "correlation_id=%s",
                employee_id,
                correlation_id,
            )
            return visible

        if self._delta_write is not None:
            delta_row = self._safe_delta_get_employee(employee_id)
            if delta_row is not None:
                return self._wait_for_create_visibility(
                    employee_id,
                    job_id=correlation_id,
                    idempotency_key=key,
                )

        raise WriteStateUnknownError(
            f"Unresolved delta-rs create: cannot determine outcome for "
            f"employee_id={employee_id} (correlation_id={correlation_id}"
            f"{f', idempotency_key present' if key else ', idempotency_key absent'}). "
            f"SQL/OneLake employee not visible"
            f"{'; idempotency key not found' if key else ''}. "
            f"Do not assume failure; do not resubmit; do not fall back to notebook.",
            job_id=correlation_id,
            employee_id=employee_id,
            idempotency_key=key,
        )

    def _safe_delta_get_employee(self, employee_id: int) -> Optional[EmployeeRecord]:
        assert self._delta_write is not None
        try:
            return self._delta_write.get_employee(employee_id)
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "Delta-rs reconcile OneLake employee read failed: %s",
                type(exc).__name__,
            )
            return None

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

        if self._write_mode == FabricWriteMode.DELTA_RS:
            return self._update_via_delta(employee_id, employee)

        assert self._write is not None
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

    def _update_via_delta(
        self,
        employee_id: int,
        employee: EmployeeUpdate,
    ) -> EmployeeRecord:
        from services.fabric_delta_write import (
            DeltaCommitConflictError,
            DeltaCommitUncertainError,
            FabricDeltaWriteError,
        )

        assert self._delta_write is not None
        corr = _delta_correlation_id("update", employee_id)
        try:
            self._delta_write.update_employee(employee_id, employee)
        except (
            DuplicateEmployeeError,
            ConcurrencyConflictError,
            EmployeeNotFoundError,
        ):
            raise
        except DeltaCommitUncertainError as exc:
            self.last_job_id = corr
            raise WriteStateUnknownError(
                f"Delta-rs update outcome uncertain for employee_id="
                f"{employee_id}: {exc}. correlation_id={corr}. "
                f"Do not fall back to notebook.",
                job_id=corr,
                employee_id=employee_id,
            ) from exc
        except DeltaCommitConflictError as exc:
            # Definite concurrent commit loss — map to OCC conflict, not UNKNOWN.
            self.last_job_id = corr
            actual = None
            refreshed = self.get_by_id(employee_id)
            if refreshed is not None:
                actual = refreshed.version
            raise ConcurrencyConflictError(
                employee_id,
                expected_version=employee.expected_version,
                actual_version=actual,
            ) from exc
        except FabricDeltaWriteError as exc:
            raise RepositoryError(str(exc)) from exc

        self.last_job_id = corr
        logger.info(
            "Fabric delta_rs update confirmed correlation_id=%s employee_id=%s",
            corr,
            employee_id,
        )
        return self._wait_for_update_visibility(
            employee_id,
            employee,
            job_id=corr,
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
            f"Write {job_id} completed but employee {employee_id} "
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
            f"Write {job_id} completed but employee {employee_id} "
            f"update (expected_version={employee.expected_version} → "
            f"{employee.expected_version + 1}) is not yet visible via SQL "
            f"endpoint after retries",
            job_id=job_id,
            employee_id=employee_id,
        )
