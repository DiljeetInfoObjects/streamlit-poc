"""Direct OneLake Delta writes via delta-rs.

Selected by ``FABRIC_WRITE_MODE=delta_rs`` in ``FabricEmployeeRepository``.
Default production mode remains ``notebook`` (FabricWriteService).

Read path remains SQL Analytics. This module never falls back to the notebook
writer or SQLite, and the repository must not auto-retry delta-rs failures
through notebooks.

Atomicity / concurrency limitations
-----------------------------------
Create touches **two** Delta tables (``employee_create_keys`` then
``employees``) in **separate** commits. There is no cross-table transaction.
A crash or concurrent writer between those commits can leave an idempotency
key claimed without a matching employee row (or the reverse under races).
Delta does **not** enforce primary-key uniqueness on ``employee_id``; this
writer checks existence then merges, which is best-effort under concurrency.
Do not run notebook and delta_rs writers against the same tables concurrently.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Optional, Protocol

import pyarrow as pa

from config.settings import Settings, get_settings
from services.customer_errors import (
    CalledBatchResult,
    CustomerConcurrencyConflictError,
    CustomerNotFoundError,
)
from services.customer_models import (
    CustomerRecord,
    called_equal,
    normalize_called,
    prepared_called_writes,
)
from services.employee_models import EmployeeCreate, EmployeeRecord, EmployeeUpdate
from services.logging_config import get_logger
from services.repositories.base import (
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
    RepositoryError,
)

logger = get_logger(__name__)

STORAGE_SCOPE = "https://storage.azure.com/.default"
ONELAKE_DFS_HOST = "onelake.dfs.fabric.microsoft.com"
CREATE_KEYS_TABLE = "employee_create_keys"

# Verified delta-rs 1.7.0 OneLake profile (spike).
_STORAGE_OPTION_KEYS = ("azure_storage_account_name", "azure_storage_token", "azure_use_fabric_endpoint")


class FabricDeltaWriteError(RepositoryError):
    """Infrastructure / protocol failure for direct Delta writes."""


class DeltaCommitConflictError(FabricDeltaWriteError):
    """Raised when a Delta log commit loses a concurrent transaction race."""


class DeltaCommitUncertainError(FabricDeltaWriteError):
    """Raised when commit success cannot be confirmed; never treat as success."""


class DeltaIntegrityError(FabricDeltaWriteError):
    """A Delta commit succeeded and changed more than one employee row.

    ``employee_id`` must identify one row. This is not a failed write: the
    commit is already durable. ``affected_rows`` is the merge metric count.
    """

    def __init__(
        self,
        *,
        operation: str,
        employee_id: int,
        affected_rows: int,
    ) -> None:
        self.operation = operation
        self.employee_id = employee_id
        self.affected_rows = affected_rows
        super().__init__(
            f"Delta commit succeeded during {operation} for employee_id={employee_id} "
            f"but affected_rows={affected_rows}. employee_id must identify one row. "
            "This is a data integrity violation, not a failed write."
        )


class CustomerDeltaIntegrityError(FabricDeltaWriteError):
    """A customer merge committed and updated more than one row.

    The commit is already durable. ``customer_id`` must identify one row.
    """

    def __init__(
        self,
        *,
        operation: str,
        customer_id: str,
        affected_rows: int,
    ) -> None:
        self.operation = operation
        self.customer_id = customer_id
        self.affected_rows = affected_rows
        super().__init__(
            f"Delta commit succeeded during {operation} for customer_id={customer_id} "
            f"but affected_rows={affected_rows}. customer_id must identify one row. "
            "This is a data integrity violation, not a failed write."
        )


# Merge metrics dict from deltalake 1.7.0 (pinned). Confirmed against the
# installed _internal binary and a production update of employee 2050.
DELTA_RS_1_7_0_MERGE_METRIC_KEYS = frozenset(
    {
        "execution_time_ms",
        "num_output_rows",
        "num_source_rows",
        "num_target_files_added",
        "num_target_files_removed",
        "num_target_files_scanned",
        "num_target_files_skipped_during_scan",
        "num_target_rows_copied",
        "num_target_rows_deleted",
        "num_target_rows_inserted",
        "num_target_rows_updated",
        "rewrite_time_ms",
        "scan_time_ms",
    }
)

# Columns placed in the employees merge payload. committed_version is not one of them.
EMPLOYEE_MERGE_FIELDS = (
    "employee_id",
    "name",
    "department",
    "salary",
    "status",
    "version",
    "created_at",
    "updated_at",
)


class _DeltaTableLike(Protocol):
    def version(self) -> int: ...

    def update_incremental(self) -> None: ...

    def to_pyarrow_table(self, *args: Any, **kwargs: Any) -> pa.Table: ...

    def merge(self, *args: Any, **kwargs: Any) -> Any: ...


DeltaTableFactory = Callable[[str, dict[str, str]], _DeltaTableLike]


def build_table_uri(
    *,
    workspace_id: str,
    lakehouse_id: str,
    schema: str,
    table: str,
) -> str:
    """GUID-based ABFS URI: ``…/{lakehouse}/Tables/{schema}/{table}``."""
    ws = workspace_id.strip().strip("/")
    lh = lakehouse_id.strip().strip("/")
    sch = schema.strip().strip("/")
    tbl = table.strip().strip("/")
    return f"abfss://{ws}@{ONELAKE_DFS_HOST}/{lh}/Tables/{sch}/{tbl}"


def build_storage_options(token: str) -> dict[str, str]:
    """Storage options accepted by delta-rs against OneLake Fabric endpoints."""
    if not token:
        raise FabricDeltaWriteError("Empty storage token")
    return {
        "azure_storage_account_name": "onelake",
        "azure_storage_token": token,
        "azure_use_fabric_endpoint": "true",
    }


def _table_label(uri: str) -> str:
    return uri.rstrip("/").rsplit("/", 1)[-1]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _as_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    if hasattr(value, "to_pydatetime"):
        dt = value.to_pydatetime()
        return dt.replace(tzinfo=None) if getattr(dt, "tzinfo", None) else dt
    text = str(value).strip()
    if not text or text.lower() in {"nat", "none", "null"}:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        return None


def _row_dict_from_table(table: pa.Table) -> Optional[dict[str, Any]]:
    if table is None or table.num_rows == 0:
        return None
    return {col: table.column(col)[0].as_py() for col in table.column_names}


def _merge_metric_count(metrics: Mapping[str, Any], key: str, *, operation: str) -> int:
    """Return one 1.7.0 merge count, or uncertain if the metrics shape is wrong."""
    if set(metrics) != DELTA_RS_1_7_0_MERGE_METRIC_KEYS:
        raise DeltaCommitUncertainError(
            f"Delta merge for {operation} returned metrics keys "
            f"{sorted(metrics)}; expected deltalake 1.7.0 merge metrics. "
            "Commit outcome is uncertain."
        )
    value = metrics.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise DeltaCommitUncertainError(
            f"Delta merge for {operation} has non-integer {key}={value!r}. "
            "Commit outcome is uncertain."
        )
    return value


def _written_row_matches(written: Mapping[str, Any], record: EmployeeRecord) -> bool:
    """Every column written by the employees merge must match the read-back row."""
    if set(written) != set(EMPLOYEE_MERGE_FIELDS):
        return False
    actual = {
        "employee_id": int(record.employee_id),
        "name": str(record.name),
        "department": str(record.department),
        "salary": int(record.salary),
        "status": str(record.status),
        "version": int(record.version),
        "created_at": _as_datetime(record.created_at),
        "updated_at": _as_datetime(record.updated_at),
    }
    for key in EMPLOYEE_MERGE_FIELDS:
        expected = written[key]
        got = actual[key]
        if key in ("created_at", "updated_at"):
            if _as_datetime(expected) != got:
                return False
        elif key in ("employee_id", "salary", "version"):
            if int(expected) != int(got):
                return False
        elif str(expected) != str(got):
            return False
    return True


def _employee_record_from_row(row: Mapping[str, Any]) -> EmployeeRecord:
    version = row.get("version")
    try:
        version_i = int(version) if version is not None else 1
    except (TypeError, ValueError):
        version_i = 1
    return EmployeeRecord(
        employee_id=int(row["employee_id"]),
        name=str(row["name"]),
        department=str(row["department"]),
        salary=int(row["salary"]),
        status=str(row["status"]),
        version=version_i,
        created_at=_as_datetime(row.get("created_at")),
        updated_at=_as_datetime(row.get("updated_at")),
    )


def _is_commit_conflict(exc: BaseException) -> bool:
    name = type(exc).__name__
    text = str(exc).lower()
    if name == "CommitFailedError":
        return True
    markers = (
        "concurrent",
        "metadata changed",
        "transaction failed",
        "commit failed",
        "version mismatch",
        "conflict",
    )
    return any(m in text for m in markers) and (
        "delta" in text or "commit" in text or name.endswith("Error")
    )


class FabricDeltaWriteService:
    """Read/write helpers for ``dbo.employees`` and ``dbo.employee_create_keys``.

    Not integrated into ``FabricEmployeeRepository`` in Phase 1.
    """

    def __init__(
        self,
        settings: Optional[Settings] = None,
        *,
        credential: Any = None,
        delta_table_factory: Optional[DeltaTableFactory] = None,
        token_provider: Optional[Callable[[], str]] = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._credential = credential
        self._delta_table_factory = delta_table_factory
        self._token_provider = token_provider
        self._cached_token: Optional[str] = None

    def require_onelake_config(self) -> tuple[str, str]:
        """Return (workspace_id, lakehouse_id) or raise."""
        missing = [
            name
            for name, value in (
                ("FABRIC_WORKSPACE_ID", self._settings.fabric_workspace_id),
                ("FABRIC_LAKEHOUSE_ID", self._settings.fabric_lakehouse_id),
            )
            if not value
        ]
        if missing:
            raise FabricDeltaWriteError(
                "Missing OneLake configuration: " + ", ".join(missing)
            )
        assert self._settings.fabric_workspace_id
        assert self._settings.fabric_lakehouse_id
        return (
            self._settings.fabric_workspace_id.strip(),
            self._settings.fabric_lakehouse_id.strip(),
        )

    def employees_uri(self) -> str:
        ws, lh = self.require_onelake_config()
        return build_table_uri(
            workspace_id=ws,
            lakehouse_id=lh,
            schema=self._settings.fabric_schema or "dbo",
            table=self._settings.fabric_employees_table or "employees",
        )

    def customers_uri(self) -> str:
        ws, lh = self.require_onelake_config()
        return build_table_uri(
            workspace_id=ws,
            lakehouse_id=lh,
            schema=self._settings.fabric_schema or "dbo",
            table=self._settings.fabric_customers_table or "customers_poc",
        )

    def create_keys_uri(self) -> str:
        ws, lh = self.require_onelake_config()
        return build_table_uri(
            workspace_id=ws,
            lakehouse_id=lh,
            schema=self._settings.fabric_schema or "dbo",
            table=CREATE_KEYS_TABLE,
        )

    def acquire_storage_token(self) -> str:
        """Acquire a storage token; never log the token value."""
        if self._token_provider is not None:
            token = self._token_provider()
            if not token:
                raise FabricDeltaWriteError("Empty storage token from token_provider")
            self._cached_token = token
            return token

        from azure.identity import DefaultAzureCredential

        credential = self._credential
        if credential is None:
            credential = DefaultAzureCredential(
                exclude_interactive_browser_credential=True
            )
            self._credential = credential

        logger.info(
            "Acquiring OneLake storage token scope=%s via DefaultAzureCredential",
            STORAGE_SCOPE,
        )
        try:
            access = credential.get_token(STORAGE_SCOPE)
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "Storage token acquisition failed: %s", type(exc).__name__
            )
            raise FabricDeltaWriteError(
                f"Failed to acquire storage token: {type(exc).__name__}"
            ) from exc

        if not access or not getattr(access, "token", None):
            raise FabricDeltaWriteError("Empty storage token returned")

        logger.info(
            "Storage token acquired expires_on=%s",
            getattr(access, "expires_on", None),
        )
        self._cached_token = access.token
        return access.token

    def storage_options(self, *, refresh: bool = False) -> dict[str, str]:
        if refresh or not self._cached_token:
            self.acquire_storage_token()
        assert self._cached_token
        return build_storage_options(self._cached_token)

    def _open_table(
        self,
        uri: str,
        *,
        purpose: str,
        refresh_token: bool = False,
    ) -> _DeltaTableLike:
        """Open one Delta table. Caller must not store the result on this service."""
        from deltalake import DeltaTable

        options = self.storage_options(refresh=refresh_token)
        label = _table_label(uri)
        factory = self._delta_table_factory or (
            lambda u, o: DeltaTable(u, storage_options=o)
        )
        started = time.perf_counter()
        try:
            table = factory(uri, options)
        except Exception as exc:  # noqa: BLE001
            raise FabricDeltaWriteError(
                f"Failed to open Delta table: {type(exc).__name__}: {exc}"
            ) from exc
        # version() validates that the log loaded with the constructor.
        try:
            _ = table.version()
        except Exception as exc:  # noqa: BLE001
            raise FabricDeltaWriteError(
                f"Delta table opened but version() failed: {type(exc).__name__}"
            ) from exc
        # Keys only — the token value lives in options and must not be logged.
        self._log_delta_timing(
            phase="open",
            table=label,
            purpose=purpose,
            started=started,
            uri=uri,
            storage_option_keys=sorted(options.keys()),
        )
        return table

    def _refresh_snapshot(
        self,
        table: _DeltaTableLike,
        *,
        purpose: str,
        table_label: str,
    ) -> None:
        """Load commits that arrived after this object was opened. Not a new client."""
        started = time.perf_counter()
        try:
            table.update_incremental()
        except Exception as exc:  # noqa: BLE001
            raise FabricDeltaWriteError(
                f"Delta snapshot refresh failed during {purpose}: "
                f"{type(exc).__name__}"
            ) from exc
        self._log_delta_timing(
            phase="refresh",
            table=table_label,
            purpose=purpose,
            started=started,
        )

    def _query_table(
        self,
        table: _DeltaTableLike,
        *,
        filters: list[tuple[str, str, Any]],
        purpose: str,
        table_label: str,
        phase: str,
    ) -> Optional[dict[str, Any]]:
        started = time.perf_counter()
        try:
            arrow = table.to_pyarrow_table(filters=filters)
        finally:
            self._log_delta_timing(
                phase=phase,
                table=table_label,
                purpose=purpose,
                started=started,
            )
        return _row_dict_from_table(arrow)

    def _log_delta_timing(
        self,
        *,
        phase: str,
        table: str,
        purpose: str,
        started: float,
        uri: Optional[str] = None,
        storage_option_keys: Optional[list[str]] = None,
    ) -> None:
        duration_ms = (time.perf_counter() - started) * 1000
        if uri is None:
            logger.info(
                "delta_timing phase=%s table=%s purpose=%s duration_ms=%.1f",
                phase,
                table,
                purpose,
                duration_ms,
            )
            return
        logger.info(
            "delta_timing phase=open table=%s purpose=%s duration_ms=%.1f "
            "uri=%s storage_option_keys=%s",
            table,
            purpose,
            duration_ms,
            uri,
            storage_option_keys,
        )

    def validate_tables(self) -> dict[str, int]:
        """Open both tables and return their current Delta versions."""
        employees = self._open_table(
            self.employees_uri(),
            purpose="validate_tables",
            refresh_token=True,
        )
        keys = self._open_table(self.create_keys_uri(), purpose="validate_tables")
        return {
            "employees_version": int(employees.version()),
            "employee_create_keys_version": int(keys.version()),
        }

    def get_employee(self, employee_id: int) -> Optional[EmployeeRecord]:
        """Latest employee on a new table object. Not reused by create or update."""
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        table = self._open_table(self.employees_uri(), purpose="get_employee")
        self._refresh_snapshot(
            table, purpose="get_employee", table_label="employees"
        )
        row = self._query_table(
            table,
            filters=[("employee_id", "=", int(employee_id))],
            purpose="get_employee",
            table_label="employees",
            phase="read",
        )
        if row is None:
            return None
        return _employee_record_from_row(row)

    def get_idempotency_record(self, idempotency_key: str) -> Optional[dict[str, Any]]:
        key = (idempotency_key or "").strip()
        if not key:
            raise ValueError("idempotency_key is required")
        table = self._open_table(
            self.create_keys_uri(), purpose="get_idempotency_record"
        )
        self._refresh_snapshot(
            table,
            purpose="get_idempotency_record",
            table_label=CREATE_KEYS_TABLE,
        )
        return self._query_table(
            table,
            filters=[("idempotency_key", "=", key)],
            purpose="get_idempotency_record",
            table_label=CREATE_KEYS_TABLE,
            phase="read",
        )

    def _employee_source_table(self, row: Mapping[str, Any]) -> pa.Table:
        created = _as_datetime(row["created_at"]) or _utc_now()
        updated = _as_datetime(row["updated_at"]) or _utc_now()
        return pa.table(
            {
                "employee_id": pa.array([int(row["employee_id"])], type=pa.int32()),
                "name": pa.array([str(row["name"])], type=pa.string()),
                "department": pa.array([str(row["department"])], type=pa.string()),
                "salary": pa.array([int(row["salary"])], type=pa.int32()),
                "status": pa.array([str(row["status"])], type=pa.string()),
                "version": pa.array([int(row["version"])], type=pa.int32()),
                "created_at": pa.array([created], type=pa.timestamp("us")),
                "updated_at": pa.array([updated], type=pa.timestamp("us")),
            }
        )

    def _keys_source_table(self, row: Mapping[str, Any]) -> pa.Table:
        created = _as_datetime(row["created_at"]) or _utc_now()
        return pa.table(
            {
                "idempotency_key": pa.array(
                    [str(row["idempotency_key"])], type=pa.string()
                ),
                "employee_id": pa.array([int(row["employee_id"])], type=pa.int32()),
                "operation": pa.array([str(row["operation"])], type=pa.string()),
                "status": pa.array([str(row["status"])], type=pa.string()),
                "created_at": pa.array([created], type=pa.timestamp("us")),
            }
        )

    def _execute_merge(
        self,
        delta_table: _DeltaTableLike,
        *,
        source: pa.Table,
        predicate: str,
        when_matched_update_all: bool = False,
        when_not_matched_insert_all: bool = False,
        matched_predicate: Optional[str] = None,
        matched_updates: Optional[Mapping[str, str]] = None,
        operation: str,
        table_label: str,
    ) -> dict[str, Any]:
        started = time.perf_counter()
        try:
            merger = delta_table.merge(
                source=source,
                predicate=predicate,
                source_alias="s",
                target_alias="t",
            )
            if matched_updates is not None and when_matched_update_all:
                raise FabricDeltaWriteError(
                    "matched_updates and when_matched_update_all are mutually exclusive"
                )
            if matched_updates is not None:
                merger = merger.when_matched_update(updates=dict(matched_updates))
            elif when_matched_update_all:
                merger = merger.when_matched_update_all(predicate=matched_predicate)
            if when_not_matched_insert_all:
                merger = merger.when_not_matched_insert_all()
            metrics = merger.execute()
        except Exception as exc:  # noqa: BLE001
            if _is_commit_conflict(exc):
                logger.error(
                    "Delta commit conflict during %s: %s",
                    operation,
                    type(exc).__name__,
                )
                raise DeltaCommitConflictError(
                    f"Delta transaction conflict during {operation}: "
                    f"{type(exc).__name__}"
                ) from exc
            logger.error(
                "Delta merge failed during %s: %s",
                operation,
                type(exc).__name__,
            )
            raise FabricDeltaWriteError(
                f"Delta merge failed during {operation}: {type(exc).__name__}"
            ) from exc
        finally:
            self._log_delta_timing(
                phase="merge",
                table=table_label,
                purpose=operation,
                started=started,
            )

        if metrics is None:
            raise DeltaCommitUncertainError(
                f"Delta merge for {operation} returned no metrics; "
                "commit outcome is uncertain"
            )
        if not isinstance(metrics, dict):
            # Some mocks may return MagicMock — treat non-dict as uncertain in prod.
            raise DeltaCommitUncertainError(
                f"Delta merge for {operation} returned unexpected metrics type; "
                "commit outcome is uncertain"
            )
        return metrics

    def create_employee(
        self,
        employee: EmployeeCreate,
        *,
        idempotency_key: str,
    ) -> EmployeeRecord:
        """Insert an employee with idempotency-key semantics (two Delta commits).

        Same key → return existing employee (replay). Existing ``employee_id``
        with a different key → ``DuplicateEmployeeError``. New rows start at
        ``version=1``.
        """
        key = (idempotency_key or "").strip()
        if not key:
            raise ValueError("idempotency_key is required")

        # One object per table for this call. Dropped when the method returns.
        keys = self._open_table(self.create_keys_uri(), purpose="create_employee")
        prior = self._read_idempotency_key(keys, key, purpose="create_idempotency_lookup")
        if prior is not None:
            return self._replay_existing_create(employee, key, prior)

        employees = self._open_table(self.employees_uri(), purpose="create_employee")
        if self._read_employee_record(
            employees,
            int(employee.employee_id),
            purpose="create_duplicate_check",
            phase="read",
        ) is not None:
            raise DuplicateEmployeeError(employee.employee_id)

        now = _utc_now()

        # Refresh again so a key committed during the employee check is visible
        # before we write our own claim.
        prior = self._read_idempotency_key(keys, key, purpose="create_claim")
        if prior is not None:
            return self._replay_existing_create(employee, key, prior, employees)

        key_source = self._keys_source_table(
            {
                "idempotency_key": key,
                "employee_id": int(employee.employee_id),
                "operation": "insert",
                "status": "completed",
                "created_at": now,
            }
        )
        key_metrics = self._execute_merge(
            keys,
            source=key_source,
            predicate="t.idempotency_key = s.idempotency_key",
            when_not_matched_insert_all=True,
            operation="claim_idempotency_key",
            table_label=CREATE_KEYS_TABLE,
        )
        # Shape check only. Zero inserted rows are resolved by the key re-read
        # below. Idempotent replay of a stored key happens before this merge.
        _merge_metric_count(
            key_metrics,
            "num_target_rows_inserted",
            operation="claim_idempotency_key",
        )

        claimed = self._read_idempotency_key(
            keys, key, purpose="create_claim_readback", phase="readback"
        )
        if claimed is None:
            raise DeltaCommitUncertainError(
                "Idempotency key claim did not become visible; outcome uncertain"
            )
        if int(claimed["employee_id"]) != int(employee.employee_id):
            raise DuplicateEmployeeError(employee.employee_id)

        # Another writer may have inserted the employee after our existence check.
        already = self._read_employee_record(
            employees,
            int(employee.employee_id),
            purpose="create_race_check",
            phase="read",
        )
        if already is not None:
            logger.info(
                "Create treated as replay after key claim employee_id=%s",
                employee.employee_id,
            )
            return already

        written = {
            "employee_id": int(employee.employee_id),
            "name": employee.name,
            "department": employee.department,
            "salary": int(employee.salary),
            "status": employee.status.value,
            "version": 1,
            "created_at": now,
            "updated_at": now,
        }
        emp_source = self._employee_source_table(written)
        metrics = self._execute_merge(
            employees,
            source=emp_source,
            predicate="t.employee_id = s.employee_id",
            when_not_matched_insert_all=True,
            operation="insert_employee",
            table_label="employees",
        )
        inserted = _merge_metric_count(
            metrics,
            "num_target_rows_inserted",
            operation="insert_employee",
        )
        if inserted > 1:
            raise DeltaIntegrityError(
                operation="insert_employee",
                employee_id=int(employee.employee_id),
                affected_rows=inserted,
            )

        landed = self._read_employee_record(
            employees,
            int(employee.employee_id),
            purpose="create_readback",
            phase="readback",
        )
        if inserted == 0:
            if landed is not None:
                raise DuplicateEmployeeError(employee.employee_id)
            raise DeltaCommitUncertainError(
                f"Employee insert for employee_id={employee.employee_id} "
                "inserted no rows and the employee is not visible; outcome uncertain"
            )
        confirmed = self._accept_verified_row(
            landed,
            written=written,
            committed_version=1,
            operation="insert_employee",
        )
        logger.info(
            "Delta create succeeded employee_id=%s version=1 latest_version=%s "
            "committed_version=%s",
            employee.employee_id,
            confirmed.version,
            confirmed.committed_version,
        )
        return confirmed

    def _read_idempotency_key(
        self,
        keys: _DeltaTableLike,
        key: str,
        *,
        purpose: str,
        phase: str = "read",
    ) -> Optional[dict[str, Any]]:
        self._refresh_snapshot(
            keys, purpose=purpose, table_label=CREATE_KEYS_TABLE
        )
        return self._query_table(
            keys,
            filters=[("idempotency_key", "=", key)],
            purpose=purpose,
            table_label=CREATE_KEYS_TABLE,
            phase=phase,
        )

    def _read_employee_record(
        self,
        employees: _DeltaTableLike,
        employee_id: int,
        *,
        purpose: str,
        phase: str,
    ) -> Optional[EmployeeRecord]:
        self._refresh_snapshot(
            employees, purpose=purpose, table_label="employees"
        )
        row = self._query_table(
            employees,
            filters=[("employee_id", "=", int(employee_id))],
            purpose=purpose,
            table_label="employees",
            phase=phase,
        )
        if row is None:
            return None
        return _employee_record_from_row(row)

    def _replay_existing_create(
        self,
        employee: EmployeeCreate,
        key: str,
        prior: Mapping[str, Any],
        employees: Optional[_DeltaTableLike] = None,
    ) -> EmployeeRecord:
        bound_id = int(prior["employee_id"])
        if bound_id != int(employee.employee_id):
            raise DuplicateEmployeeError(employee.employee_id)
        if employees is None:
            # Key was already present. This is the one employees open for the call.
            existing = self.get_employee(bound_id)
        else:
            existing = self._read_employee_record(
                employees,
                bound_id,
                purpose="create_replay",
                phase="read",
            )
        if existing is None:
            raise FabricDeltaWriteError(
                f"Idempotency key {key!r} is bound to employee_id={bound_id} "
                "but the employees row is missing (two-table atomicity gap)"
            )
        logger.info(
            "Idempotent create replay key_present employee_id=%s",
            bound_id,
        )
        return existing

    def _require_current_employee(
        self,
        employees: _DeltaTableLike,
        employee_id: int,
        employee: EmployeeUpdate,
        *,
        purpose: str,
    ) -> EmployeeRecord:
        """Refresh, read, and reject a missing row or a stale form version."""
        current = self._read_employee_record(
            employees,
            employee_id,
            purpose=purpose,
            phase="read",
        )
        if current is None:
            raise EmployeeNotFoundError(employee_id)
        if current.version != employee.expected_version:
            raise ConcurrencyConflictError(
                employee_id,
                expected_version=employee.expected_version,
                actual_version=current.version,
            )
        return current

    def update_employee(
        self,
        employee_id: int,
        employee: EmployeeUpdate,
    ) -> EmployeeRecord:
        """OCC update: require ``expected_version``, bump version by exactly one."""
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        if employee.employee_id != employee_id:
            raise ValueError("employee_id path/body mismatch")
        if not employee.has_updates():
            raise ValueError("At least one field to update is required")

        employees = self._open_table(self.employees_uri(), purpose="update_employee")
        current = self._require_current_employee(
            employees,
            employee_id,
            employee,
            purpose="update_occ",
        )

        # A commit may land after the OCC read. Refresh and re-read before merge
        # so the written fields and the version check use that snapshot.
        current = self._require_current_employee(
            employees,
            employee_id,
            employee,
            purpose="update_merge",
        )

        new_name = employee.name if employee.name is not None else current.name
        new_dept = (
            employee.department if employee.department is not None else current.department
        )
        new_salary = (
            int(employee.salary) if employee.salary is not None else current.salary
        )
        new_status = (
            employee.status.value if employee.status is not None else current.status
        )
        new_version = current.version + 1
        new_updated = _utc_now()
        created_at = current.created_at or new_updated

        written = {
            "employee_id": int(employee_id),
            "name": new_name,
            "department": new_dept,
            "salary": new_salary,
            "status": new_status,
            "version": new_version,
            "created_at": created_at,
            "updated_at": new_updated,
        }
        source = self._employee_source_table(written)

        # Predicate includes OCC token so a concurrent bump fails the match.
        predicate = (
            f"t.employee_id = s.employee_id AND t.version = {int(employee.expected_version)}"
        )
        metrics = self._execute_merge(
            employees,
            source=source,
            predicate=predicate,
            when_matched_update_all=True,
            operation="update_employee",
            table_label="employees",
        )
        updated_rows = _merge_metric_count(
            metrics,
            "num_target_rows_updated",
            operation="update_employee",
        )
        logger.info(
            "Delta update merge finished employee_id=%s expected_version=%s "
            "new_version=%s num_target_rows_updated=%s",
            employee_id,
            employee.expected_version,
            new_version,
            updated_rows,
        )
        if updated_rows > 1:
            raise DeltaIntegrityError(
                operation="update_employee",
                employee_id=int(employee_id),
                affected_rows=updated_rows,
            )

        after = self._read_employee_record(
            employees,
            employee_id,
            purpose="update_readback",
            phase="readback",
        )
        if updated_rows == 0:
            if after is None:
                raise EmployeeNotFoundError(employee_id)
            raise ConcurrencyConflictError(
                employee_id,
                expected_version=employee.expected_version,
                actual_version=after.version,
            )

        confirmed = self._accept_verified_row(
            after,
            written=written,
            committed_version=new_version,
            operation="update_employee",
        )
        logger.info(
            "Delta update read-back confirmed employee_id=%s version=%s "
            "committed_version=%s outcome=delta_readback_confirmed",
            employee_id,
            confirmed.version,
            confirmed.committed_version,
        )
        return confirmed

    def _accept_verified_row(
        self,
        record: Optional[EmployeeRecord],
        *,
        written: Mapping[str, Any],
        committed_version: int,
        operation: str,
    ) -> EmployeeRecord:
        """Accept a one-row merge after read-back.

        A later version means our commit landed and someone else wrote again.
        The returned row is that latest record, with ``committed_version`` set.
        """
        if record is None:
            raise DeltaCommitUncertainError(
                f"{operation} read-back found no employee row after a one-row "
                "merge; outcome uncertain"
            )
        if int(record.version) > int(committed_version):
            return record.model_copy(update={"committed_version": int(committed_version)})
        if int(record.version) == int(committed_version) and _written_row_matches(
            written, record
        ):
            return record
        raise DeltaCommitUncertainError(
            f"{operation} read-back inconsistent: committed_version="
            f"{committed_version} read_version={record.version} "
            f"employee_id={record.employee_id}. Outcome uncertain."
        )

    def get_customer(self, customer_id: str) -> Optional[CustomerRecord]:
        """Latest visible customer fields. Does not write."""
        customer_id = _require_customer_id(customer_id)
        table = self._open_table(self.customers_uri(), purpose="get_customer")
        self._refresh_snapshot(
            table, purpose="get_customer", table_label="customers_poc"
        )
        rows = self._read_customer_rows(
            table,
            customer_id,
            purpose="get_customer",
            phase="read",
        )
        if not rows:
            return None
        if len(rows) != 1:
            raise FabricDeltaWriteError(
                f"customer_id={customer_id} matched {len(rows)} rows; "
                "refusing to treat the read as one customer"
            )
        return _customer_record_from_row(rows[0])

    def update_customer_called(
        self,
        customer_id: str,
        *,
        expected_called: Optional[bool],
        called: bool,
    ) -> CustomerRecord:
        """Compare-and-swap ``called`` only.

        delta-rs 1.7.0 does not reapply a losing MERGE. The loser raises
        CommitFailedError (``a concurrent transaction added new data``) and
        this method does not retry that commit. A retry could observe a
        different ``called`` value and must be a new user action.
        """
        customer_id = _require_customer_id(customer_id)
        if not isinstance(called, bool):
            raise ValueError("called must be a boolean")
        expected = normalize_called(expected_called)

        table = self._open_table(
            self.customers_uri(), purpose="update_customer_called"
        )
        current = self._require_customer_for_called_update(
            table,
            customer_id,
            expected,
            purpose="update_customer_read",
        )
        if called_equal(current.called, called):
            return current

        current = self._require_customer_for_called_update(
            table,
            customer_id,
            expected,
            purpose="update_customer_merge",
        )
        if called_equal(current.called, called):
            return current

        source = pa.table(
            {
                "customer_id": pa.array([customer_id], type=pa.string()),
                "called": pa.array([called], type=pa.bool_()),
            }
        )
        if set(source.column_names) != {"customer_id", "called"}:
            raise FabricDeltaWriteError(
                "customer merge source must contain only customer_id and called"
            )
        metrics = self._execute_merge(
            table,
            source=source,
            predicate=_customer_called_predicate(expected),
            matched_updates={"called": "s.called"},
            operation="update_customer_called",
            table_label="customers_poc",
        )
        updated_rows = _merge_metric_count(
            metrics,
            "num_target_rows_updated",
            operation="update_customer_called",
        )
        logger.info(
            "Delta customer called merge finished customer_id=%s "
            "expected_called=%s new_called=%s num_target_rows_updated=%s",
            customer_id,
            expected,
            called,
            updated_rows,
        )
        if updated_rows > 1:
            raise CustomerDeltaIntegrityError(
                operation="update_customer_called",
                customer_id=customer_id,
                affected_rows=updated_rows,
            )

        matches = self._read_customer_rows(
            table,
            customer_id,
            purpose="update_customer_readback",
            phase="readback",
        )
        if updated_rows == 0:
            if not matches:
                raise CustomerNotFoundError(customer_id)
            if len(matches) != 1:
                raise DeltaCommitUncertainError(
                    f"update_customer_called read-back found {len(matches)} rows "
                    f"for customer_id={customer_id} after updating 0 rows; "
                    "outcome uncertain"
                )
            raise CustomerConcurrencyConflictError(
                customer_id,
                expected_called=expected,
                actual_called=normalize_called(matches[0].get("called")),
            )
        if len(matches) != 1:
            raise DeltaCommitUncertainError(
                f"update_customer_called read-back found {len(matches)} rows "
                f"for customer_id={customer_id} after a one-row merge; "
                "outcome uncertain"
            )
        confirmed = _customer_record_from_row(matches[0])
        if not called_equal(confirmed.called, called):
            raise DeltaCommitUncertainError(
                f"update_customer_called read-back called={confirmed.called!r} "
                f"does not match written called={called!r} for "
                f"customer_id={customer_id}. Outcome uncertain."
            )
        logger.info(
            "Delta customer called read-back confirmed customer_id=%s called=%s",
            customer_id,
            confirmed.called,
        )
        return confirmed

    def update_customers_called(
        self,
        updates: list[Mapping[str, Any]],
    ) -> CalledBatchResult:
        """Compare-and-swap ``called`` for every changed row in one MERGE.

        delta-rs writes one ``execute()`` as one transaction. The source may
        contain many rows. ``expected_called`` is compared per row and is not
        written to the table. A losing commit is not retried.
        """
        prepared = prepared_called_writes(updates)
        if not prepared:
            return CalledBatchResult()

        table = self._open_table(
            self.customers_uri(), purpose="update_customers_called"
        )
        self._refresh_snapshot(
            table,
            purpose="update_customers_called",
            table_label="customers_poc",
        )
        source = pa.table(
            {
                "customer_id": pa.array(
                    [customer_id for customer_id, _, _ in prepared],
                    type=pa.string(),
                ),
                "called": pa.array(
                    [called for _, _, called in prepared],
                    type=pa.bool_(),
                ),
                "expected_called": pa.array(
                    [expected for _, expected, _ in prepared],
                    type=pa.bool_(),
                ),
            }
        )
        if set(source.column_names) != {
            "customer_id",
            "called",
            "expected_called",
        }:
            raise FabricDeltaWriteError(
                "customer batch source must contain only customer_id, called, "
                "and expected_called"
            )
        metrics = self._execute_merge(
            table,
            source=source,
            predicate=_CUSTOMER_CALLED_BATCH_PREDICATE,
            matched_updates={"called": "s.called"},
            operation="update_customers_called",
            table_label="customers_poc",
        )
        updated_rows = _merge_metric_count(
            metrics,
            "num_target_rows_updated",
            operation="update_customers_called",
        )
        logger.info(
            "Delta customer called batch merge finished source_rows=%s "
            "num_target_rows_updated=%s",
            len(prepared),
            updated_rows,
        )
        if updated_rows > len(prepared):
            raise CustomerDeltaIntegrityError(
                operation="update_customers_called",
                customer_id="batch",
                affected_rows=updated_rows,
            )
        matches = self._read_customers_by_ids(
            table,
            [customer_id for customer_id, _, _ in prepared],
            purpose="update_customers_readback",
            phase="readback",
        )
        result = _called_batch_from_rows(prepared, matches)
        if len(result.saved) < updated_rows:
            raise DeltaCommitUncertainError(
                "update_customers_called read-back confirmed "
                f"{len(result.saved)} rows after updating {updated_rows}; "
                "outcome uncertain"
            )
        return result

    def get_customers(self, customer_ids: list[str]) -> dict[str, CustomerRecord]:
        """Latest visible fields for these ids. Does not write."""
        ids: list[str] = []
        seen: set[str] = set()
        for customer_id in customer_ids:
            cleaned = _require_customer_id(customer_id)
            if cleaned in seen:
                continue
            seen.add(cleaned)
            ids.append(cleaned)
        if not ids:
            return {}
        table = self._open_table(self.customers_uri(), purpose="get_customers")
        self._refresh_snapshot(
            table, purpose="get_customers", table_label="customers_poc"
        )
        rows = self._read_customers_by_ids(
            table,
            ids,
            purpose="get_customers",
            phase="read",
        )
        found: dict[str, CustomerRecord] = {}
        for row in rows:
            customer_id = str(row["customer_id"])
            if customer_id in found:
                raise FabricDeltaWriteError(
                    f"customer_id={customer_id} matched more than one row; "
                    "refusing to treat the read as one customer"
                )
            found[customer_id] = _customer_record_from_row(row)
        return found

    def _require_customer_for_called_update(
        self,
        table: _DeltaTableLike,
        customer_id: str,
        expected_called: Optional[bool],
        *,
        purpose: str,
    ) -> CustomerRecord:
        self._refresh_snapshot(
            table, purpose=purpose, table_label="customers_poc"
        )
        rows = self._read_customer_rows(
            table,
            customer_id,
            purpose=purpose,
            phase="read",
        )
        if not rows:
            raise CustomerNotFoundError(customer_id)
        if len(rows) != 1:
            raise FabricDeltaWriteError(
                f"customer_id={customer_id} matched {len(rows)} rows; "
                "refusing to update called"
            )
        current = _customer_record_from_row(rows[0])
        if not called_equal(current.called, expected_called):
            raise CustomerConcurrencyConflictError(
                customer_id,
                expected_called=expected_called,
                actual_called=current.called,
            )
        return current

    def _read_customer_rows(
        self,
        table: _DeltaTableLike,
        customer_id: str,
        *,
        purpose: str,
        phase: str,
    ) -> list[dict[str, Any]]:
        started = time.perf_counter()
        try:
            # datafusion: after a MERGE, the pyarrow engine cannot filter
            # string columns written as string_view (ArrowNotImplementedError).
            # That would turn a committed called update into a failed read-back.
            arrow = table.to_pyarrow_table(
                filters=[("customer_id", "=", customer_id)],
                engine="datafusion",
            )
        finally:
            self._log_delta_timing(
                phase=phase,
                table="customers_poc",
                purpose=purpose,
                started=started,
            )
        if arrow is None or arrow.num_rows == 0:
            return []
        return arrow.to_pylist()

    def _read_customers_by_ids(
        self,
        table: _DeltaTableLike,
        customer_ids: list[str],
        *,
        purpose: str,
        phase: str,
    ) -> list[dict[str, Any]]:
        if not customer_ids:
            return []
        started = time.perf_counter()
        try:
            arrow = table.to_pyarrow_table(
                filters=[("customer_id", "in", list(customer_ids))],
                engine="datafusion",
            )
        finally:
            self._log_delta_timing(
                phase=phase,
                table="customers_poc",
                purpose=purpose,
                started=started,
            )
        if arrow is None or arrow.num_rows == 0:
            return []
        return arrow.to_pylist()


def _require_customer_id(customer_id: str) -> str:
    cleaned = (customer_id or "").strip()
    if not cleaned:
        raise ValueError("customer_id is required")
    return cleaned


# One MERGE matches each source row to its own expected called value, including
# null. expected_called stays on the source and is not a target column.
# Parentheses keep the null-safe comparison from being parsed as part of AND.
_CUSTOMER_CALLED_BATCH_PREDICATE = (
    "t.customer_id = s.customer_id AND "
    "(t.called IS NOT DISTINCT FROM s.expected_called)"
)


def _called_batch_from_rows(
    prepared: list[tuple[str, Optional[bool], bool]],
    matches: list[Mapping[str, Any]],
) -> CalledBatchResult:
    by_id: dict[str, Mapping[str, Any]] = {}
    for row in matches:
        customer_id = str(row["customer_id"])
        if customer_id in by_id:
            raise DeltaCommitUncertainError(
                "update_customers_called read-back found more than one row "
                f"for customer_id={customer_id}; outcome uncertain"
            )
        by_id[customer_id] = row
    saved: list[CustomerRecord] = []
    errors: list[CustomerNotFoundError | CustomerConcurrencyConflictError] = []
    for customer_id, expected, called in prepared:
        row = by_id.get(customer_id)
        if row is None:
            errors.append(CustomerNotFoundError(customer_id))
            continue
        actual = normalize_called(row.get("called"))
        if called_equal(actual, called):
            saved.append(_customer_record_from_row(row))
            continue
        errors.append(
            CustomerConcurrencyConflictError(
                customer_id,
                expected_called=expected,
                actual_called=actual,
            )
        )
    return CalledBatchResult(saved=saved, errors=errors)


def _customer_called_predicate(expected_called: Optional[bool]) -> str:
    """Null-safe predicate. Literals are chosen from a bool, never from text."""
    if expected_called is None:
        return "t.customer_id = s.customer_id AND t.called IS NULL"
    literal = "true" if expected_called else "false"
    return f"t.customer_id = s.customer_id AND t.called = {literal}"


def _customer_record_from_row(row: Mapping[str, Any]) -> CustomerRecord:
    return CustomerRecord(
        customer_id=str(row["customer_id"]),
        customer_name=row.get("customer_name"),
        city=row.get("city"),
        segment=row.get("segment"),
        called=row.get("called"),
    )
