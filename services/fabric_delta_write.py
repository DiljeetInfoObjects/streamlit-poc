"""Direct OneLake Delta writes for Customer Calling.

Updates the ``called`` column only, using delta-rs MERGE. Reads stay on the
SQL analytics endpoint. A losing commit is not retried. An uncertain commit
is not treated as success.
"""

from __future__ import annotations

import time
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
from services.logging_config import get_logger
from services.repositories.errors import RepositoryError

logger = get_logger(__name__)

STORAGE_SCOPE = "https://storage.azure.com/.default"
ONELAKE_DFS_HOST = "onelake.dfs.fabric.microsoft.com"


class FabricDeltaWriteError(RepositoryError):
    """Infrastructure / protocol failure for direct Delta writes."""


class DeltaCommitConflictError(FabricDeltaWriteError):
    """Raised when a Delta log commit loses a concurrent transaction race."""


class DeltaCommitUncertainError(FabricDeltaWriteError):
    """Raised when commit success cannot be confirmed; never treat as success."""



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
# installed _internal binary.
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
    """Compare-and-swap updates of ``called`` on the customer Delta table."""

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

    def customers_uri(self) -> str:
        ws, lh = self.require_onelake_config()
        return build_table_uri(
            workspace_id=ws,
            lakehouse_id=lh,
            schema=self._settings.fabric_schema or "dbo",
            table=self._settings.fabric_customers_table or "customers_poc",
        )

    def acquire_storage_token(self) -> str:
        """Acquire a storage token; never log the token value."""
        if self._token_provider is not None:
            token = self._token_provider()
            if not token:
                raise FabricDeltaWriteError("Empty storage token from token_provider")
            self._cached_token = token
            return token

        from services.auth import build_storage_credential

        credential = self._credential
        if credential is None:
            credential = build_storage_credential(self._settings)
            self._credential = credential

        scope = self._settings.onelake_storage_scope or STORAGE_SCOPE
        logger.info(
            "Acquiring OneLake storage token scope=%s auth_mode=%s",
            scope,
            self._settings.auth_mode.value,
        )
        try:
            access = credential.get_token(scope)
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
