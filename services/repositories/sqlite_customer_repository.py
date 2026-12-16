"""Local SQLite customer directory. A separate table from employees.

Page reads select five columns. Updates assign ``called`` only, with a
null-safe compare-and-swap on the previous value.
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Optional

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
from services.customer_query import customer_page_sql
from services.fabric_read import ConnectionStatus
from services.logging_config import get_logger
from services.repositories.base import RepositoryError

logger = get_logger(__name__)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS customers_poc (
    customer_id TEXT PRIMARY KEY NOT NULL,
    customer_name TEXT,
    city TEXT,
    segment TEXT,
    called INTEGER,
    phone TEXT,
    email TEXT,
    address TEXT,
    annual_revenue TEXT,
    created_at TEXT
);
"""


def _called_to_db(value: Optional[bool]) -> Optional[int]:
    if value is None:
        return None
    return 1 if value else 0


class SqliteCustomerRepository:
    """SQLite customers_poc with paged reads and a called-only update."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._lock = threading.RLock()
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.execute(_SCHEMA_SQL)
            conn.commit()

    @property
    def backend_name(self) -> str:
        return "LOCAL"

    def check_connection(self) -> ConnectionStatus:
        try:
            with self._connect() as conn:
                conn.execute("SELECT 1")
            return ConnectionStatus(
                connected=True,
                message=f"SQLite customers ready at {self._db_path}",
                server=str(self._db_path),
                database="customers_poc",
            )
        except Exception as exc:  # noqa: BLE001
            return ConnectionStatus(
                connected=False,
                message=f"SQLite unavailable: {exc}",
                server=str(self._db_path),
                database="customers_poc",
            )

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(
            self._db_path,
            check_same_thread=False,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    def warmup_sql_read(self) -> float:
        return 0.0

    def get_page(
        self,
        *,
        search: Optional[str],
        called_filter: str,
        page_index: int,
        page_size: int,
    ) -> CustomerPage:
        if page_index < 0:
            raise ValueError("page_index must be >= 0")
        if page_size < 1:
            raise ValueError("page_size must be >= 1")
        count_sql, page_sql, params = customer_page_sql(
            "customers_poc",
            search=search,
            called_filter=called_filter,
            dialect="sqlite",
        )
        offset = page_index * page_size
        with self._lock, self._connect() as conn:
            total = int(conn.execute(count_sql, params).fetchone()[0])
            rows = conn.execute(
                page_sql, [*params, page_size, offset]
            ).fetchall()
        return CustomerPage(
            rows=[_row_to_record(row) for row in rows],
            total=total,
            page_index=page_index,
            page_size=page_size,
        )

    def called_by_ids(self, customer_ids: list[str]) -> dict[str, Optional[bool]]:
        ids = [str(customer_id).strip() for customer_id in customer_ids if str(customer_id).strip()]
        if not ids:
            return {}
        found: dict[str, Optional[bool]] = {}
        with self._lock, self._connect() as conn:
            for start in range(0, len(ids), 200):
                chunk = ids[start : start + 200]
                marks = ", ".join("?" for _ in chunk)
                query = (
                    f"SELECT customer_id, called FROM customers_poc "
                    f"WHERE customer_id IN ({marks})"
                )
                for row in conn.execute(query, chunk).fetchall():
                    found[str(row["customer_id"])] = normalize_called(row["called"])
        return found

    def update_called(
        self,
        customer_id: str,
        *,
        expected_called: Optional[bool],
        called: bool,
    ) -> CustomerRecord:
        customer_id = (customer_id or "").strip()
        if not customer_id:
            raise ValueError("customer_id is required")
        if not isinstance(called, bool):
            raise ValueError("called must be a boolean")
        expected = normalize_called(expected_called)

        with self._lock, self._connect() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                current = conn.execute(
                    """
                    SELECT customer_id, customer_name, city, segment, called
                    FROM customers_poc WHERE customer_id = ?
                    """,
                    (customer_id,),
                ).fetchone()
                if current is None:
                    conn.execute("ROLLBACK")
                    raise CustomerNotFoundError(customer_id)
                actual = normalize_called(current["called"])
                if actual != expected:
                    conn.execute("ROLLBACK")
                    raise CustomerConcurrencyConflictError(
                        customer_id,
                        expected_called=expected,
                        actual_called=actual,
                    )
                if actual == called:
                    conn.execute("COMMIT")
                    return _row_to_record(current)

                cursor = conn.execute(
                    """
                    UPDATE customers_poc
                    SET called = ?
                    WHERE customer_id = ?
                      AND (
                        (? IS NULL AND called IS NULL)
                        OR called = ?
                      )
                    """,
                    (
                        _called_to_db(called),
                        customer_id,
                        _called_to_db(expected),
                        _called_to_db(expected),
                    ),
                )
                if cursor.rowcount != 1:
                    again = conn.execute(
                        "SELECT called FROM customers_poc WHERE customer_id = ?",
                        (customer_id,),
                    ).fetchone()
                    conn.execute("ROLLBACK")
                    if again is None:
                        raise CustomerNotFoundError(customer_id)
                    raise CustomerConcurrencyConflictError(
                        customer_id,
                        expected_called=expected,
                        actual_called=normalize_called(again["called"]),
                    )
                updated = conn.execute(
                    """
                    SELECT customer_id, customer_name, city, segment, called
                    FROM customers_poc WHERE customer_id = ?
                    """,
                    (customer_id,),
                ).fetchone()
                conn.execute("COMMIT")
            except (
                CustomerNotFoundError,
                CustomerConcurrencyConflictError,
                ValueError,
            ):
                raise
            except Exception as exc:  # noqa: BLE001
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise RepositoryError(f"Customer update failed: {type(exc).__name__}") from exc
        if updated is None:
            raise CustomerNotFoundError(customer_id)
        return _row_to_record(updated)

    def update_called_many(
        self,
        updates: list[dict[str, Any]],
    ) -> CalledBatchResult:
        """Compare-and-swap every changed row in one transaction."""
        prepared = prepared_called_writes(updates)
        if not prepared:
            return CalledBatchResult()
        saved: list[CustomerRecord] = []
        errors: list[CustomerNotFoundError | CustomerConcurrencyConflictError] = []
        with self._lock, self._connect() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                for customer_id, expected, called in prepared:
                    saved_row, error = _apply_called_change(
                        conn,
                        customer_id,
                        expected=expected,
                        called=called,
                    )
                    if saved_row is not None:
                        saved.append(saved_row)
                    if error is not None:
                        errors.append(error)
                conn.execute("COMMIT")
            except Exception as exc:  # noqa: BLE001
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise RepositoryError(
                    f"Customer update failed: {type(exc).__name__}"
                ) from exc
        return CalledBatchResult(saved=saved, errors=errors)


def _apply_called_change(
    conn: sqlite3.Connection,
    customer_id: str,
    *,
    expected: Optional[bool],
    called: bool,
) -> tuple[Optional[CustomerRecord], Optional[CustomerNotFoundError | CustomerConcurrencyConflictError]]:
    current = conn.execute(
        """
        SELECT customer_id, customer_name, city, segment, called
        FROM customers_poc WHERE customer_id = ?
        """,
        (customer_id,),
    ).fetchone()
    if current is None:
        return None, CustomerNotFoundError(customer_id)
    actual = normalize_called(current["called"])
    if not called_equal(actual, expected):
        if called_equal(actual, called):
            return _row_to_record(current), None
        return None, CustomerConcurrencyConflictError(
            customer_id,
            expected_called=expected,
            actual_called=actual,
        )
    if called_equal(actual, called):
        return _row_to_record(current), None
    cursor = conn.execute(
        """
        UPDATE customers_poc
        SET called = ?
        WHERE customer_id = ?
          AND (
            (? IS NULL AND called IS NULL)
            OR called = ?
          )
        """,
        (
            _called_to_db(called),
            customer_id,
            _called_to_db(expected),
            _called_to_db(expected),
        ),
    )
    if cursor.rowcount != 1:
        again = conn.execute(
            "SELECT called FROM customers_poc WHERE customer_id = ?",
            (customer_id,),
        ).fetchone()
        if again is None:
            return None, CustomerNotFoundError(customer_id)
        actual_now = normalize_called(again["called"])
        if called_equal(actual_now, called):
            visible = conn.execute(
                """
                SELECT customer_id, customer_name, city, segment, called
                FROM customers_poc WHERE customer_id = ?
                """,
                (customer_id,),
            ).fetchone()
            if visible is None:
                return None, CustomerNotFoundError(customer_id)
            return _row_to_record(visible), None
        return None, CustomerConcurrencyConflictError(
            customer_id,
            expected_called=expected,
            actual_called=actual_now,
        )
    updated = conn.execute(
        """
        SELECT customer_id, customer_name, city, segment, called
        FROM customers_poc WHERE customer_id = ?
        """,
        (customer_id,),
    ).fetchone()
    if updated is None:
        return None, CustomerNotFoundError(customer_id)
    return _row_to_record(updated), None


def _row_to_record(row: Any) -> CustomerRecord:
    return CustomerRecord(
        customer_id=str(row["customer_id"]),
        customer_name=row["customer_name"],
        city=row["city"],
        segment=row["segment"],
        called=row["called"],
    )
