"""Read employees from the Fabric Lakehouse SQL analytics endpoint.

The SQL analytics endpoint is read-only. All queries use parameterized SQL
via pyodbc. Authentication uses a Microsoft Entra access token acquired for
the SQL audience (separate from Fabric REST).
"""

from __future__ import annotations

import struct
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator, Optional

import pandas as pd

from config.settings import Settings, get_settings
from services.auth import AuthError, FabricAuthenticator, get_authenticator
from services.logging_config import get_logger

logger = get_logger(__name__)

# ODBC SQL_COPT_SS_ACCESS_TOKEN attribute used by Microsoft ODBC Driver
SQL_COPT_SS_ACCESS_TOKEN = 1256

# Set on the connection object after a successful close so a second close is a no-op.
# pyodbc raises ProgrammingError if Connection.close() runs twice.
_CLOSED_ATTR = "_fabric_odbc_closed"


def close_odbc_connection(conn: Any) -> None:
    """Close an ODBC connection. A second call does not call ``close()`` again.

    pyodbc's connection context manager commits or rolls back and does not
    close the connection, so callers must close explicitly. ``Connection.close``
    raises if the connection is already closed.
    """
    if conn is None:
        return
    if getattr(conn, "closed", None) is True:
        return
    if getattr(conn, _CLOSED_ATTR, None) is True:
        return
    try:
        conn.close()
    except Exception as exc:  # noqa: BLE001
        if "closed connection" in str(exc).lower():
            return
        logger.warning("ODBC connection close failed: %s", "close_error")
        return
    try:
        setattr(conn, _CLOSED_ATTR, True)
    except Exception:  # noqa: BLE001
        # pyodbc connections reject arbitrary attributes. ``closed`` covers them.
        return


class FabricReadError(Exception):
    """Raised when a SQL analytics read fails."""


@dataclass
class ConnectionStatus:
    """Non-sensitive connection health information."""

    connected: bool
    message: str
    server: Optional[str] = None
    database: Optional[str] = None


def _build_token_struct(access_token: str) -> bytes:
    """Encode an Entra access token for ODBC SQL_COPT_SS_ACCESS_TOKEN.

    Microsoft ODBC Driver 18 expects a UTF-16-LE encoded token preceded by
    a 4-byte little-endian length.
    """
    token_bytes = access_token.encode("UTF-16-LE")
    return struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)


def _odbc_connection_string(
    server: str,
    database: str,
    *,
    pooling: bool = True,
    login_timeout_seconds: int = 30,
    connection_timeout_seconds: int = 30,
) -> str:
    """Build an ODBC connection string for Fabric SQL with Entra token auth.

    Does not embed credentials or tokens — those are passed via
    ``SQL_COPT_SS_ACCESS_TOKEN``.
    """
    parts = [
        "Driver={ODBC Driver 18 for SQL Server}",
        f"Server={server},1433",
        f"Database={database}",
        "Encrypt=yes",
        "TrustServerCertificate=no",
        f"Pooling={'Yes' if pooling else 'No'}",
        f"LoginTimeout={int(login_timeout_seconds)}",
        # Connection timeout (seconds) — supported by MS ODBC Driver 18.
        f"Timeout={int(connection_timeout_seconds)}",
    ]
    return ";".join(parts) + ";"


class FabricReadService:
    """Query the employees table via the Lakehouse SQL analytics endpoint."""

    def __init__(
        self,
        settings: Optional[Settings] = None,
        authenticator: Optional[FabricAuthenticator] = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._auth = authenticator or get_authenticator(self._settings)

    def check_connection(self) -> ConnectionStatus:
        """Attempt a lightweight connectivity check without exposing tokens."""
        try:
            self._settings.require_sql_config()
        except ValueError as exc:
            return ConnectionStatus(
                connected=False,
                message=str(exc),
                server=self._settings.fabric_sql_server,
                database=self._settings.fabric_sql_database,
            )

        try:
            with self.open_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT 1 AS ok")
                cursor.fetchone()
            return ConnectionStatus(
                connected=True,
                message="Connected to Fabric SQL analytics endpoint",
                server=self._settings.fabric_sql_server,
                database=self._settings.fabric_sql_database,
            )
        except AuthError as exc:
            logger.error("Auth failed during connection check: %s", type(exc).__name__)
            return ConnectionStatus(
                connected=False,
                message=f"Authentication failed: {exc}",
                server=self._settings.fabric_sql_server,
                database=self._settings.fabric_sql_database,
            )
        except Exception as exc:  # noqa: BLE001
            logger.error("Connection check failed: %s", type(exc).__name__)
            return ConnectionStatus(
                connected=False,
                message=f"Connection failed: {exc}",
                server=self._settings.fabric_sql_server,
                database=self._settings.fabric_sql_database,
            )

    def _connect(self):
        """Open a pyodbc connection using an Entra access token.

        Logs ``fabric_read.token_duration_ms`` and
        ``fabric_read.connection_duration_ms`` (no secrets).
        """
        try:
            import pyodbc
        except ImportError as exc:
            raise FabricReadError(
                "pyodbc is not installed. Install requirements and the "
                "Microsoft ODBC Driver 18 for SQL Server."
            ) from exc

        self._settings.require_sql_config()
        assert self._settings.fabric_sql_server is not None
        assert self._settings.fabric_sql_database is not None

        token_started = time.perf_counter()
        token = self._auth.get_fabric_sql_token()
        token_ms = (time.perf_counter() - token_started) * 1000.0
        logger.info("fabric_read.token_duration_ms=%.1f", token_ms)

        conn_str = _odbc_connection_string(
            self._settings.fabric_sql_server,
            self._settings.fabric_sql_database,
            pooling=bool(self._settings.fabric_sql_odbc_pooling),
            login_timeout_seconds=int(
                self._settings.fabric_sql_login_timeout_seconds
            ),
            connection_timeout_seconds=int(
                self._settings.fabric_sql_connection_timeout_seconds
            ),
        )
        token_struct = _build_token_struct(token.token)
        # Never log the connection string (may grow; keep host/db labels only).
        logger.info(
            "Opening ODBC connection to server=%s database=%s pooling=%s",
            self._settings.fabric_sql_server,
            self._settings.fabric_sql_database,
            bool(self._settings.fabric_sql_odbc_pooling),
        )
        connect_started = time.perf_counter()
        try:
            conn = pyodbc.connect(
                conn_str,
                attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct},
                timeout=int(self._settings.fabric_sql_connection_timeout_seconds),
            )
        except pyodbc.Error as exc:
            raise FabricReadError(f"ODBC connection failed: {exc}") from exc
        connection_ms = (time.perf_counter() - connect_started) * 1000.0
        logger.info("fabric_read.connection_duration_ms=%.1f", connection_ms)
        return conn

    @contextmanager
    def open_connection(self) -> Iterator[Any]:
        """Scoped ODBC connection. Not process- or session-global.

        Closes with ``close_odbc_connection`` when the block ends. pyodbc's own
        connection context manager does not close. Visibility polls must not
        hold this connection across retry sleeps — open a new one per attempt.
        """
        conn = self._connect()
        try:
            yield conn
        finally:
            close_odbc_connection(conn)

    def warmup_connection(self) -> float:
        """Run ``SELECT 1`` once; return elapsed seconds. Raises on failure."""
        started = time.perf_counter()
        with self.open_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT 1 AS ok")
            cursor.fetchone()
        elapsed = time.perf_counter() - started
        logger.info("fabric_read.warmup_duration_ms=%.1f", elapsed * 1000.0)
        return elapsed

    def _execute_query_to_dataframe(
        self,
        conn: Any,
        sql: str,
        params: Optional[list[Any]],
    ) -> pd.DataFrame:
        """Run parameterized SQL; time execute, fetch, and DataFrame build."""
        cursor = conn.cursor()
        query_started = time.perf_counter()
        if params:
            cursor.execute(sql, params)
        else:
            cursor.execute(sql)
        query_ms = (time.perf_counter() - query_started) * 1000.0
        logger.info("fabric_read.query_duration_ms=%.1f", query_ms)

        fetch_started = time.perf_counter()
        columns = [col[0] for col in (cursor.description or [])]
        rows = cursor.fetchall()
        fetch_ms = (time.perf_counter() - fetch_started) * 1000.0
        logger.info(
            "fabric_read.fetch_duration_ms=%.1f row_count=%s",
            fetch_ms,
            len(rows),
        )

        df_started = time.perf_counter()
        if not columns:
            df = pd.DataFrame()
        else:
            df = pd.DataFrame.from_records(rows, columns=columns)
        df_ms = (time.perf_counter() - df_started) * 1000.0
        logger.info("fabric_read.dataframe_duration_ms=%.1f", df_ms)
        return df

    def list_employees(
        self,
        *,
        search: Optional[str] = None,
        department: Optional[str] = None,
    ) -> pd.DataFrame:
        """Return employees as a DataFrame, optionally filtered.

        Filters are applied with bound parameters — never string interpolation
        into SQL text.
        """
        total_started = time.perf_counter()
        table = self._settings.employees_qualified_name
        sql = (
            f"SELECT employee_id, name, department, salary, status, version, "
            f"created_at, updated_at FROM {table} WHERE 1=1"
        )
        params: list[Any] = []

        if search:
            sql += " AND (name LIKE ? OR CAST(employee_id AS VARCHAR(32)) LIKE ?)"
            pattern = f"%{search.strip()}%"
            params.extend([pattern, pattern])

        if department and department.strip() and department != "All":
            sql += " AND department = ?"
            params.append(department.strip())

        sql += " ORDER BY employee_id"

        logger.info(
            "Querying employees (search=%s department=%s)",
            bool(search),
            department or "All",
        )

        try:
            with self.open_connection() as conn:
                df = self._execute_query_to_dataframe(
                    conn, sql, params if params else None
                )
        except (FabricReadError, AuthError):
            raise
        except Exception as exc:  # noqa: BLE001
            logger.error("Employee query failed: %s", type(exc).__name__)
            raise FabricReadError(f"Failed to read employees: {exc}") from exc

        total_ms = (time.perf_counter() - total_started) * 1000.0
        logger.info(
            "fabric_read.total_duration_ms=%.1f row_count=%s",
            total_ms,
            len(df),
        )
        logger.info("Fetched %s employee row(s)", len(df))
        return df

    def get_employee(
        self,
        employee_id: int,
        *,
        connection: Any = None,
    ) -> Optional[pd.Series]:
        """Return a single employee by id, or None if not found.

        When ``connection`` is provided, reuse it (visibility polling). The
        caller owns that connection's lifecycle.
        """
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")

        total_started = time.perf_counter()
        table = self._settings.employees_qualified_name
        sql = (
            f"SELECT employee_id, name, department, salary, status, version, "
            f"created_at, updated_at FROM {table} WHERE employee_id = ?"
        )

        def _run(conn: Any) -> pd.DataFrame:
            return self._execute_query_to_dataframe(conn, sql, [employee_id])

        try:
            if connection is not None:
                df = _run(connection)
            else:
                with self.open_connection() as conn:
                    df = _run(conn)
        except (FabricReadError, AuthError):
            raise
        except Exception as exc:  # noqa: BLE001
            raise FabricReadError(
                f"Failed to read employee {employee_id}: {exc}"
            ) from exc

        total_ms = (time.perf_counter() - total_started) * 1000.0
        logger.info(
            "fabric_read.total_duration_ms=%.1f operation=get_employee row_count=%s",
            total_ms,
            len(df),
        )
        if df.empty:
            return None
        return df.iloc[0]

    def list_customers_page(
        self,
        *,
        search: Optional[str] = None,
        called_filter: str = "All",
        page_index: int = 0,
        page_size: int = 100,
    ) -> tuple[pd.DataFrame, int]:
        """Return one customer page and the matching total.

        Selects only customer_id, customer_name, city, segment, and called.
        """
        if page_index < 0:
            raise ValueError("page_index must be >= 0")
        if page_size < 1:
            raise ValueError("page_size must be >= 1")
        from services.customer_query import customer_page_sql

        table = self._settings.customers_qualified_name
        count_sql, page_sql, params = customer_page_sql(
            table,
            search=search,
            called_filter=called_filter,
            dialect="tsql",
        )
        offset = page_index * page_size
        logger.info(
            "Querying customers (search=%s called_filter=%s page_index=%s page_size=%s)",
            bool(search and search.strip()),
            called_filter,
            page_index,
            page_size,
        )
        try:
            with self.open_connection() as conn:
                count_df = self._execute_query_to_dataframe(conn, count_sql, params or None)
                page_df = self._execute_query_to_dataframe(
                    conn,
                    page_sql,
                    [*params, offset, page_size],
                )
        except (FabricReadError, AuthError):
            raise
        except Exception as exc:  # noqa: BLE001
            logger.error("Customer query failed: %s", type(exc).__name__)
            raise FabricReadError(f"Failed to read customers: {exc}") from exc
        total = int(count_df.iloc[0, 0]) if not count_df.empty else 0
        logger.info(
            "Fetched customer page row_count=%s total=%s",
            len(page_df),
            total,
        )
        return page_df, total

    def customer_called_by_ids(
        self,
        customer_ids: list[str],
    ) -> dict[str, Any]:
        """Return ``called`` for specific ids. Empty input does not query."""
        ids = [str(value).strip() for value in customer_ids if str(value).strip()]
        if not ids:
            return {}
        table = self._settings.customers_qualified_name
        found: dict[str, Any] = {}
        try:
            with self.open_connection() as conn:
                for start in range(0, len(ids), 200):
                    chunk = ids[start : start + 200]
                    marks = ", ".join("?" for _ in chunk)
                    sql = (
                        f"SELECT customer_id, called FROM {table} "
                        f"WHERE customer_id IN ({marks})"
                    )
                    df = self._execute_query_to_dataframe(conn, sql, chunk)
                    for _, row in df.iterrows():
                        found[str(row["customer_id"])] = row["called"]
        except (FabricReadError, AuthError):
            raise
        except Exception as exc:  # noqa: BLE001
            raise FabricReadError(
                f"Failed to read customer called values: {exc}"
            ) from exc
        return found
