"""Read employees from the Fabric Lakehouse SQL analytics endpoint.

The SQL analytics endpoint is read-only. All queries use parameterized SQL
via pyodbc. Authentication uses a Microsoft Entra access token acquired for
the SQL audience (separate from Fabric REST).
"""

from __future__ import annotations

import struct
import time
from dataclasses import dataclass
from typing import Any, Optional

import pandas as pd

from config.settings import Settings, get_settings
from services.auth import AuthError, FabricAuthenticator, get_authenticator
from services.logging_config import get_logger

logger = get_logger(__name__)

# ODBC SQL_COPT_SS_ACCESS_TOKEN attribute used by Microsoft ODBC Driver
SQL_COPT_SS_ACCESS_TOKEN = 1256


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


def _odbc_connection_string(server: str, database: str) -> str:
    """Build an ODBC connection string for Fabric SQL with Entra token auth."""
    return (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server={server},1433;"
        f"Database={database};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
    )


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
            with self._connect() as conn:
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
        )
        token_struct = _build_token_struct(token.token)
        logger.info(
            "Opening ODBC connection to server=%s database=%s",
            self._settings.fabric_sql_server,
            self._settings.fabric_sql_database,
        )
        connect_started = time.perf_counter()
        try:
            conn = pyodbc.connect(
                conn_str,
                attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct},
            )
        except pyodbc.Error as exc:
            raise FabricReadError(f"ODBC connection failed: {exc}") from exc
        connection_ms = (time.perf_counter() - connect_started) * 1000.0
        logger.info("fabric_read.connection_duration_ms=%.1f", connection_ms)
        return conn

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
        # version is required for OCC; Lakehouse tables must include it (default 1)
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
            with self._connect() as conn:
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

    def get_employee(self, employee_id: int) -> Optional[pd.Series]:
        """Return a single employee by id, or None if not found."""
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")

        total_started = time.perf_counter()
        table = self._settings.employees_qualified_name
        sql = (
            f"SELECT employee_id, name, department, salary, status, version, "
            f"created_at, updated_at FROM {table} WHERE employee_id = ?"
        )
        try:
            with self._connect() as conn:
                df = self._execute_query_to_dataframe(conn, sql, [employee_id])
        except (FabricReadError, AuthError):
            raise
        except Exception as exc:  # noqa: BLE001
            raise FabricReadError(f"Failed to read employee {employee_id}: {exc}") from exc

        total_ms = (time.perf_counter() - total_started) * 1000.0
        logger.info(
            "fabric_read.total_duration_ms=%.1f operation=get_employee row_count=%s",
            total_ms,
            len(df),
        )
        if df.empty:
            return None
        return df.iloc[0]
