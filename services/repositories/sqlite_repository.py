"""Local SQLite EmployeeRepository for development and testing."""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional

from services.employee_models import (
    ALLOWED_DEPARTMENTS,
    EmployeeCreate,
    EmployeeRecord,
    EmployeeStatus,
    EmployeeUpdate,
)
from services.fabric_read import ConnectionStatus
from services.logging_config import get_logger
from services.repositories.base import (
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
    RepositoryError,
)

logger = get_logger(__name__)

_SEED_EMPLOYEES: list[tuple[int, str, str, int, str]] = [
    (1001, "Ava Chen", "Engineering", 120000, "Active"),
    (1002, "Ben Ortiz", "Sales", 95000, "Active"),
    (1003, "Chloe Patel", "HR", 88000, "On Leave"),
    (1004, "Diego Rossi", "Finance", 110000, "Active"),
    (1005, "Elena Berg", "Operations", 91000, "Inactive"),
    (1006, "Farah Khan", "Marketing", 87000, "Active"),
    (1007, "Gabriel Soto", "Engineering", 135000, "Active"),
    (1008, "Hana Kim", "Sales", 99000, "Active"),
    (1009, "Ivan Petrov", "Finance", 105000, "On Leave"),
    (1010, "Jade Nguyen", "HR", 82000, "Active"),
    (1011, "Kai Andersen", "Operations", 93000, "Active"),
    (1012, "Lina Moreau", "Marketing", 91000, "Inactive"),
    (1013, "Mateo Silva", "Engineering", 128000, "Active"),
    (1014, "Nora Walsh", "Sales", 97000, "Active"),
    (1015, "Omar Haddad", "Finance", 112000, "Active"),
    (1016, "Priya Shah", "HR", 86000, "Active"),
    (1017, "Quinn Blake", "Operations", 94000, "On Leave"),
    (1018, "Rosa Alvarez", "Marketing", 89000, "Active"),
    (1019, "Samir Ali", "Engineering", 142000, "Active"),
    (1020, "Tina Brooks", "Sales", 101000, "Inactive"),
]

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS employees (
    employee_id INTEGER PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    department TEXT NOT NULL,
    salary INTEGER NOT NULL CHECK (salary >= 0),
    status TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

_IDEMPOTENCY_SQL = """
CREATE TABLE IF NOT EXISTS create_idempotency (
    idempotency_key TEXT PRIMARY KEY NOT NULL,
    employee_id INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
"""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _parse_ts(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _row_to_record(row: sqlite3.Row) -> EmployeeRecord:
    keys = set(row.keys())
    version = int(row["version"]) if "version" in keys and row["version"] is not None else 1
    return EmployeeRecord(
        employee_id=int(row["employee_id"]),
        name=str(row["name"]),
        department=str(row["department"]),
        salary=int(row["salary"]),
        status=str(row["status"]),
        version=version,
        created_at=_parse_ts(row["created_at"]),
        updated_at=_parse_ts(row["updated_at"]),
    )


class SqliteEmployeeRepository:
    """Persistent SQLite-backed employee repository with OCC."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._lock = threading.RLock()
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    @property
    def backend_name(self) -> str:
        return "LOCAL"

    def check_connection(self) -> ConnectionStatus:
        try:
            with self._connect() as conn:
                conn.execute("SELECT 1")
            return ConnectionStatus(
                connected=True,
                message=f"SQLite ready at {self._db_path}",
                server=str(self._db_path),
                database="employees",
            )
        except Exception as exc:  # noqa: BLE001
            return ConnectionStatus(
                connected=False,
                message=f"SQLite unavailable: {exc}",
                server=str(self._db_path),
                database="employees",
            )

    def _migrate_schema(self, conn: sqlite3.Connection) -> None:
        """Add version column / idempotency table for DBs created before OCC."""
        cols = {row[1] for row in conn.execute("PRAGMA table_info(employees)").fetchall()}
        if cols and "version" not in cols:
            logger.info("Migrating SQLite schema: adding employees.version")
            conn.execute(
                "ALTER TABLE employees ADD COLUMN version INTEGER NOT NULL DEFAULT 1"
            )
        conn.execute(_IDEMPOTENCY_SQL)

    def _initialize(self) -> None:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(_SCHEMA_SQL)
                self._migrate_schema(conn)
                count = conn.execute("SELECT COUNT(*) AS c FROM employees").fetchone()["c"]
                if count == 0:
                    now = _utc_now_iso()
                    conn.executemany(
                        """
                        INSERT INTO employees (
                            employee_id, name, department, salary, status, version,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                        """,
                        [
                            (eid, name, dept, salary, status, now, now)
                            for eid, name, dept, salary, status in _SEED_EMPLOYEES
                        ],
                    )
                    logger.info(
                        "Seeded %s employees into %s",
                        len(_SEED_EMPLOYEES),
                        self._db_path,
                    )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(
            self._db_path,
            timeout=30,
            check_same_thread=False,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        try:
            yield conn
        finally:
            conn.close()

    def get_all(
        self,
        *,
        search: Optional[str] = None,
        department: Optional[str] = None,
    ) -> list[EmployeeRecord]:
        sql = (
            "SELECT employee_id, name, department, salary, status, version, "
            "created_at, updated_at FROM employees WHERE 1=1"
        )
        params: list[object] = []
        if search and search.strip():
            sql += " AND (name LIKE ? OR CAST(employee_id AS TEXT) LIKE ?)"
            pattern = f"%{search.strip()}%"
            params.extend([pattern, pattern])
        if department and department.strip() and department != "All":
            sql += " AND department = ?"
            params.append(department.strip())
        sql += " ORDER BY employee_id"

        with self._lock, self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [_row_to_record(r) for r in rows]

    def get_by_id(self, employee_id: int) -> Optional[EmployeeRecord]:
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        with self._lock, self._connect() as conn:
            row = conn.execute(
                """
                SELECT employee_id, name, department, salary, status, version,
                       created_at, updated_at
                FROM employees WHERE employee_id = ?
                """,
                (employee_id,),
            ).fetchone()
        return _row_to_record(row) if row else None

    def create(
        self,
        employee: EmployeeCreate,
        *,
        idempotency_key: str,
    ) -> EmployeeRecord:
        if not idempotency_key or not str(idempotency_key).strip():
            raise ValueError("idempotency_key is required")
        key = str(idempotency_key).strip()
        now = _utc_now_iso()

        with self._lock, self._connect() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")

                existing_key = conn.execute(
                    "SELECT employee_id FROM create_idempotency WHERE idempotency_key = ?",
                    (key,),
                ).fetchone()
                if existing_key is not None:
                    eid = int(existing_key["employee_id"])
                    row = conn.execute(
                        """
                        SELECT employee_id, name, department, salary, status, version,
                               created_at, updated_at
                        FROM employees WHERE employee_id = ?
                        """,
                        (eid,),
                    ).fetchone()
                    conn.execute("COMMIT")
                    if row is None:
                        raise RepositoryError(
                            f"Idempotency key {key} exists but employee {eid} missing"
                        )
                    return _row_to_record(row)

                try:
                    conn.execute(
                        """
                        INSERT INTO create_idempotency (idempotency_key, employee_id, created_at)
                        VALUES (?, ?, ?)
                        """,
                        (key, employee.employee_id, now),
                    )
                except sqlite3.IntegrityError:
                    # Concurrent claim of the same key — return the original row
                    existing_key = conn.execute(
                        "SELECT employee_id FROM create_idempotency WHERE idempotency_key = ?",
                        (key,),
                    ).fetchone()
                    if existing_key is None:
                        conn.execute("ROLLBACK")
                        raise RepositoryError(
                            f"Idempotency key conflict for key={key}"
                        )
                    eid = int(existing_key["employee_id"])
                    row = conn.execute(
                        """
                        SELECT employee_id, name, department, salary, status, version,
                               created_at, updated_at
                        FROM employees WHERE employee_id = ?
                        """,
                        (eid,),
                    ).fetchone()
                    conn.execute("COMMIT")
                    if row is None:
                        raise RepositoryError(
                            f"Idempotency key {key} exists but employee {eid} missing"
                        )
                    return _row_to_record(row)

                try:
                    conn.execute(
                        """
                        INSERT INTO employees (
                            employee_id, name, department, salary, status, version,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                        """,
                        (
                            employee.employee_id,
                            employee.name,
                            employee.department,
                            employee.salary,
                            employee.status.value,
                            now,
                            now,
                        ),
                    )
                except sqlite3.IntegrityError as exc:
                    conn.execute("ROLLBACK")
                    raise DuplicateEmployeeError(employee.employee_id) from exc

                conn.execute("COMMIT")
            except (DuplicateEmployeeError, RepositoryError, ValueError):
                raise
            except Exception:
                conn.execute("ROLLBACK")
                raise

        record = self.get_by_id(employee.employee_id)
        if record is None:
            raise RepositoryError("Insert succeeded but row could not be reloaded")
        return record

    def update(self, employee_id: int, employee: EmployeeUpdate) -> EmployeeRecord:
        if employee_id <= 0:
            raise ValueError("employee_id must be a positive integer")
        if employee.employee_id != employee_id:
            raise ValueError("employee_id path/body mismatch")
        if not employee.has_updates():
            raise ValueError("At least one field to update is required")

        with self._lock, self._connect() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                current = conn.execute(
                    """
                    SELECT employee_id, name, department, salary, status, version,
                           created_at, updated_at
                    FROM employees WHERE employee_id = ?
                    """,
                    (employee_id,),
                ).fetchone()
                if current is None:
                    conn.execute("ROLLBACK")
                    raise EmployeeNotFoundError(employee_id)

                actual_version = int(current["version"])
                if actual_version != employee.expected_version:
                    conn.execute("ROLLBACK")
                    raise ConcurrencyConflictError(
                        employee_id,
                        expected_version=employee.expected_version,
                        actual_version=actual_version,
                    )

                new_name = employee.name if employee.name is not None else current["name"]
                new_dept = (
                    employee.department
                    if employee.department is not None
                    else current["department"]
                )
                new_salary = (
                    employee.salary if employee.salary is not None else current["salary"]
                )
                new_status = (
                    employee.status.value
                    if employee.status is not None
                    else current["status"]
                )
                if new_dept not in ALLOWED_DEPARTMENTS:
                    conn.execute("ROLLBACK")
                    raise ValueError(f"Invalid department: {new_dept}")
                try:
                    EmployeeStatus(new_status)
                except ValueError as exc:
                    conn.execute("ROLLBACK")
                    raise ValueError(f"Invalid status: {new_status}") from exc

                now = _utc_now_iso()
                new_version = actual_version + 1
                cursor = conn.execute(
                    """
                    UPDATE employees
                    SET name = ?, department = ?, salary = ?, status = ?,
                        version = ?, updated_at = ?
                    WHERE employee_id = ? AND version = ?
                    """,
                    (
                        new_name,
                        new_dept,
                        new_salary,
                        new_status,
                        new_version,
                        now,
                        employee_id,
                        employee.expected_version,
                    ),
                )
                if cursor.rowcount != 1:
                    # Re-read for actual version if possible
                    again = conn.execute(
                        "SELECT version FROM employees WHERE employee_id = ?",
                        (employee_id,),
                    ).fetchone()
                    conn.execute("ROLLBACK")
                    if again is None:
                        raise EmployeeNotFoundError(employee_id)
                    raise ConcurrencyConflictError(
                        employee_id,
                        expected_version=employee.expected_version,
                        actual_version=int(again["version"]),
                    )
                conn.execute("COMMIT")
            except (
                EmployeeNotFoundError,
                ConcurrencyConflictError,
                ValueError,
                DuplicateEmployeeError,
            ):
                raise
            except Exception:
                conn.execute("ROLLBACK")
                raise

        record = self.get_by_id(employee_id)
        if record is None:
            raise RepositoryError("Update succeeded but row could not be reloaded")
        return record
