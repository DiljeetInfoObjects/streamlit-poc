"""SQLite repository CRUD, OCC, concurrency, and transaction tests."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from services.employee_models import EmployeeCreate, EmployeeStatus, EmployeeUpdate
from services.employee_service import EmployeeService
from services.repositories.base import (
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
)
from services.repositories.sqlite_repository import SqliteEmployeeRepository


@pytest.fixture()
def repo(tmp_path):
    db = tmp_path / "employees.db"
    return SqliteEmployeeRepository(db)


@pytest.fixture()
def service(repo):
    return EmployeeService(repo)


def test_seed_has_at_least_20(repo):
    rows = repo.get_all()
    assert len(rows) >= 20
    assert all(r.version == 1 for r in rows)


def test_crud_roundtrip(repo):
    created = repo.create(
        EmployeeCreate(
            employee_id=3001,
            name="Test User",
            department="Engineering",
            salary=1000,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="create-3001",
    )
    assert created.employee_id == 3001
    assert created.version == 1
    assert repo.get_by_id(3001) is not None

    updated = repo.update(
        3001,
        EmployeeUpdate(
            employee_id=3001,
            expected_version=1,
            salary=2000,
            name="Test User 2",
        ),
    )
    assert updated.salary == 2000
    assert updated.name == "Test User 2"
    assert updated.version == 2
    assert updated.updated_at is not None


def test_successful_version_increment(repo):
    row = repo.get_by_id(1001)
    assert row is not None and row.version == 1
    updated = repo.update(
        1001,
        EmployeeUpdate(employee_id=1001, expected_version=1, name="Ava Chen Updated"),
    )
    assert updated.version == 2
    again = repo.update(
        1001,
        EmployeeUpdate(employee_id=1001, expected_version=2, salary=121000),
    )
    assert again.version == 3


def test_stale_version_conflict(repo):
    with pytest.raises(ConcurrencyConflictError) as excinfo:
        repo.update(
            1001,
            EmployeeUpdate(employee_id=1001, expected_version=99, name="Nope"),
        )
    assert excinfo.value.expected_version == 99
    assert excinfo.value.actual_version == 1


def test_two_users_same_version_one_conflicts(repo):
    errors: list[BaseException] = []
    successes = []

    def attempt(name: str) -> None:
        try:
            record = repo.update(
                1002,
                EmployeeUpdate(employee_id=1002, expected_version=1, name=name),
            )
            successes.append(record)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=attempt, args=("User A",))
    t2 = threading.Thread(target=attempt, args=("User B",))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert len(successes) == 1
    assert successes[0].version == 2
    assert any(isinstance(e, ConcurrencyConflictError) for e in errors)


def test_duplicate_id(repo):
    payload = EmployeeCreate(
        employee_id=1001,
        name="Dup",
        department="Sales",
        salary=1,
        status=EmployeeStatus.ACTIVE,
    )
    with pytest.raises(DuplicateEmployeeError):
        repo.create(payload, idempotency_key="dup-1")


def test_idempotent_create_same_key(repo):
    payload = EmployeeCreate(
        employee_id=3101,
        name="Idem",
        department="HR",
        salary=10,
        status=EmployeeStatus.ACTIVE,
    )
    first = repo.create(payload, idempotency_key="same-key")
    second = repo.create(payload, idempotency_key="same-key")
    assert first.employee_id == second.employee_id == 3101
    assert len([r for r in repo.get_all() if r.employee_id == 3101]) == 1


def test_missing_record_update(repo):
    with pytest.raises(EmployeeNotFoundError):
        repo.update(
            99999,
            EmployeeUpdate(employee_id=99999, expected_version=1, name="Nope"),
        )


def test_invalid_input_via_service(service):
    with pytest.raises(ValueError):
        service.create_employee(
            employee_id=1,
            name=" ",
            department="Engineering",
            salary=1,
            status="Active",
        )
    with pytest.raises(ValueError):
        service.create_employee(
            employee_id=1,
            name="X",
            department="Legal",
            salary=1,
            status="Active",
        )


def test_search_and_department_filter(repo):
    rows = repo.get_all(search="Ava")
    assert any(r.employee_id == 1001 for r in rows)
    eng = repo.get_all(department="Engineering")
    assert eng and all(r.department == "Engineering" for r in eng)


def test_transaction_rollback_on_duplicate(repo, tmp_path):
    before = len(repo.get_all())
    with pytest.raises(DuplicateEmployeeError):
        repo.create(
            EmployeeCreate(
                employee_id=1001,
                name="Dup",
                department="Sales",
                salary=1,
                status=EmployeeStatus.ACTIVE,
            ),
            idempotency_key="rollback-dup",
        )
    assert len(repo.get_all()) == before


def test_concurrent_updates_different_rows(repo):
    def update_one(employee_id: int, salary: int, version: int) -> None:
        repo.update(
            employee_id,
            EmployeeUpdate(
                employee_id=employee_id,
                expected_version=version,
                salary=salary,
            ),
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(update_one, 1003, 89000, 1),
            pool.submit(update_one, 1004, 111000, 1),
            pool.submit(update_one, 1005, 92000, 1),
        ]
        for f in futures:
            f.result()

    assert repo.get_by_id(1003).salary == 89000
    assert repo.get_by_id(1003).version == 2


def test_concurrent_create_same_id(repo):
    errors: list[BaseException] = []
    successes = []

    def create_once(key: str) -> None:
        try:
            record = repo.create(
                EmployeeCreate(
                    employee_id=4001,
                    name="Race",
                    department="HR",
                    salary=10,
                    status=EmployeeStatus.ACTIVE,
                ),
                idempotency_key=key,
            )
            successes.append(record)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [
        threading.Thread(target=create_once, args=("race-a",)),
        threading.Thread(target=create_once, args=("race-b",)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(successes) == 1
    assert any(isinstance(e, DuplicateEmployeeError) for e in errors)
    assert repo.get_by_id(4001) is not None


def test_schema_migration_adds_version(tmp_path):
    """Existing DB without version column is migrated safely."""
    import sqlite3

    path = tmp_path / "legacy.db"
    conn = sqlite3.connect(path)
    conn.execute(
        """
        CREATE TABLE employees (
            employee_id INTEGER PRIMARY KEY NOT NULL,
            name TEXT NOT NULL,
            department TEXT NOT NULL,
            salary INTEGER NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "INSERT INTO employees VALUES (1,'A','Engineering',1,'Active','t','t')"
    )
    conn.commit()
    conn.close()

    repo = SqliteEmployeeRepository(path)
    row = repo.get_by_id(1)
    assert row is not None
    assert row.version == 1


def test_persists_across_reopen(tmp_path):
    path = tmp_path / "persist.db"
    repo1 = SqliteEmployeeRepository(path)
    repo1.create(
        EmployeeCreate(
            employee_id=5001,
            name="Persist Me",
            department="Finance",
            salary=50,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="persist-1",
    )
    repo2 = SqliteEmployeeRepository(path)
    assert repo2.get_by_id(5001) is not None
    assert repo2.get_by_id(5001).version == 1
    assert len(repo2.get_all()) >= 21
