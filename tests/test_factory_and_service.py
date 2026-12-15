"""Backend factory selection and service-layer contract tests."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from config.settings import Settings, clear_settings_cache
from services.employee_models import EmployeeRecord
from services.employee_service import EmployeeService
from services.repositories.base import (
    BackendConfigurationError,
    DuplicateEmployeeError,
    EmployeeRepository,
)
from services.repositories.factory import create_employee_repository
from services.repositories.sqlite_repository import SqliteEmployeeRepository


@pytest.fixture(autouse=True)
def _clear():
    clear_settings_cache()
    yield
    clear_settings_cache()


def test_factory_selects_local(tmp_path):
    settings = Settings(
        _env_file=None,
        DATA_BACKEND="local",
        SQLITE_DB_PATH=str(tmp_path / "t.db"),
    )
    repo = create_employee_repository(settings)
    assert isinstance(repo, SqliteEmployeeRepository)
    assert repo.backend_name == "LOCAL"


def test_factory_fabric_missing_config_raises():
    settings = Settings(_env_file=None, DATA_BACKEND="fabric")
    with pytest.raises(BackendConfigurationError):
        create_employee_repository(settings)


def test_unknown_backend_fails_settings_validation():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, DATA_BACKEND="postgres")


def test_fabric_init_failure_does_not_return_sqlite(monkeypatch, tmp_path):
    settings = Settings(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="s",
        FABRIC_SQL_DATABASE="d",
        FABRIC_WORKSPACE_ID="w",
        FABRIC_NOTEBOOK_ID="n",
        SQLITE_DB_PATH=str(tmp_path / "should-not-use.db"),
    )

    def boom(*_a, **_k):
        raise RuntimeError("fabric down")

    monkeypatch.setattr(
        "services.repositories.factory.FabricEmployeeRepository",
        boom,
    )
    with pytest.raises(BackendConfigurationError, match="Fabric"):
        create_employee_repository(settings)
    # Ensure no silent SQLite file was created as fallback
    assert not (tmp_path / "should-not-use.db").exists()


def test_repository_protocol_with_sqlite(tmp_path):
    repo = SqliteEmployeeRepository(tmp_path / "p.db")
    assert isinstance(repo, EmployeeRepository)


def test_service_create_duplicate(tmp_path):
    service = EmployeeService(SqliteEmployeeRepository(tmp_path / "s.db"))
    with pytest.raises(DuplicateEmployeeError):
        service.create_employee(
            employee_id=1001,
            name="X",
            department="Sales",
            salary=1,
            status="Active",
            idempotency_key="svc-dup",
        )


def test_service_update_requires_version(tmp_path):
    service = EmployeeService(SqliteEmployeeRepository(tmp_path / "s3.db"))
    timed = service.update_employee(
        employee_id=1001,
        expected_version=1,
        name="Ava Renamed",
    )
    assert timed.value.version == 2


def test_service_edit_prefers_authoritative_record_over_sql():
    class _Repo:
        backend_name = "FABRIC"

        def get_by_id(self, employee_id):
            return EmployeeRecord(
                employee_id=employee_id,
                name="Stale SQL",
                department="Sales",
                salary=1,
                status="Active",
                version=1,
            )

        def get_authoritative_employee(self, employee_id):
            return EmployeeRecord(
                employee_id=employee_id,
                name="From Delta",
                department="Engineering",
                salary=90,
                status="Active",
                version=4,
            )

    timed = EmployeeService(_Repo()).get_employee_for_edit(9)
    assert timed.value.name == "From Delta"
    assert timed.value.version == 4
    assert timed.value.salary == 90


def test_service_edit_falls_back_to_get_by_id(tmp_path):
    service = EmployeeService(SqliteEmployeeRepository(tmp_path / "edit.db"))
    timed = service.get_employee_for_edit(1001)
    assert timed.value is not None
    assert timed.value.employee_id == 1001
    assert timed.value.version == service.get_employee(1001).value.version


def test_service_times_operations(tmp_path):
    service = EmployeeService(SqliteEmployeeRepository(tmp_path / "s2.db"))
    timed = service.list_employees()
    assert timed.duration_seconds >= 0
    assert len(timed.value) >= 20
    df_timed = service.list_employees_dataframe(department="Engineering")
    assert not df_timed.value.empty
