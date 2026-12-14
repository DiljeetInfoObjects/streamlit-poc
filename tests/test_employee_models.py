"""Unit tests for employee validation and notebook parameter serialization."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from services.employee_models import EmployeeCreate, EmployeeStatus, EmployeeUpdate


def test_create_valid_employee():
    emp = EmployeeCreate(
        employee_id=2001,
        name="  Ada Lovelace  ",
        department="Engineering",
        salary=150000,
        status=EmployeeStatus.ACTIVE,
    )
    assert emp.name == "Ada Lovelace"
    params = emp.to_notebook_params(idempotency_key="key-1")
    assert params["operation"] == "insert"
    assert params["employee_id"] == 2001
    assert params["name"] == "Ada Lovelace"
    assert params["department"] == "Engineering"
    assert "version" not in params  # Delta version set in notebook, not a REST param
    assert params["idempotency_key"] == "key-1"
    assert "created_at" in params
    assert "updated_at" in params


def test_create_requires_idempotency_key():
    emp = EmployeeCreate(
        employee_id=1,
        name="X",
        department="Sales",
        salary=1,
    )
    with pytest.raises(ValueError, match="idempotency_key"):
        emp.to_notebook_params(idempotency_key=" ")


def test_create_rejects_invalid_department():
    with pytest.raises(ValidationError):
        EmployeeCreate(
            employee_id=1,
            name="X",
            department="Legal",
            salary=1,
        )


def test_create_rejects_missing_department():
    with pytest.raises(ValidationError):
        EmployeeCreate(
            employee_id=1,
            name="X",
            salary=1,
        )


def test_create_rejects_blank_name():
    with pytest.raises(ValidationError):
        EmployeeCreate(
            employee_id=1,
            name="   ",
            department="Sales",
            salary=1,
        )


def test_create_rejects_non_positive_id():
    with pytest.raises(ValidationError):
        EmployeeCreate(
            employee_id=0,
            name="X",
            department="Sales",
            salary=1,
        )


def test_update_all_optional_fields_omitted_rejected():
    upd = EmployeeUpdate(employee_id=1001, expected_version=1)
    assert not upd.has_updates()
    with pytest.raises(ValueError, match="At least one field"):
        upd.to_notebook_params()


def test_update_salary_only_omits_name_department_status():
    upd = EmployeeUpdate(employee_id=1001, expected_version=3, salary=0)
    params = upd.to_notebook_params()
    assert params["operation"] == "merge"
    assert params["salary"] == 0
    assert params["salary_provided"] is True
    assert params["expected_version"] == 3
    assert "name" not in params
    assert "department" not in params
    assert "status" not in params
    assert "updated_at" in params


def test_update_department_only():
    upd = EmployeeUpdate(employee_id=101, expected_version=1, department="HR")
    params = upd.to_notebook_params()
    assert params["department"] == "HR"
    assert params["salary_provided"] is False
    assert params["salary"] == 0
    assert "name" not in params
    assert "status" not in params
    assert params["expected_version"] == 1


def test_update_name_and_status():
    upd = EmployeeUpdate(
        employee_id=101,
        expected_version=2,
        name="New Name",
        status=EmployeeStatus.ON_LEAVE,
    )
    params = upd.to_notebook_params()
    assert params["name"] == "New Name"
    assert params["status"] == "On Leave"
    assert "department" not in params
    assert params["salary_provided"] is False
    assert params["expected_version"] == 2


def test_update_requires_expected_version():
    with pytest.raises(ValidationError):
        EmployeeUpdate(employee_id=1001, name="X")
