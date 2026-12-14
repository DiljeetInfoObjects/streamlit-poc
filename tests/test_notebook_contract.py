"""Fabric notebook parameter contract vs Python payload (no live Fabric)."""

from __future__ import annotations

from pathlib import Path

from services.employee_models import EmployeeCreate, EmployeeStatus, EmployeeUpdate

NOTEBOOK_SOURCE = (
    Path(__file__).resolve().parents[1] / "notebooks" / "upsert_employees.py"
).read_text(encoding="utf-8")

# Declared notebook parameter names in notebooks/upsert_employees.py
NOTEBOOK_PARAMS = {
    "operation",
    "employee_id",
    "name",
    "department",
    "salary",
    "salary_provided",
    "status",
    "expected_version",
    "idempotency_key",
    "created_at",
    "updated_at",
    "target_table",
    "target_schema",
    "lakehouse_id",
    "workspace_id",
}


def test_create_payload_keys_subset_of_notebook_contract():
    params = EmployeeCreate(
        employee_id=9,
        name="N",
        department="Sales",
        salary=10,
        status=EmployeeStatus.ACTIVE,
    ).to_notebook_params(idempotency_key="k1")
    # Context keys added by FabricWriteService
    params.update(
        {
            "target_table": "employees",
            "target_schema": "dbo",
            "lakehouse_id": "lh",
            "workspace_id": "ws",
        }
    )
    assert set(params.keys()) <= NOTEBOOK_PARAMS
    assert params["operation"] == "insert"
    assert "version" not in params
    assert params["idempotency_key"] == "k1"
    assert isinstance(params["employee_id"], int)
    assert isinstance(params["salary"], int)


def test_update_payload_keys_subset_of_notebook_contract():
    params = EmployeeUpdate(
        employee_id=9,
        expected_version=3,
        name="N2",
        salary=20,
    ).to_notebook_params()
    params.update(
        {
            "target_table": "employees",
            "target_schema": "dbo",
        }
    )
    assert set(params.keys()) <= NOTEBOOK_PARAMS
    assert params["operation"] == "merge"
    assert params["expected_version"] == 3
    assert params["salary_provided"] is True
    assert params["name"] == "N2"
    assert "department" not in params
    assert "status" not in params
    assert "idempotency_key" not in params


def test_notebook_emits_structured_business_and_internal_errors():
    """Notebook source must raise ERROR_CODE=* for app failureReason parsing."""
    assert "NotebookBusinessError" in NOTEBOOK_SOURCE
    for code in ("DUPLICATE", "CONFLICT", "NOT_FOUND", "INTERNAL_ERROR"):
        assert f'"{code}"' in NOTEBOOK_SOURCE
    assert "def _safe_internal_message(" in NOTEBOOK_SOURCE
    assert '"error_code": "INTERNAL_ERROR"' in NOTEBOOK_SOURCE
    assert 'NotebookBusinessError("INTERNAL_ERROR"' in NOTEBOOK_SOURCE
    # Unexpected exceptions must re-raise wrapped INTERNAL_ERROR (job Failed)
    assert "raise wrapped from exc" in NOTEBOOK_SOURCE


def test_notebook_occ_uses_expected_version_not_version_param():
    """Legacy notebook input ``version`` is removed; Delta column remains."""
    assert "expected_version = 0" in NOTEBOOK_SOURCE
    assert "\nversion = 1\n" not in NOTEBOOK_SOURCE
    assert 'StructField("version", IntegerType(), False)' in NOTEBOOK_SOURCE
