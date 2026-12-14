"""Unit tests for Fabric notebook write service (mocked HTTP)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
import requests

from config.settings import Settings, clear_settings_cache
from services.auth import reset_authenticator
from services.employee_models import EmployeeCreate, EmployeeUpdate
from services.fabric_write import (
    FABRIC_API_BASE,
    NOTEBOOK_JOB_TYPE,
    FabricWriteError,
    FabricWriteService,
    JobStatus,
    WriteExecutionState,
    _notebook_params_payload,
    parse_notebook_error_code,
)


@pytest.fixture(autouse=True)
def _reset():
    clear_settings_cache()
    reset_authenticator()
    yield
    reset_authenticator()
    clear_settings_cache()


def _settings() -> Settings:
    return Settings(
        _env_file=None,
        AZURE_TENANT_ID="11111111-1111-1111-1111-111111111111",
        FABRIC_WORKSPACE_ID="ws-1",
        FABRIC_NOTEBOOK_ID="nb-1",
        FABRIC_LAKEHOUSE_ID="lh-1",
        FABRIC_JOB_POLL_INTERVAL_SECONDS=1,
        FABRIC_JOB_POLL_TIMEOUT_SECONDS=10,
    )


def _service(session: requests.Session | MagicMock) -> FabricWriteService:
    auth = MagicMock()
    token = MagicMock()
    token.token = "fake-api-token"
    auth.get_fabric_api_token.return_value = token
    return FabricWriteService(settings=_settings(), authenticator=auth, session=session)


def test_notebook_params_payload_types():
    payload = _notebook_params_payload(
        {"operation": "insert", "employee_id": 7, "salary_provided": True}
    )
    assert payload["operation"] == {"value": "insert", "type": "string"}
    assert payload["employee_id"] == {"value": "7", "type": "int"}
    assert payload["salary_provided"] == {"value": "true", "type": "bool"}


def test_parse_notebook_error_code():
    assert parse_notebook_error_code("ERROR_CODE=CONFLICT expected=1") == "CONFLICT"
    assert (
        parse_notebook_error_code(
            "ERROR_CODE=INTERNAL_ERROR RuntimeError: spark session unavailable"
        )
        == "INTERNAL_ERROR"
    )
    assert parse_notebook_error_code("ERROR_CODE=DUPLICATE employee exists") == "DUPLICATE"
    assert parse_notebook_error_code("ERROR_CODE=NOT_FOUND missing") == "NOT_FOUND"
    assert parse_notebook_error_code("nope") is None


def test_job_status_terminal_helpers():
    assert JobStatus.COMPLETED.is_terminal and JobStatus.COMPLETED.is_success
    assert JobStatus.FAILED.is_terminal and not JobStatus.FAILED.is_success
    assert not JobStatus.IN_PROGRESS.is_terminal
    assert JobStatus.from_api("In Progress") == JobStatus.IN_PROGRESS
    assert JobStatus.from_api("nope") == JobStatus.UNKNOWN


def test_submit_uses_run_notebook_job_type_and_items_api():
    session = MagicMock()
    response = MagicMock()
    response.status_code = 202
    response.headers = {
        "Location": (
            f"{FABRIC_API_BASE}/workspaces/ws-1/items/nb-1/jobs/instances/job-99"
        )
    }
    response.text = ""
    session.post.return_value = response

    svc = _service(session)
    job_id = svc.submit_notebook_job({"operation": "insert", "employee_id": 1})
    assert job_id == "job-99"
    session.post.assert_called_once()
    args, kwargs = session.post.call_args
    url = args[0] if args else kwargs.get("url")
    assert url == (
        f"{FABRIC_API_BASE}/workspaces/ws-1/items/nb-1/jobs/instances"
        f"?jobType={NOTEBOOK_JOB_TYPE}"
    )
    assert NOTEBOOK_JOB_TYPE == "RunNotebook"
    assert "RunOnDemand" not in url
    body = kwargs["json"]
    assert "executionData" in body
    assert "parameters" in body["executionData"]
    assert body["executionData"]["configuration"]["useStarterPool"] is True
    headers = kwargs["headers"]
    assert headers["Authorization"].startswith("Bearer ")


def test_submit_extracts_job_id_from_location():
    session = MagicMock()
    response = MagicMock()
    response.status_code = 202
    response.headers = {
        "Location": "https://api.fabric.microsoft.com/v1/workspaces/ws-1/items/nb-1/jobs/instances/job-99"
    }
    response.text = ""
    session.post.return_value = response

    svc = _service(session)
    job_id = svc.submit_notebook_job({"operation": "insert", "employee_id": 1})
    assert job_id == "job-99"
    session.post.assert_called_once()
    headers = session.post.call_args.kwargs["headers"]
    assert headers["Authorization"].startswith("Bearer ")


def test_submit_raises_on_http_error():
    session = MagicMock()
    response = MagicMock()
    response.status_code = 403
    response.text = "forbidden"
    response.headers = {}
    session.post.return_value = response
    svc = _service(session)
    with pytest.raises(FabricWriteError, match="403"):
        svc.submit_notebook_job({"operation": "insert"})


def test_wait_for_job_polls_until_completed():
    session = MagicMock()
    svc = _service(session)

    in_progress = MagicMock()
    in_progress.status_code = 200
    in_progress.json.return_value = {"status": "InProgress"}

    done = MagicMock()
    done.status_code = 200
    done.json.return_value = {"status": "Completed"}

    session.get.side_effect = [in_progress, done]
    result = svc.wait_for_job("job-1", poll_interval=0, timeout=5)
    assert result.success is True
    assert result.status == JobStatus.COMPLETED
    assert result.execution_state == WriteExecutionState.SUCCESS
    assert session.get.call_count == 2


def test_wait_for_job_timeout_is_unknown_not_failed():
    session = MagicMock()
    svc = _service(session)
    pending = MagicMock()
    pending.status_code = 200
    pending.json.return_value = {"status": "InProgress"}
    session.get.return_value = pending

    result = svc.wait_for_job("job-slow", poll_interval=0, timeout=1)
    assert result.success is False
    assert result.status == JobStatus.UNKNOWN
    assert result.execution_state == WriteExecutionState.UNKNOWN
    assert result.is_unknown is True
    assert not result.is_confirmed_failure
    assert "Timed out" in result.message
    assert "UNKNOWN" in result.message


def test_get_job_status_parses_conflict_error_code():
    session = MagicMock()
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {
        "status": "Failed",
        "failureReason": {
            "message": "ERROR_CODE=CONFLICT expected_version=1 actual_version=2"
        },
    }
    session.get.return_value = response
    result = _service(session).get_job_status("job-c")
    assert result.execution_state == WriteExecutionState.FAILED
    assert result.error_code == "CONFLICT"


def test_create_employee_submits_and_waits(monkeypatch):
    session = MagicMock()
    svc = _service(session)
    monkeypatch.setattr(svc, "submit_notebook_job", MagicMock(return_value="job-x"))
    monkeypatch.setattr(
        svc,
        "wait_for_job",
        MagicMock(
            return_value=MagicMock(
                success=True,
                job_id="job-x",
                status=JobStatus.COMPLETED,
                message="ok",
                execution_state=WriteExecutionState.SUCCESS,
            )
        ),
    )
    emp = EmployeeCreate(
        employee_id=2001,
        name="Test",
        department="Engineering",
        salary=1,
    )
    result = svc.create_employee(emp, idempotency_key="idem-1")
    assert result.success is True
    params = svc.submit_notebook_job.call_args.args[0]
    assert params["operation"] == "insert"
    assert params["target_table"] == "employees"
    assert params["idempotency_key"] == "idem-1"
    assert "version" not in params


def test_update_employee_sends_merge_with_expected_version(monkeypatch):
    session = MagicMock()
    svc = _service(session)
    monkeypatch.setattr(svc, "submit_notebook_job", MagicMock(return_value="job-y"))
    monkeypatch.setattr(
        svc,
        "wait_for_job",
        MagicMock(
            return_value=MagicMock(
                success=True,
                job_id="job-y",
                status=JobStatus.COMPLETED,
                message="ok",
                execution_state=WriteExecutionState.SUCCESS,
            )
        ),
    )
    emp = EmployeeUpdate(
        employee_id=1001, expected_version=4, department="Sales"
    )
    svc.update_employee(emp)
    params = svc.submit_notebook_job.call_args.args[0]
    assert params["operation"] == "merge"
    assert params["department"] == "Sales"
    assert params["expected_version"] == 4


def test_reconcile_job_does_not_submit():
    session = MagicMock()
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {"status": "Completed"}
    session.get.return_value = response
    svc = _service(session)
    result = svc.reconcile_job("job-z")
    assert result.job_id == "job-z"
    assert result.success is True
    session.post.assert_not_called()
    session.get.assert_called_once()
    get_url = session.get.call_args.args[0]
    assert get_url == (
        f"{FABRIC_API_BASE}/workspaces/ws-1/items/nb-1/jobs/instances/job-z"
    )


def test_get_job_status_uses_matching_items_instances_url():
    session = MagicMock()
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {"status": "InProgress"}
    session.get.return_value = response
    svc = _service(session)
    result = svc.get_job_status("job-abc")
    assert result.status == JobStatus.IN_PROGRESS
    assert result.execution_state == WriteExecutionState.UNKNOWN
    get_url = session.get.call_args.args[0]
    assert get_url == (
        f"{FABRIC_API_BASE}/workspaces/ws-1/items/nb-1/jobs/instances/job-abc"
    )
    assert "jobType=" not in get_url
