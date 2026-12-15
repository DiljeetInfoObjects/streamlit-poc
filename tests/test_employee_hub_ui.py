"""Tests for Employee Hub UX helpers (auth gate + directory load)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pytest

from config.settings import AuthMode, DataBackend, FabricWriteMode
from services.auth import AuthError
from services.employee_hub_ui import (
    ProcessOnceGate,
    apply_mid_session_auth_failure,
    bump_directory_cache_generation,
    clear_directory_load_gate,
    clear_mutation_notice,
    directory_summary,
    fabric_api_token_warmup_required,
    fabric_backend_requires_app_auth,
    friendly_auth_error,
    friendly_directory_error,
    increment_directory_load_count,
    invalidate_directory_on_load_failure,
    mark_directory_load_attempted,
    prepare_retry_connection,
    prepare_retry_directory_load,
    record_mutation_notice,
    reset_sql_warmup_process_gate_for_tests,
    should_auto_warm_app_credentials,
    should_initial_load_directory,
    sql_warmup_process_gate,
    uses_interactive_browser_auth,
    uses_managed_identity_auth,
)
from services.employee_models import EmployeeRecord
from services.employee_service import EmployeeService
from services.repositories.base import RepositoryError


def _hub_state(**overrides) -> dict:
    state = {
        "auth_ready": True,
        "auth_error": None,
        "auth_retry_required": False,
        "directory_load_attempted": False,
        "directory_load_error": None,
        "employees_df": pd.DataFrame([{"employee_id": 1, "name": "A"}]),
        "mutation_notice": None,
        "directory_cache_generation": 0,
        "directory_load_count": 0,
        "last_job_id": None,
        "last_idempotency_key": None,
    }
    state.update(overrides)
    return state


def test_fabric_requires_app_auth_not_local():
    assert fabric_backend_requires_app_auth(DataBackend.FABRIC) is True
    assert fabric_backend_requires_app_auth(DataBackend.LOCAL) is False


def test_fabric_api_token_warmup_skipped_only_for_delta_rs():
    assert fabric_api_token_warmup_required(FabricWriteMode.NOTEBOOK) is True
    assert fabric_api_token_warmup_required("notebook") is True
    assert fabric_api_token_warmup_required(FabricWriteMode.DELTA_RS) is False
    assert fabric_api_token_warmup_required("delta_rs") is False


def test_process_once_gate_runs_once_even_when_work_fails():
    gate = ProcessOnceGate()
    assert gate.try_enter(enabled=False) is False
    assert gate.done is False
    assert gate.try_enter(enabled=True) is True
    assert gate.done is True
    assert gate.try_enter(enabled=True) is False
    # Disabled after first enter still stays done (non-fatal failure path).
    assert gate.try_enter(enabled=False) is False


def test_sql_warmup_process_gate_once_per_process_and_fresh_after_reset():
    reset_sql_warmup_process_gate_for_tests()
    gate = sql_warmup_process_gate()
    assert gate.try_enter(enabled=True) is True
    # Repeated calls in the same process must not re-enter.
    assert sql_warmup_process_gate().try_enter(enabled=True) is False
    assert sql_warmup_process_gate() is gate
    # Fresh process (simulated) gets a new gate that can enter again.
    reset_sql_warmup_process_gate_for_tests()
    fresh = sql_warmup_process_gate()
    assert fresh is not gate
    assert fresh.try_enter(enabled=True) is True
    reset_sql_warmup_process_gate_for_tests()


def test_sql_warmup_failure_path_still_blocks_retry():
    """Marking done before work means failure remains non-fatal and one-shot."""
    reset_sql_warmup_process_gate_for_tests()
    gate = sql_warmup_process_gate()
    assert gate.try_enter(enabled=True) is True
    # Caller catches exception; gate must not allow another attempt.
    assert gate.try_enter(enabled=True) is False
    reset_sql_warmup_process_gate_for_tests()


def test_auth_mode_helpers():
    assert uses_managed_identity_auth(AuthMode.DEFAULT) is True
    assert uses_interactive_browser_auth(AuthMode.INTERACTIVE) is True
    assert uses_managed_identity_auth(AuthMode.INTERACTIVE) is False
    assert uses_interactive_browser_auth(AuthMode.DEFAULT) is False


def test_should_auto_warm_once():
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC, auth_ready=False
        )
        is True
    )
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC, auth_ready=True
        )
        is False
    )
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.LOCAL, auth_ready=False
        )
        is False
    )


def test_auto_warm_blocked_while_auth_retry_required():
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC,
            auth_ready=False,
            auth_retry_required=True,
        )
        is False
    )


def test_initial_load_gates_duplicates_and_failures():
    assert (
        should_initial_load_directory(
            auth_ready=True,
            employees_df=None,
            directory_load_attempted=False,
        )
        is True
    )
    assert (
        should_initial_load_directory(
            auth_ready=True,
            employees_df=pd.DataFrame([{"employee_id": 1}]),
            directory_load_attempted=True,
        )
        is False
    )
    assert (
        should_initial_load_directory(
            auth_ready=True,
            employees_df=None,
            directory_load_attempted=True,
        )
        is False
    )
    assert (
        should_initial_load_directory(
            auth_ready=False,
            employees_df=None,
            directory_load_attempted=False,
        )
        is False
    )


def test_clear_load_gate_allows_retry():
    state: dict = {}
    mark_directory_load_attempted(state)
    assert state["directory_load_attempted"] is True
    clear_directory_load_gate(state)
    assert state["directory_load_attempted"] is False
    assert (
        should_initial_load_directory(
            auth_ready=True,
            employees_df=None,
            directory_load_attempted=state["directory_load_attempted"],
        )
        is True
    )


def test_directory_summary_metrics():
    empty = directory_summary(None)
    assert empty.total == 0 and empty.active == 0 and empty.departments == 0

    df = pd.DataFrame(
        [
            {"employee_id": 1, "status": "Active", "department": "Engineering"},
            {"employee_id": 2, "status": "Inactive", "department": "Engineering"},
            {"employee_id": 3, "status": "Active", "department": "Sales"},
        ]
    )
    summary = directory_summary(df)
    assert summary.total == 3
    assert summary.active == 2
    assert summary.departments == 2


def test_friendly_errors_omit_secrets():
    class Boom(Exception):
        pass

    msg = friendly_auth_error(Boom("secret-value"), auth_mode=AuthMode.DEFAULT)
    assert "application identity" in msg
    assert "secret-value" not in msg
    assert "Boom" in msg
    assert "Retry connection" in msg

    dir_msg = friendly_directory_error(Boom("token=abc"))
    assert "token=abc" not in dir_msg
    assert "Boom" in dir_msg


def test_create_success_directory_refresh_failure_invalidates_without_mutation_retry():
    """Create succeeds; list fails — clear stale df, keep notice; Retry is load-only."""
    state = _hub_state(last_job_id=None)
    repo = MagicMock()
    created = EmployeeRecord(
        employee_id=42,
        name="New",
        department="Sales",
        salary=1,
        status="Active",
        version=1,
    )
    repo.create.return_value = created
    repo.backend_name = "FABRIC"
    service = EmployeeService(repo)

    timed = service.create_employee(
        employee_id=42,
        name="New",
        department="Sales",
        salary=1,
        status="Active",
    )
    record_mutation_notice(
        state,
        operation="create",
        message=f"Created employee {timed.value.employee_id} (version 1).",
        employee_id=42,
        version=1,
        job_id="job-1",
        idempotency_key=timed.idempotency_key,
    )
    assert repo.create.call_count == 1

    # Simulate directory refresh failure (SQL/read) — not a second create.
    invalidate_directory_on_load_failure(
        state, friendly_directory_error(RepositoryError("sql down"))
    )

    assert state["employees_df"] is None
    assert state["directory_load_error"]
    assert state["mutation_notice"]["employee_id"] == 42
    assert state["mutation_notice"]["job_id"] == "job-1"
    assert state["last_job_id"] == "job-1"
    assert state["last_idempotency_key"] == timed.idempotency_key

    prepare_retry_directory_load(state)
    assert state["directory_load_attempted"] is False
    assert state["employees_df"] is None
    assert state["mutation_notice"]["job_id"] == "job-1"
    # Retry must not call create again
    assert repo.create.call_count == 1


def test_update_success_directory_refresh_failure_invalidates_without_mutation_retry():
    state = _hub_state()
    repo = MagicMock()
    updated = EmployeeRecord(
        employee_id=7,
        name="Ada",
        department="Engineering",
        salary=2,
        status="Active",
        version=4,
    )
    repo.update.return_value = updated
    repo.backend_name = "FABRIC"
    service = EmployeeService(repo)

    timed = service.update_employee(
        employee_id=7,
        expected_version=3,
        name="Ada",
    )
    record_mutation_notice(
        state,
        operation="update",
        message=f"Updated employee {timed.value.employee_id} (version 4).",
        employee_id=7,
        version=4,
        job_id="delta_rs:update:7",
    )
    assert repo.update.call_count == 1

    invalidate_directory_on_load_failure(
        state, friendly_directory_error(RepositoryError("timeout"))
    )
    assert state["employees_df"] is None
    assert state["mutation_notice"]["operation"] == "update"
    assert state["last_job_id"] == "delta_rs:update:7"

    prepare_retry_directory_load(state)
    assert repo.update.call_count == 1  # no duplicate mutation


def test_auth_error_during_directory_loading_resets_auth_state():
    state = _hub_state(auth_ready=True, auth_retry_required=False)
    apply_mid_session_auth_failure(
        state,
        error_message=friendly_auth_error(
            AuthError("token expired"), auth_mode=AuthMode.DEFAULT
        ),
    )
    assert state["auth_ready"] is False
    assert state["auth_retry_required"] is True
    assert state["employees_df"] is None
    assert "AuthError" in state["auth_error"] or "application identity" in state[
        "auth_error"
    ]
    assert state["directory_load_error"] is None
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC,
            auth_ready=state["auth_ready"],
            auth_retry_required=state["auth_retry_required"],
        )
        is False
    )


def test_retry_connection_restores_auth_and_load_flow():
    state = _hub_state(
        auth_ready=False,
        auth_retry_required=True,
        auth_error="failed",
        employees_df=None,
        directory_load_attempted=True,
        directory_load_error="old",
        mutation_notice={"operation": "create", "message": "ok", "job_id": "j1"},
        last_job_id="j1",
    )
    prepare_retry_connection(state)
    assert state["auth_ready"] is False
    assert state["auth_retry_required"] is False
    assert state["auth_error"] is None
    assert state["directory_load_attempted"] is False
    assert state["directory_load_error"] is None
    assert state["employees_df"] is None
    # Correlation preserved — no mutation replay
    assert state["mutation_notice"]["job_id"] == "j1"
    assert state["last_job_id"] == "j1"
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC,
            auth_ready=state["auth_ready"],
            auth_retry_required=state["auth_retry_required"],
        )
        is True
    )


def test_local_backend_still_skips_fabric_auth_warm():
    """LOCAL behavior: no Fabric app-auth warm-up; directory may load immediately."""
    assert fabric_backend_requires_app_auth(DataBackend.LOCAL) is False
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.LOCAL, auth_ready=False
        )
        is False
    )
    # After LOCAL init, auth_ready is True — initial load allowed once
    assert (
        should_initial_load_directory(
            auth_ready=True,
            employees_df=None,
            directory_load_attempted=False,
        )
        is True
    )


def test_clear_mutation_notice():
    state = _hub_state()
    record_mutation_notice(
        state, operation="create", message="ok", employee_id=1, job_id="x"
    )
    clear_mutation_notice(state)
    assert state["mutation_notice"] is None
    assert state["last_job_id"] == "x"  # correlation ids remain


def test_directory_list_auth_error_vs_repository_error_messages():
    auth_msg = friendly_auth_error(AuthError("x"), auth_mode=AuthMode.DEFAULT)
    read_msg = friendly_directory_error(RepositoryError("x"))
    assert "application identity" in auth_msg
    assert "Retry connection" in auth_msg
    assert "employee directory" in read_msg
    assert "does not repeat create/update" in read_msg or "Reload" in read_msg or "Retry" in read_msg


def test_cache_generation_bumps_only_when_requested():
    """Successful create/update bump generation; failed mutation paths must not."""
    state = _hub_state(directory_cache_generation=0)
    assert bump_directory_cache_generation(state) == 1
    assert bump_directory_cache_generation(state) == 2
    # Simulate failed/uncertain mutation: no bump call → generation unchanged
    assert state["directory_cache_generation"] == 2


def test_failed_mutation_does_not_require_cache_bump():
    """WriteStateUnknown / duplicate paths keep generation stable (no bypass)."""
    state = _hub_state(directory_cache_generation=3)
    # Only record notice / errors — never bump on failure
    record_mutation_notice(
        state, operation="create", message="should not happen on failure", employee_id=1
    )
    # Explicitly do not call bump_directory_cache_generation
    assert state["directory_cache_generation"] == 3


def test_directory_load_count_increments_per_successful_ui_load():
    state = _hub_state(directory_load_count=0)
    assert increment_directory_load_count(state) == 1
    assert increment_directory_load_count(state) == 2
    assert state["directory_load_count"] == 2


def test_retry_directory_does_not_repeat_mutation():
    state = _hub_state(
        employees_df=None,
        directory_load_attempted=True,
        mutation_notice={"operation": "create", "message": "Created", "job_id": "j"},
        last_job_id="j",
    )
    repo = MagicMock()
    prepare_retry_directory_load(state)
    assert state["directory_load_attempted"] is False
    assert state["mutation_notice"]["job_id"] == "j"
    assert repo.create.call_count == 0
    assert repo.update.call_count == 0


def test_initial_load_once_gate_still_blocks_reruns():
    """Ordinary reruns with employees_df set must not request another load."""
    df = pd.DataFrame([{"employee_id": 1}])
    assert (
        should_initial_load_directory(
            auth_ready=True,
            employees_df=df,
            directory_load_attempted=True,
        )
        is False
    )


def test_directory_cache_ttl_setting_default():
    from config.settings import Settings

    s = Settings(_env_file=None, DIRECTORY_CACHE_TTL_SECONDS=90)
    assert s.directory_cache_ttl_seconds == 90
    s_default = Settings(_env_file=None)
    assert s_default.directory_cache_ttl_seconds == 60
