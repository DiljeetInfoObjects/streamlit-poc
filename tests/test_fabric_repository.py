"""Fabric repository adapter tests (mocked Fabric services — no live calls)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pytest

from config.settings import Settings
from services.employee_models import EmployeeCreate, EmployeeStatus, EmployeeUpdate
from services.fabric_write import JobStatus, NotebookJobResult, WriteExecutionState
from services.repositories.base import (
    BackendConfigurationError,
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
    RepositoryError,
    WriteStateUnknownError,
    WriteVerificationPendingError,
)
from services.repositories.fabric_repository import (
    _SQL_VISIBILITY_BACKOFF_SECONDS,
    FabricEmployeeRepository,
)


def _settings() -> Settings:
    return Settings(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="server.datawarehouse.fabric.microsoft.com",
        FABRIC_SQL_DATABASE="EmployeesLH",
        FABRIC_WORKSPACE_ID="ws",
        FABRIC_NOTEBOOK_ID="nb",
    )


def _repo(read=None, write=None, sleep_fn=None) -> FabricEmployeeRepository:
    return FabricEmployeeRepository(
        _settings(),
        read_service=read or MagicMock(),
        write_service=write or MagicMock(),
        sleep_fn=sleep_fn or MagicMock(),
    )


def _install_per_attempt_connections(read: MagicMock) -> dict:
    """Each ``open_connection()`` yields a new connection and records close order.

    ``conn.close`` is invoked only by ``close_odbc_connection``. The mock
    context manager's ``__exit__`` does not close, so a ``close`` event proves
    the explicit close.
    """
    state: dict = {"conns": [], "events": []}

    def open_connection():
        index = len(state["conns"])
        conn = MagicMock(name=f"odbc_conn_{index}")
        conn.closed = False

        def close():
            conn.closed = True
            state["events"].append(("close", index))

        conn.close.side_effect = close
        cm = MagicMock(name=f"odbc_cm_{index}")

        def exit_cm(*_args):
            state["events"].append(("exit", index))
            return False

        cm.__enter__.return_value = conn
        cm.__exit__.side_effect = exit_cm
        state["conns"].append(conn)
        return cm

    read.open_connection.side_effect = open_connection
    return state


def _sleep_after_close(state: dict) -> MagicMock:
    """Fail if any visibility connection is still open when a retry sleeps."""

    def _sleep(delay: float) -> None:
        assert state["conns"], "slept before a visibility connection was opened"
        assert all(conn.closed is True for conn in state["conns"])
        state["events"].append(("sleep", delay))

    return MagicMock(side_effect=_sleep)


def _completed_job(job_id: str = "j1") -> NotebookJobResult:
    return NotebookJobResult(
        job_id=job_id,
        status=JobStatus.COMPLETED,
        workspace_id="ws",
        notebook_id="nb",
        success=True,
        message="ok",
        execution_state=WriteExecutionState.SUCCESS,
    )


def _employee_series(**overrides):
    base = {
        "employee_id": 9,
        "name": "N",
        "department": "Sales",
        "salary": 10,
        "status": "Active",
        "version": 1,
        "created_at": None,
        "updated_at": None,
    }
    base.update(overrides)
    return pd.Series(base)


def test_missing_fabric_config_raises():
    with pytest.raises(BackendConfigurationError):
        FabricEmployeeRepository(Settings(_env_file=None, DATA_BACKEND="fabric"))


def test_get_all_maps_dataframe():
    read = MagicMock()
    read.list_employees.return_value = pd.DataFrame(
        [
            {
                "employee_id": 1,
                "name": "A",
                "department": "Engineering",
                "salary": 1,
                "status": "Active",
                "version": 2,
                "created_at": None,
                "updated_at": None,
            }
        ]
    )
    rows = _repo(read=read).get_all()
    assert len(rows) == 1
    assert rows[0].name == "A"
    assert rows[0].version == 2


def test_create_requires_successful_notebook_job():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = _employee_series()
    write.create_employee.return_value = NotebookJobResult(
        job_id="j1",
        status=JobStatus.COMPLETED,
        workspace_id="ws",
        notebook_id="nb",
        success=True,
        message="ok",
        execution_state=WriteExecutionState.SUCCESS,
    )
    record = _repo(read=read, write=write).create(
        EmployeeCreate(
            employee_id=9,
            name="N",
            department="Sales",
            salary=10,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="key-1",
    )
    assert record.employee_id == 9
    write.create_employee.assert_called_once()
    assert write.create_employee.call_args.kwargs["idempotency_key"] == "key-1"


def test_create_confirmed_failure():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = None
    write.create_employee.return_value = NotebookJobResult(
        job_id="j2",
        status=JobStatus.FAILED,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message="Notebook job failed: boom",
        execution_state=WriteExecutionState.FAILED,
    )
    with pytest.raises(RepositoryError, match="j2"):
        _repo(read=read, write=write).create(
            EmployeeCreate(
                employee_id=9,
                name="N",
                department="Sales",
                salary=10,
                status=EmployeeStatus.ACTIVE,
            ),
            idempotency_key="key-fail",
        )


def test_create_timeout_is_unknown_not_failed():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = None
    write.create_employee.return_value = NotebookJobResult(
        job_id="j-timeout",
        status=JobStatus.UNKNOWN,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message="Timed out… Outcome is UNKNOWN",
        execution_state=WriteExecutionState.UNKNOWN,
    )
    with pytest.raises(WriteStateUnknownError) as excinfo:
        _repo(read=read, write=write).create(
            EmployeeCreate(
                employee_id=9,
                name="N",
                department="Sales",
                salary=10,
                status=EmployeeStatus.ACTIVE,
            ),
            idempotency_key="key-to",
        )
    assert excinfo.value.job_id == "j-timeout"
    assert excinfo.value.idempotency_key == "key-to"
    # Must not look like a confirmed failure path that invites blind retry
    assert "UNKNOWN" in str(excinfo.value) or "Timed out" in str(excinfo.value)


def test_no_second_submit_on_reconcile():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = _employee_series()
    write.reconcile_job.return_value = NotebookJobResult(
        job_id="j-timeout",
        status=JobStatus.COMPLETED,
        workspace_id="ws",
        notebook_id="nb",
        success=True,
        message="ok",
        execution_state=WriteExecutionState.SUCCESS,
    )
    record = _repo(read=read, write=write).reconcile_create(
        job_id="j-timeout",
        employee_id=9,
        idempotency_key="key-to",
    )
    assert record.employee_id == 9
    write.create_employee.assert_not_called()
    write.reconcile_job.assert_called_once_with("j-timeout")
    assert write.submit_notebook_job.call_count == 0


def test_reconcile_still_in_progress_remains_unknown():
    write = MagicMock()
    write.reconcile_job.return_value = NotebookJobResult(
        job_id="j-running",
        status=JobStatus.IN_PROGRESS,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message="in progress",
        execution_state=WriteExecutionState.UNKNOWN,
    )
    with pytest.raises(WriteStateUnknownError):
        _repo(write=write).reconcile_create(job_id="j-running", employee_id=9)


def test_create_same_key_replay_when_row_already_visible():
    """Same idempotency key must return the original row, not DuplicateEmployeeError."""
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = _employee_series()
    write.create_employee.return_value = NotebookJobResult(
        job_id="j-replay",
        status=JobStatus.COMPLETED,
        workspace_id="ws",
        notebook_id="nb",
        success=True,
        message="Idempotent replay for key=key-same",
        execution_state=WriteExecutionState.SUCCESS,
    )
    record = _repo(read=read, write=write).create(
        EmployeeCreate(
            employee_id=9,
            name="N",
            department="Sales",
            salary=10,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="key-same",
    )
    assert record.employee_id == 9
    write.create_employee.assert_called_once()


def test_create_duplicate_from_notebook_error_code():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = None
    write.create_employee.return_value = NotebookJobResult(
        job_id="j-dup",
        status=JobStatus.FAILED,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message="failed",
        execution_state=WriteExecutionState.FAILED,
        failure_reason="ERROR_CODE=DUPLICATE employee_id 9 already exists",
        error_code="DUPLICATE",
    )
    with pytest.raises(DuplicateEmployeeError):
        _repo(read=read, write=write).create(
            EmployeeCreate(
                employee_id=9,
                name="N",
                department="Sales",
                salary=10,
                status=EmployeeStatus.ACTIVE,
            ),
            idempotency_key="key-dup2",
        )


def test_update_missing_employee():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = None
    with pytest.raises(EmployeeNotFoundError):
        _repo(read=read, write=write).update(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="X"),
        )
    write.update_employee.assert_not_called()


def test_update_raises_on_confirmed_failure():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = _employee_series(employee_id=42, version=1)
    write.update_employee.return_value = NotebookJobResult(
        job_id="j3",
        status=JobStatus.FAILED,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message="failed",
        execution_state=WriteExecutionState.FAILED,
    )
    with pytest.raises(RepositoryError, match="j3"):
        _repo(read=read, write=write).update(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="New"),
        )


def test_update_conflict_from_notebook():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = _employee_series(employee_id=42, version=2)
    write.update_employee.return_value = NotebookJobResult(
        job_id="j4",
        status=JobStatus.FAILED,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message="conflict",
        execution_state=WriteExecutionState.FAILED,
        failure_reason="ERROR_CODE=CONFLICT expected_version=1 actual_version=2",
        error_code="CONFLICT",
    )
    with pytest.raises(ConcurrencyConflictError) as excinfo:
        _repo(read=read, write=write).update(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="New"),
        )
    assert excinfo.value.actual_version == 2


def test_create_internal_error_maps_to_safe_repository_error():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = None
    sensitive = (
        "ERROR_CODE=INTERNAL_ERROR AnalysisException: "
        "Path abfss://secrets@storage/lakehouse/_delta_log not found"
    )
    write.create_employee.return_value = NotebookJobResult(
        job_id="j-int",
        status=JobStatus.FAILED,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message=f"Notebook job failed: {sensitive}",
        execution_state=WriteExecutionState.FAILED,
        failure_reason=sensitive,
        error_code="INTERNAL_ERROR",
    )
    with pytest.raises(RepositoryError) as excinfo:
        _repo(read=read, write=write).create(
            EmployeeCreate(
                employee_id=9,
                name="N",
                department="Sales",
                salary=10,
                status=EmployeeStatus.ACTIVE,
            ),
            idempotency_key="key-int",
        )
    err = str(excinfo.value)
    assert "j-int" in err
    assert "internal error" in err.lower()
    assert "abfss://" not in err
    assert "secrets@" not in err
    assert "AnalysisException" not in err


def test_update_internal_error_maps_to_safe_repository_error():
    read = MagicMock()
    write = MagicMock()
    read.get_employee.return_value = _employee_series(employee_id=42, version=1)
    sensitive = (
        "ERROR_CODE=INTERNAL_ERROR java.lang.RuntimeException: "
        "token=eyJhbGciOiJIUzI1NiJ9.payload.sig"
    )
    write.update_employee.return_value = NotebookJobResult(
        job_id="j-int-u",
        status=JobStatus.FAILED,
        workspace_id="ws",
        notebook_id="nb",
        success=False,
        message=f"Notebook job failed: {sensitive}",
        execution_state=WriteExecutionState.FAILED,
        failure_reason=sensitive,
        error_code="INTERNAL_ERROR",
    )
    with pytest.raises(RepositoryError) as excinfo:
        _repo(read=read, write=write).update(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="New"),
        )
    err = str(excinfo.value)
    assert "j-int-u" in err
    assert "internal error" in err.lower()
    assert "eyJ" not in err
    assert "token=" not in err


def test_create_immediate_sql_visibility():
    read = MagicMock()
    write = MagicMock()
    sleep = MagicMock()
    state = _install_per_attempt_connections(read)
    read.get_employee.return_value = _employee_series(employee_id=9)
    write.create_employee.return_value = _completed_job("j-vis-imm")
    record = _repo(read=read, write=write, sleep_fn=sleep).create(
        EmployeeCreate(
            employee_id=9,
            name="N",
            department="Sales",
            salary=10,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="key-vis-imm",
    )
    assert record.employee_id == 9
    sleep.assert_not_called()
    write.create_employee.assert_called_once()
    assert write.submit_notebook_job.call_count == 0
    assert read.open_connection.call_count == 1
    conn = state["conns"][0]
    read.get_employee.assert_called_once_with(9, connection=conn)
    assert state["events"] == [("close", 0), ("exit", 0)]
    assert conn.closed is True


def test_create_delayed_sql_visibility():
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    read.get_employee.side_effect = [
        None,
        None,
        _employee_series(employee_id=9),
    ]
    write.create_employee.return_value = _completed_job("j-vis-delay")
    record = _repo(read=read, write=write, sleep_fn=sleep).create(
        EmployeeCreate(
            employee_id=9,
            name="N",
            department="Sales",
            salary=10,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="key-vis-delay",
    )
    assert record.employee_id == 9
    assert sleep.call_args_list == [((2,),), ((4,),)]
    write.create_employee.assert_called_once()
    assert write.submit_notebook_job.call_count == 0
    assert write.update_employee.call_count == 0
    assert read.get_employee.call_count == 3
    assert [c.kwargs.get("connection") for c in read.get_employee.call_args_list] == (
        state["conns"]
    )
    assert read.open_connection.call_count == 3
    assert state["events"] == [
        ("close", 0),
        ("exit", 0),
        ("sleep", 2),
        ("close", 1),
        ("exit", 1),
        ("sleep", 4),
        ("close", 2),
        ("exit", 2),
    ]


def test_create_sql_still_invisible_is_pending_not_failed():
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    read.get_employee.return_value = None
    write.create_employee.return_value = _completed_job("j-vis-miss")
    with pytest.raises(WriteVerificationPendingError) as excinfo:
        _repo(read=read, write=write, sleep_fn=sleep).create(
            EmployeeCreate(
                employee_id=9,
                name="N",
                department="Sales",
                salary=10,
                status=EmployeeStatus.ACTIVE,
            ),
            idempotency_key="key-vis-miss",
        )
    assert excinfo.value.job_id == "j-vis-miss"
    assert excinfo.value.employee_id == 9
    assert excinfo.value.idempotency_key == "key-vis-miss"
    assert isinstance(excinfo.value, WriteStateUnknownError)
    assert [c.args[0] for c in sleep.call_args_list] == list(
        _SQL_VISIBILITY_BACKOFF_SECONDS
    )
    write.create_employee.assert_called_once()
    assert write.submit_notebook_job.call_count == 0
    polls = len(_SQL_VISIBILITY_BACKOFF_SECONDS) + 1
    with_conn = [
        c
        for c in read.get_employee.call_args_list
        if c.kwargs.get("connection") is not None
    ]
    fresh = [
        c
        for c in read.get_employee.call_args_list
        if c.kwargs.get("connection") is None
    ]
    assert len(with_conn) == polls
    assert [c.kwargs["connection"] for c in with_conn] == state["conns"]
    assert len(fresh) == 1
    assert read.open_connection.call_count == polls
    assert all(conn.closed is True for conn in state["conns"])


def test_create_visibility_closes_connection_on_read_error():
    read = MagicMock()
    write = MagicMock()
    sleep = MagicMock()
    state = _install_per_attempt_connections(read)
    from services.fabric_read import FabricReadError

    read.get_employee.side_effect = FabricReadError("sql down")
    write.create_employee.return_value = _completed_job("j-vis-err")
    with pytest.raises(RepositoryError, match="sql down"):
        _repo(read=read, write=write, sleep_fn=sleep).create(
            EmployeeCreate(
                employee_id=9,
                name="N",
                department="Sales",
                salary=10,
                status=EmployeeStatus.ACTIVE,
            ),
            idempotency_key="key-vis-err",
        )
    assert state["events"] == [("close", 0), ("exit", 0)]
    sleep.assert_not_called()


def test_visibility_backoff_schedule_and_max_elapsed():
    """Restored (2,4,8,12) so SQL lag past ~12s can still confirm."""
    assert _SQL_VISIBILITY_BACKOFF_SECONDS == (2, 4, 8, 12)
    assert sum(_SQL_VISIBILITY_BACKOFF_SECONDS) == 26


def test_create_visibility_survives_realistic_sql_lag():
    """Confirm after four empty polls (uses full early backoff window)."""
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    read.get_employee.side_effect = [
        None,
        None,
        None,
        None,
        _employee_series(employee_id=9),
    ]
    write.create_employee.return_value = _completed_job("j-vis-lag")
    record = _repo(read=read, write=write, sleep_fn=sleep).create(
        EmployeeCreate(
            employee_id=9,
            name="N",
            department="Sales",
            salary=10,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="key-vis-lag",
    )
    assert record.employee_id == 9
    assert [c.args[0] for c in sleep.call_args_list] == [2, 4, 8, 12]
    assert read.get_employee.call_count == 5
    assert [c.kwargs.get("connection") for c in read.get_employee.call_args_list] == (
        state["conns"]
    )
    assert read.open_connection.call_count == 5
    assert len({id(conn) for conn in state["conns"]}) == 5
    assert all(conn.closed is True for conn in state["conns"])


def test_create_later_connection_confirms_after_earlier_misses():
    """A later fresh connection can see the row the earlier connections missed."""
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    visible = _employee_series(employee_id=9, version=1)

    def get_employee(employee_id, connection=None):
        assert connection is state["conns"][-1]
        if len(state["conns"]) < 3:
            return None
        return visible

    read.get_employee.side_effect = get_employee
    write.create_employee.return_value = _completed_job("j-vis-fresh")
    record = _repo(read=read, write=write, sleep_fn=sleep).create(
        EmployeeCreate(
            employee_id=9,
            name="N",
            department="Sales",
            salary=10,
            status=EmployeeStatus.ACTIVE,
        ),
        idempotency_key="key-vis-fresh",
    )
    assert record.employee_id == 9
    assert record.version == 1
    assert len(state["conns"]) == 3
    assert sleep.call_args_list == [((2,),), ((4,),)]
    write.create_employee.assert_called_once()
    assert all(conn.closed is True for conn in state["conns"])
    closes = [event for event in state["events"] if event[0] == "close"]
    sleeps = [event for event in state["events"] if event[0] == "sleep"]
    assert closes == [("close", 0), ("close", 1), ("close", 2)]
    assert sleeps == [("sleep", 2), ("sleep", 4)]
    assert state["events"].index(("close", 0)) < state["events"].index(("sleep", 2))
    assert state["events"].index(("close", 1)) < state["events"].index(("sleep", 4))


def test_update_immediate_sql_visibility_checks_version_and_fields():
    read = MagicMock()
    write = MagicMock()
    sleep = MagicMock()
    state = _install_per_attempt_connections(read)
    # Pre-check (exists) then post-write verification
    read.get_employee.side_effect = [
        _employee_series(employee_id=42, version=1, name="Old"),
        _employee_series(employee_id=42, version=2, name="New", salary=10),
    ]
    write.update_employee.return_value = _completed_job("j-upd-imm")
    record = _repo(read=read, write=write, sleep_fn=sleep).update(
        42,
        EmployeeUpdate(employee_id=42, expected_version=1, name="New"),
    )
    assert record.version == 2
    assert record.name == "New"
    sleep.assert_not_called()
    write.update_employee.assert_called_once()
    assert write.submit_notebook_job.call_count == 0
    # First call is existence check (no connection); second is visibility.
    assert read.get_employee.call_args_list[0].args == (42,)
    assert read.get_employee.call_args_list[0].kwargs == {}
    conn = state["conns"][0]
    assert read.get_employee.call_args_list[1] == ((42,), {"connection": conn})
    assert state["events"] == [("close", 0), ("exit", 0)]


def test_update_delayed_visibility_while_old_version_still_shown():
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    old = _employee_series(employee_id=42, version=1, name="Old")
    updated = _employee_series(
        employee_id=42, version=2, name="New", department="Sales", salary=99
    )
    # 1) pre-update existence, 2-3) stale old version, 4) reflected update
    read.get_employee.side_effect = [old, old, old, updated]
    write.update_employee.return_value = _completed_job("j-upd-delay")
    record = _repo(read=read, write=write, sleep_fn=sleep).update(
        42,
        EmployeeUpdate(
            employee_id=42,
            expected_version=1,
            name="New",
            salary=99,
        ),
    )
    assert record.version == 2
    assert record.name == "New"
    assert record.salary == 99
    assert sleep.call_args_list == [((2,),), ((4,),)]
    write.update_employee.assert_called_once()
    assert write.create_employee.call_count == 0
    assert write.submit_notebook_job.call_count == 0
    visibility_calls = read.get_employee.call_args_list[1:]
    assert [c.kwargs.get("connection") for c in visibility_calls] == state["conns"]
    assert len({id(conn) for conn in state["conns"]}) == 3
    assert state["events"] == [
        ("close", 0),
        ("exit", 0),
        ("sleep", 2),
        ("close", 1),
        ("exit", 1),
        ("sleep", 4),
        ("close", 2),
        ("exit", 2),
    ]


def test_update_later_connection_confirms_new_version():
    """Stale early connections do not block a later connection that shows v2."""
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    old = _employee_series(employee_id=42, version=1, name="Old")
    updated = _employee_series(employee_id=42, version=2, name="New", salary=99)

    def get_employee(employee_id, connection=None):
        if connection is None:
            return old
        if state["conns"].index(connection) < 2:
            return old
        return updated

    read.get_employee.side_effect = get_employee
    write.update_employee.return_value = _completed_job("j-upd-fresh")
    record = _repo(read=read, write=write, sleep_fn=sleep).update(
        42,
        EmployeeUpdate(employee_id=42, expected_version=1, name="New", salary=99),
    )
    assert record.version == 2
    assert record.name == "New"
    assert record.salary == 99
    assert len(state["conns"]) == 3
    assert sleep.call_args_list == [((2,),), ((4,),)]
    write.update_employee.assert_called_once()
    assert all(conn.closed is True for conn in state["conns"])
    assert state["events"].index(("close", 0)) < state["events"].index(("sleep", 2))
    assert state["events"].index(("close", 1)) < state["events"].index(("sleep", 4))


def test_update_sql_never_reflects_is_pending_not_failed():
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    stale = _employee_series(employee_id=42, version=1, name="Old")
    read.get_employee.return_value = stale
    write.update_employee.return_value = _completed_job("j-upd-miss")
    with pytest.raises(WriteVerificationPendingError) as excinfo:
        _repo(read=read, write=write, sleep_fn=sleep).update(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="New"),
        )
    assert excinfo.value.job_id == "j-upd-miss"
    assert excinfo.value.employee_id == 42
    assert excinfo.value.idempotency_key is None
    assert [c.args[0] for c in sleep.call_args_list] == list(
        _SQL_VISIBILITY_BACKOFF_SECONDS
    )
    polls = len(_SQL_VISIBILITY_BACKOFF_SECONDS) + 1
    assert read.open_connection.call_count == polls
    assert all(conn.closed is True for conn in state["conns"])
    write.update_employee.assert_called_once()
    assert write.submit_notebook_job.call_count == 0


def test_update_existence_alone_is_not_success():
    """Row still at old version must keep polling even though employee_id exists."""
    read = MagicMock()
    write = MagicMock()
    state = _install_per_attempt_connections(read)
    sleep = _sleep_after_close(state)
    stale = _employee_series(employee_id=42, version=1, name="Old")
    read.get_employee.return_value = stale
    write.update_employee.return_value = _completed_job("j-upd-stale")
    with pytest.raises(WriteVerificationPendingError):
        _repo(read=read, write=write, sleep_fn=sleep).update(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="New"),
        )
    # Pre-check + one connection per poll + one fresh diagnostic read.
    polls = len(_SQL_VISIBILITY_BACKOFF_SECONDS) + 1
    assert read.get_employee.call_count == 1 + polls + 1
    write.update_employee.assert_called_once()
    assert read.open_connection.call_count == polls
    assert len({id(conn) for conn in state["conns"]}) == polls
    fresh = [
        c
        for c in read.get_employee.call_args_list
        if c.kwargs.get("connection") is None
    ]
    assert len(fresh) == 2
