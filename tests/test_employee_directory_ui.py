"""Tests for Employee Directory / inline accordion edit helpers."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from services.employee_directory_ui import (
    DIRECTORY_COLUMNS,
    DIRECTORY_HEADERS,
    EditSession,
    apply_reload_latest,
    apply_update_failure,
    apply_update_success,
    begin_update,
    build_update_kwargs,
    can_open_or_switch_editor,
    cancel_inline_editor,
    conflict_reload_message,
    department_index,
    edit_form_key,
    editor_controls_locked,
    form_display_values,
    is_editor_open_for,
    only_one_editor_open,
    apply_confirmed_overlay,
    open_edit_session,
    open_edit_session_from_row,
    open_inline_editor,
    prune_confirmed_records,
    remember_confirmed_record,
    sync_directory_with_confirmed,
    write_success_message,
    queue_inline_update,
    should_execute_pending_update,
    status_index,
)
from services.employee_models import EmployeeRecord
from services.employee_service import EmployeeService
from services.repositories.base import ConcurrencyConflictError, DuplicateEmployeeError
from services.repositories.sqlite_repository import SqliteEmployeeRepository


def _record(
    *,
    employee_id: int = 1001,
    name: str = "Ava Chen",
    department: str = "Engineering",
    salary: int = 120000,
    status: str = "Active",
    version: int = 3,
) -> EmployeeRecord:
    now = datetime.now(timezone.utc)
    return EmployeeRecord(
        employee_id=employee_id,
        name=name,
        department=department,
        salary=salary,
        status=status,
        version=version,
        created_at=now,
        updated_at=now,
    )


def _blank_ui_state() -> dict:
    return {
        "active_edit_employee_id": None,
        "edit_session": None,
        "edit_form_revision": 0,
        "edit_error": None,
        "edit_conflict": None,
        "update_in_progress": False,
        "pending_update": None,
        "edit_draft": None,
        "row_success": None,
        "show_create": False,
    }


def test_directory_columns_contract():
    assert DIRECTORY_COLUMNS == (
        "employee_id",
        "name",
        "department",
        "salary",
        "status",
        "version",
    )
    assert DIRECTORY_HEADERS[-1] == "Action"
    assert len(DIRECTORY_HEADERS) == 7


def test_directory_loading_and_refresh(tmp_path):
    db = tmp_path / "dir.db"
    repo = SqliteEmployeeRepository(str(db))
    service = EmployeeService(repo)

    timed = service.list_employees_dataframe()
    assert set(DIRECTORY_COLUMNS).issubset(set(timed.value.columns))
    assert len(timed.value) >= 1

    service.create_employee(
        employee_id=9001,
        name="New Hire",
        department="Sales",
        salary=90000,
        status="Active",
    )
    refreshed = service.list_employees_dataframe()
    ids = set(refreshed.value["employee_id"].astype(int))
    assert 9001 in ids


def test_one_editor_open_at_a_time():
    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(_record(employee_id=1001, version=1)))
    assert state["active_edit_employee_id"] == 1001
    assert only_one_editor_open(state)
    assert is_editor_open_for(state, 1001)
    assert not is_editor_open_for(state, 1002)


def test_switching_employees_discards_previous_editor():
    state = _blank_ui_state()
    open_inline_editor(
        state, open_edit_session(_record(employee_id=1001, name="A", version=1))
    )
    rev_after_first = state["edit_form_revision"]
    open_inline_editor(
        state, open_edit_session(_record(employee_id=1002, name="B", version=2))
    )
    assert state["active_edit_employee_id"] == 1002
    assert state["edit_session"]["name"] == "B"
    assert state["edit_session"]["expected_version"] == 2
    assert state["edit_form_revision"] == rev_after_first + 1
    assert only_one_editor_open(state)
    assert state["edit_error"] is None


def test_cancel_discards_changes():
    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(_record(employee_id=1001)))
    state["edit_error"] = "stale"
    cancel_inline_editor(state)
    assert state["active_edit_employee_id"] is None
    assert state["edit_session"] is None
    assert state["edit_error"] is None
    assert state["edit_conflict"] is None


def test_successful_update_closes_editor_and_sets_row_success(tmp_path):
    db = tmp_path / "upd.db"
    repo = SqliteEmployeeRepository(str(db))
    service = EmployeeService(repo)
    before = service.get_employee(1001).value
    assert before is not None

    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(before))
    kwargs = build_update_kwargs(
        EditSession.from_dict(state["edit_session"]),
        name="Ava Updated",
        department=before.department,
        salary=before.salary,
        status=before.status,
    )
    timed = service.update_employee(**kwargs)
    apply_update_success(
        state,
        employee_id=timed.value.employee_id,
        version=timed.value.version,
        duration_seconds=timed.duration_seconds,
    )

    assert state["active_edit_employee_id"] is None
    assert state["edit_session"] is None
    assert state["row_success"]["employee_id"] == 1001
    assert f"v{before.version + 1}" in state["row_success"]["message"]

    directory = service.list_employees_dataframe()
    match = directory.value[directory.value["employee_id"] == 1001].iloc[0]
    assert int(match["version"]) == before.version + 1
    assert match["name"] == "Ava Updated"


def test_failed_update_keeps_editor_open():
    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(_record(employee_id=1001, version=1)))
    begin_update(state)
    apply_update_failure(state, error_message="Update failed: boom")
    assert state["active_edit_employee_id"] == 1001
    assert state["edit_session"] is not None
    assert state["edit_error"] == "Update failed: boom"
    assert state["update_in_progress"] is False


def test_occ_conflict_and_reload_latest(tmp_path):
    db = tmp_path / "conflict.db"
    repo = SqliteEmployeeRepository(str(db))
    service = EmployeeService(repo)
    before = service.get_employee(1001).value
    assert before is not None

    state = _blank_ui_state()
    stale = open_edit_session(before)
    open_inline_editor(state, stale)
    rev_before_reload = state["edit_form_revision"]

    service.update_employee(
        employee_id=before.employee_id,
        expected_version=before.version,
        name="Winner",
    )
    kwargs = build_update_kwargs(
        stale,
        name="Loser",
        department=before.department,
        salary=before.salary,
        status=before.status,
    )
    with pytest.raises(ConcurrencyConflictError) as excinfo:
        service.update_employee(**kwargs)

    apply_update_failure(
        state,
        error_message=conflict_reload_message(excinfo.value.actual_version),
        conflict_actual_version=excinfo.value.actual_version,
        is_conflict=True,
    )
    assert state["active_edit_employee_id"] == 1001
    assert state["edit_conflict"]["actual_version"] == before.version + 1
    assert "conflict" in state["edit_error"].lower()

    latest = service.get_employee(before.employee_id).value
    assert latest is not None
    apply_reload_latest(state, latest)
    assert state["edit_session"]["expected_version"] == latest.version
    assert state["edit_session"]["name"] == "Winner"
    assert state["edit_error"] is None
    assert state["edit_conflict"] is None
    assert state["edit_form_revision"] == rev_before_reload + 1


def test_never_refresh_version_just_before_submit():
    session = EditSession(
        employee_id=1001,
        expected_version=1,
        name="Old",
        department="Engineering",
        salary=1,
        status="Active",
    )
    kwargs = build_update_kwargs(
        session,
        name="New",
        department="Sales",
        salary=2,
        status="Inactive",
    )
    assert kwargs["expected_version"] == 1


def test_begin_update_prevents_duplicate_submit():
    state = _blank_ui_state()
    assert begin_update(state) is True
    assert begin_update(state) is False


def test_create_behavior_remains_intact(tmp_path):
    db = tmp_path / "create.db"
    repo = SqliteEmployeeRepository(str(db))
    service = EmployeeService(repo)

    timed = service.create_employee(
        employee_id=9100,
        name="Create Me",
        department="Finance",
        salary=75000,
        status="Active",
    )
    assert timed.value.employee_id == 9100
    assert timed.value.version == 1
    assert timed.idempotency_key

    with pytest.raises(DuplicateEmployeeError):
        service.create_employee(
            employee_id=9100,
            name="Dup",
            department="Finance",
            salary=1,
            status="Active",
        )


def test_partial_update_behavior_preserved(tmp_path):
    db = tmp_path / "partial.db"
    repo = SqliteEmployeeRepository(str(db))
    service = EmployeeService(repo)
    before = service.get_employee(1001).value
    assert before is not None

    timed = service.update_employee(
        employee_id=before.employee_id,
        expected_version=before.version,
        department="HR",
    )
    assert timed.value.department == "HR"
    assert timed.value.name == before.name
    assert timed.value.salary == before.salary
    assert timed.value.version == before.version + 1


def test_prepopulated_and_version_read_only():
    record = _record(
        name="Jordan Lee",
        department="HR",
        salary=88000,
        status="On Leave",
        version=2,
    )
    session = open_edit_session(record)
    assert session.name == "Jordan Lee"
    assert session.expected_version == 2
    kwargs = build_update_kwargs(
        session,
        name="Changed",
        department="Sales",
        salary=1,
        status="Inactive",
    )
    assert kwargs["expected_version"] == 2
    assert "version" not in kwargs
    with pytest.raises(Exception):
        session.expected_version = 99  # type: ignore[misc]


def test_correct_expected_version_passed_to_service(tmp_path):
    db = tmp_path / "occ.db"
    repo = SqliteEmployeeRepository(str(db))
    service = EmployeeService(repo)
    row = service.get_employee(1001).value
    assert row is not None
    session = open_edit_session(row)
    kwargs = build_update_kwargs(
        session,
        name=row.name,
        department=row.department,
        salary=row.salary + 1,
        status=row.status,
    )
    spy = MagicMock(wraps=service.update_employee)
    service.update_employee = spy  # type: ignore[method-assign]
    service.update_employee(**kwargs)
    assert spy.call_args.kwargs["expected_version"] == row.version


def test_open_edit_session_from_row():
    row = {
        "employee_id": 42,
        "name": "Pat",
        "department": "Sales",
        "salary": 50000,
        "status": "Active",
        "version": 4,
    }
    session = open_edit_session_from_row(row)
    assert session == EditSession(
        employee_id=42,
        expected_version=4,
        name="Pat",
        department="Sales",
        salary=50000,
        status="Active",
    )


def test_edit_session_roundtrip_dict():
    session = open_edit_session(_record(version=9))
    restored = EditSession.from_dict(session.to_dict())
    assert restored == session


def test_status_and_department_index():
    assert status_index("Active", ["Active", "Inactive"]) == 0
    assert status_index("Missing", ["Active", "Inactive"]) == 0
    assert department_index("HR", ["Engineering", "HR"]) == 1


def test_edit_form_key_uses_employee_id_and_revision():
    assert edit_form_key(1001, 3) == "inline_edit_form_1001_3"


def test_directory_display_frame_columns():
    df = pd.DataFrame(
        [
            {
                "employee_id": 1,
                "name": "A",
                "department": "Sales",
                "salary": 1,
                "status": "Active",
                "version": 1,
                "created_at": "x",
            }
        ]
    )
    display = df[[c for c in DIRECTORY_COLUMNS if c in df.columns]]
    assert list(display.columns) == list(DIRECTORY_COLUMNS)
    assert "created_at" not in display.columns


def test_reclick_same_employee_keeps_editor():
    state = _blank_ui_state()
    session = open_edit_session(_record(employee_id=1001, version=1))
    open_inline_editor(state, session)
    rev = state["edit_form_revision"]
    open_inline_editor(state, session)
    assert state["edit_form_revision"] == rev
    assert state["active_edit_employee_id"] == 1001


def test_queue_update_sets_submission_state_and_locks_controls():
    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(_record(employee_id=1001, version=2)))
    assert queue_inline_update(
        state,
        employee_id=1001,
        name="Submitted Name",
        department="Sales",
        salary=99000,
        status="Inactive",
    )
    assert state["update_in_progress"] is True
    assert editor_controls_locked(state) is True
    assert state["pending_update"]["name"] == "Submitted Name"
    assert state["pending_update"]["salary"] == 99000
    assert should_execute_pending_update(state, 1001) is True
    assert should_execute_pending_update(state, 1002) is False
    # Duplicate queue rejected
    assert queue_inline_update(
        state,
        employee_id=1001,
        name="Again",
        department="Sales",
        salary=1,
        status="Active",
    ) is False


def test_locked_controls_block_switch_and_cancel():
    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(_record(employee_id=1001)))
    queue_inline_update(
        state,
        employee_id=1001,
        name="X",
        department="HR",
        salary=1,
        status="Active",
    )
    assert can_open_or_switch_editor(state) is False
    assert (
        open_inline_editor(
            state, open_edit_session(_record(employee_id=1002, name="Other"))
        )
        is False
    )
    assert state["active_edit_employee_id"] == 1001
    assert cancel_inline_editor(state) is False
    assert state["update_in_progress"] is True
    assert state["active_edit_employee_id"] == 1001


def test_failure_recovery_unlocks_and_preserves_draft():
    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(_record(employee_id=1001, version=1)))
    queue_inline_update(
        state,
        employee_id=1001,
        name="Kept Value",
        department="Finance",
        salary=55555,
        status="On Leave",
    )
    apply_update_failure(state, error_message="Update failed: boom")
    assert state["update_in_progress"] is False
    assert editor_controls_locked(state) is False
    assert state["pending_update"] is None
    assert state["edit_draft"]["name"] == "Kept Value"
    assert state["edit_draft"]["salary"] == 55555
    assert state["active_edit_employee_id"] == 1001
    assert state["edit_error"] == "Update failed: boom"
    display = form_display_values(
        state, EditSession.from_dict(state["edit_session"])
    )
    assert display["name"] == "Kept Value"
    assert display["department"] == "Finance"


def test_success_closes_editor_and_clears_submission_state(tmp_path):
    db = tmp_path / "submit_ok.db"
    repo = SqliteEmployeeRepository(str(db))
    service = EmployeeService(repo)
    before = service.get_employee(1001).value
    assert before is not None

    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(before))
    queue_inline_update(
        state,
        employee_id=before.employee_id,
        name="Closed After Success",
        department=before.department,
        salary=before.salary,
        status=before.status,
    )
    assert editor_controls_locked(state)

    kwargs = build_update_kwargs(
        EditSession.from_dict(state["edit_session"]),
        **{
            k: state["pending_update"][k]
            for k in ("name", "department", "salary", "status")
        },
    )
    timed = service.update_employee(**kwargs)
    apply_update_success(
        state,
        employee_id=timed.value.employee_id,
        version=timed.value.version,
        duration_seconds=0.5,
    )
    assert state["active_edit_employee_id"] is None
    assert state["update_in_progress"] is False
    assert state["pending_update"] is None
    assert state["edit_draft"] is None
    assert state["row_success"]["employee_id"] == 1001
    assert "Closed After Success" not in (state.get("edit_session") or {})


def test_occ_conflict_reenables_form_with_reload(tmp_path):
    state = _blank_ui_state()
    open_inline_editor(state, open_edit_session(_record(employee_id=1001, version=1)))
    queue_inline_update(
        state,
        employee_id=1001,
        name="Conflict Attempt",
        department="Sales",
        salary=1,
        status="Active",
    )
    apply_update_failure(
        state,
        error_message=conflict_reload_message(2),
        conflict_actual_version=2,
        is_conflict=True,
    )
    assert editor_controls_locked(state) is False
    assert state["edit_conflict"]["actual_version"] == 2
    assert state["edit_draft"]["name"] == "Conflict Attempt"
    assert can_open_or_switch_editor(state) is True


def test_sql_directory_does_not_overwrite_newer_confirmed_record():
    sql = pd.DataFrame(
        [
            {
                "employee_id": 9,
                "name": "Stale",
                "department": "Sales",
                "salary": 1,
                "status": "Active",
                "version": 1,
            }
        ]
    )
    confirmed = {
        9: {
            "employee_id": 9,
            "name": "Confirmed",
            "department": "Engineering",
            "salary": 50,
            "status": "Active",
            "version": 2,
        }
    }
    shown = apply_confirmed_overlay(sql, confirmed)
    row = shown.iloc[0]
    assert row["name"] == "Confirmed"
    assert int(row["version"]) == 2
    assert int(row["salary"]) == 50
    assert row["department"] == "Engineering"
    # SQL frame itself is unchanged.
    assert sql.iloc[0]["name"] == "Stale"


def test_create_overlay_appends_until_sql_returns_the_row():
    sql = pd.DataFrame(
        columns=["employee_id", "name", "department", "salary", "status", "version"]
    )
    state: dict = {}
    remember_confirmed_record(state, _record(employee_id=42, name="New", version=1))
    shown = sync_directory_with_confirmed(state, sql)
    assert list(shown["employee_id"].astype(int)) == [42]
    assert int(shown.iloc[0]["version"]) == 1
    assert 42 in state["confirmed_records"]

    caught_up = pd.DataFrame(
        [
            {
                "employee_id": 42,
                "name": "New",
                "department": "Sales",
                "salary": 10,
                "status": "Active",
                "version": 1,
            }
        ]
    )
    shown = sync_directory_with_confirmed(state, caught_up)
    assert state["confirmed_records"] == {}
    assert shown.iloc[0]["name"] == "New"
    assert int(shown.iloc[0]["version"]) == 1


def test_update_overlay_drops_once_sql_reaches_confirmed_version():
    state: dict = {}
    remember_confirmed_record(
        state, _record(employee_id=7, name="Edited", version=3, salary=80)
    )
    stale = pd.DataFrame(
        [
            {
                "employee_id": 7,
                "name": "Old",
                "department": "Sales",
                "salary": 10,
                "status": "Active",
                "version": 2,
            }
        ]
    )
    shown = sync_directory_with_confirmed(state, stale)
    assert shown.iloc[0]["name"] == "Edited"
    assert int(shown.iloc[0]["version"]) == 3
    assert 7 in state["confirmed_records"]

    current = stale.copy()
    current.loc[0, "name"] = "Edited"
    current.loc[0, "version"] = 3
    current.loc[0, "salary"] = 80
    shown = sync_directory_with_confirmed(state, current)
    assert state["confirmed_records"] == {}
    assert shown.iloc[0]["name"] == "Edited"
    assert prune_confirmed_records({}, current) == {}


def test_success_copy_and_overlay_omit_committed_version():
    later = _record(employee_id=9, version=5, name="Later").model_copy(
        update={"committed_version": 2}
    )
    assert write_success_message(later, verb="Updated") == (
        "Updated employee 9 as version 2. Current version is 5."
    )
    assert write_success_message(
        later.model_copy(update={"committed_version": None}), verb="Created"
    ) == "Created employee 9 (version 5)."
    state: dict = {}
    remember_confirmed_record(state, later)
    stored = state["confirmed_records"][9]
    assert "committed_version" not in stored
    assert stored["version"] == 5
    apply_update_success(
        state,
        employee_id=9,
        version=5,
        duration_seconds=1.0,
        committed_version=2,
    )
    assert "saved v2; current v5" in state["row_success"]["message"]
