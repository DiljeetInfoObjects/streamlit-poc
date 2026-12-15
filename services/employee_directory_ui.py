"""Pure helpers for Employee Directory / inline accordion edit UI."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Mapping, MutableMapping, Optional

import pandas as pd

from services.employee_models import EmployeeRecord, EmployeeStatus


DIRECTORY_COLUMNS = (
    "employee_id",
    "name",
    "department",
    "salary",
    "status",
    "version",
)

DIRECTORY_HEADERS = (
    "Employee ID",
    "Name",
    "Department",
    "Salary",
    "Status",
    "Version",
    "Action",
)

# Relative widths for st.columns header + rows (Action last)
DIRECTORY_COL_WEIGHTS = (1.1, 2.2, 1.6, 1.2, 1.2, 0.9, 0.9)


@dataclass(frozen=True)
class EditSession:
    """Captured employee snapshot for OCC-safe editing."""

    employee_id: int
    expected_version: int
    name: str
    department: str
    salary: int
    status: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "EditSession":
        return cls(
            employee_id=int(data["employee_id"]),
            expected_version=int(data["expected_version"]),
            name=str(data["name"]),
            department=str(data["department"]),
            salary=int(data["salary"]),
            status=str(data["status"]),
        )


def open_edit_session(record: EmployeeRecord) -> EditSession:
    """Start edit mode: capture current version as expected_version (OCC)."""
    return EditSession(
        employee_id=record.employee_id,
        expected_version=record.version,
        name=record.name,
        department=record.department,
        salary=record.salary,
        status=record.status,
    )


def open_edit_session_from_row(row: Mapping[str, Any]) -> EditSession:
    """Build edit session from a directory dataframe row."""
    return EditSession(
        employee_id=int(row["employee_id"]),
        expected_version=int(row["version"]),
        name=str(row["name"]),
        department=str(row["department"]),
        salary=int(row["salary"]),
        status=str(row["status"]),
    )


def build_update_kwargs(
    session: EditSession,
    *,
    name: str,
    department: str,
    salary: int,
    status: str,
) -> dict[str, Any]:
    """Build EmployeeService.update_employee kwargs from the edit form.

    Uses the version captured when edit mode opened — never refreshes version
    immediately before submit. Sends all editable fields (prepopulated form).
    """
    return {
        "employee_id": session.employee_id,
        "expected_version": session.expected_version,
        "name": name.strip(),
        "department": department,
        "salary": int(salary),
        "status": status,
    }


def write_success_message(record: EmployeeRecord, *, verb: str) -> str:
    """Success text. Names our committed version when a later version is current."""
    if (
        record.committed_version is not None
        and int(record.committed_version) != int(record.version)
    ):
        return (
            f"{verb} employee {record.employee_id} as version {record.committed_version}. "
            f"Current version is {record.version}."
        )
    return f"{verb} employee {record.employee_id} (version {record.version})."


def conflict_reload_message(actual_version: Optional[int] = None) -> str:
    base = (
        "This record changed since you started editing "
        "(optimistic concurrency conflict)."
    )
    if actual_version is not None:
        return f"{base} Latest version is {actual_version}. Reload to continue."
    return f"{base} Reload the latest record to continue."


def status_index(status: str, options: list[str]) -> int:
    try:
        return options.index(status)
    except ValueError:
        return 0


def department_index(department: str, options: list[str]) -> int:
    try:
        return options.index(department)
    except ValueError:
        return 0


def is_valid_status(status: str) -> bool:
    return status in {s.value for s in EmployeeStatus}


def edit_form_key(employee_id: int, revision: int) -> str:
    """Stable form key; revision bumps reset widget values after switch/reload."""
    return f"inline_edit_form_{int(employee_id)}_{int(revision)}"


def edit_widget_key(field: str, employee_id: int, revision: int) -> str:
    return f"inline_edit_{field}_{int(employee_id)}_{int(revision)}"


# ---------------------------------------------------------------------------
# Accordion editor session-state transitions (pure; no Streamlit dependency)
# ---------------------------------------------------------------------------


def clear_editor(state: MutableMapping[str, Any]) -> MutableMapping[str, Any]:
    """Close the active inline editor and discard unsaved changes."""
    state["active_edit_employee_id"] = None
    state["edit_session"] = None
    state["edit_error"] = None
    state["edit_conflict"] = None
    state["update_in_progress"] = False
    state["pending_update"] = None
    state["edit_draft"] = None
    return state


def editor_controls_locked(state: Mapping[str, Any]) -> bool:
    """True while a queued/running update owns the inline editor."""
    return bool(state.get("update_in_progress"))


def can_open_or_switch_editor(state: Mapping[str, Any]) -> bool:
    """Block opening/switching editors during an in-flight update."""
    return not editor_controls_locked(state)


def open_inline_editor(
    state: MutableMapping[str, Any],
    session: EditSession,
) -> bool:
    """Open (or switch to) one employee editor; discard previous unsaved edits.

    Returns False if an update is in progress (caller must not switch rows).
    """
    if not can_open_or_switch_editor(state):
        return False

    previous = state.get("active_edit_employee_id")
    switching = previous is not None and int(previous) != session.employee_id
    revision = int(state.get("edit_form_revision") or 0)
    if switching or previous is None or state.get("edit_session") is None:
        revision += 1
    elif state.get("edit_session"):
        # Re-clicking same employee: keep open (no revision bump)
        current = EditSession.from_dict(state["edit_session"])
        if current.employee_id == session.employee_id:
            return True

    state["active_edit_employee_id"] = session.employee_id
    state["edit_session"] = session.to_dict()
    state["edit_form_revision"] = revision
    state["edit_error"] = None
    state["edit_conflict"] = None
    state["update_in_progress"] = False
    state["pending_update"] = None
    state["edit_draft"] = None
    state["row_success"] = None
    state["show_create"] = False
    return True


def cancel_inline_editor(state: MutableMapping[str, Any]) -> bool:
    """Close editor unless an update is in progress. Returns False if locked."""
    if editor_controls_locked(state):
        return False
    clear_editor(state)
    return True


def begin_update(state: MutableMapping[str, Any]) -> bool:
    """Mark update in progress. Returns False if a submit is already running."""
    if state.get("update_in_progress"):
        return False
    state["update_in_progress"] = True
    return True


def end_update(state: MutableMapping[str, Any]) -> MutableMapping[str, Any]:
    state["update_in_progress"] = False
    return state


def queue_inline_update(
    state: MutableMapping[str, Any],
    *,
    employee_id: int,
    name: str,
    department: str,
    salary: int,
    status: str,
) -> bool:
    """Phase 1 of submit: lock controls and stash submitted values for Phase 2.

    Caller should ``st.rerun()`` after a successful queue so the UI paints the
    disabled/loading state before the long-running repository call starts.
    """
    if not begin_update(state):
        return False
    state["pending_update"] = {
        "employee_id": int(employee_id),
        "name": str(name).strip(),
        "department": department,
        "salary": int(salary),
        "status": status,
    }
    # Clear prior errors while submitting; keep edit_session OCC snapshot.
    state["edit_error"] = None
    state["edit_conflict"] = None
    return True


def get_pending_update(state: Mapping[str, Any]) -> Optional[dict[str, Any]]:
    pending = state.get("pending_update")
    if not pending:
        return None
    return dict(pending)


def form_display_values(
    state: Mapping[str, Any],
    session: EditSession,
) -> dict[str, Any]:
    """Values shown in the inline form (pending submit or post-failure draft)."""
    draft = get_pending_update(state) or state.get("edit_draft")
    if draft and int(draft.get("employee_id", -1)) == session.employee_id:
        return {
            "name": str(draft["name"]),
            "department": str(draft["department"]),
            "salary": int(draft["salary"]),
            "status": str(draft["status"]),
        }
    return {
        "name": session.name,
        "department": session.department,
        "salary": int(session.salary),
        "status": session.status,
    }


def apply_update_success(
    state: MutableMapping[str, Any],
    *,
    employee_id: int,
    version: int,
    duration_seconds: float,
    committed_version: Optional[int] = None,
) -> MutableMapping[str, Any]:
    """Close editor after success; attach a single row-local success message."""
    clear_editor(state)
    if committed_version is not None and int(committed_version) != int(version):
        detail = f"saved v{committed_version}; current v{version}"
    else:
        detail = f"v{version}"
    state["row_success"] = {
        "employee_id": int(employee_id),
        "message": (
            f"Updated employee_id={employee_id} "
            f"{detail} ({duration_seconds:.2f}s)"
        ),
    }
    return state


def apply_update_failure(
    state: MutableMapping[str, Any],
    *,
    error_message: str,
    conflict_actual_version: Optional[int] = None,
    is_conflict: bool = False,
) -> MutableMapping[str, Any]:
    """Keep editor open; unlock controls; preserve pending values as draft."""
    pending = get_pending_update(state)
    # Preserve submitted field values across unlock without bumping revision
    # (widget keys keep values; pending_update also retained as edit_draft).
    if pending:
        state["edit_draft"] = pending
    state["update_in_progress"] = False
    state["pending_update"] = None
    state["edit_error"] = error_message
    if is_conflict:
        emp_id = state.get("active_edit_employee_id")
        session = state.get("edit_session") or {}
        state["edit_conflict"] = {
            "employee_id": emp_id,
            "expected_version": session.get("expected_version"),
            "actual_version": conflict_actual_version,
        }
    else:
        state["edit_conflict"] = None
    return state


def apply_reload_latest(
    state: MutableMapping[str, Any],
    record: EmployeeRecord,
) -> MutableMapping[str, Any]:
    """Reset editor fields + expected_version from the latest repository record."""
    session = open_edit_session(record)
    revision = int(state.get("edit_form_revision") or 0) + 1
    state["active_edit_employee_id"] = session.employee_id
    state["edit_session"] = session.to_dict()
    state["edit_form_revision"] = revision
    state["edit_error"] = None
    state["edit_conflict"] = None
    state["update_in_progress"] = False
    state["pending_update"] = None
    state["edit_draft"] = None
    return state


def is_editor_open_for(state: Mapping[str, Any], employee_id: int) -> bool:
    active = state.get("active_edit_employee_id")
    return active is not None and int(active) == int(employee_id)


def only_one_editor_open(state: Mapping[str, Any]) -> bool:
    """Invariant: at most one active_edit_employee_id."""
    active = state.get("active_edit_employee_id")
    session = state.get("edit_session")
    if active is None:
        return session is None
    if session is None:
        return False
    return int(session["employee_id"]) == int(active)


def should_execute_pending_update(
    state: Mapping[str, Any],
    employee_id: int,
) -> bool:
    """Phase 2 guard: locked + pending payload for this employee."""
    if not editor_controls_locked(state):
        return False
    pending = get_pending_update(state)
    return bool(pending) and int(pending["employee_id"]) == int(employee_id)


# ---------------------------------------------------------------------------
# Confirmed Delta rows shown until the SQL directory catches up
# ---------------------------------------------------------------------------

_OVERLAY_FIELDS = (
    "employee_id",
    "name",
    "department",
    "salary",
    "status",
    "version",
    "created_at",
    "updated_at",
)


def confirmed_record_payload(record: EmployeeRecord) -> dict[str, Any]:
    """Session-storable snapshot of a Delta-verified employee."""
    return {
        "employee_id": int(record.employee_id),
        "name": record.name,
        "department": record.department,
        "salary": int(record.salary),
        "status": str(record.status),
        "version": int(record.version),
        "created_at": record.created_at,
        "updated_at": record.updated_at,
    }


def remember_confirmed_record(
    state: MutableMapping[str, Any],
    record: EmployeeRecord,
) -> None:
    """Keep a verified Delta row until SQL shows that version or newer."""
    confirmed = dict(state.get("confirmed_records") or {})
    confirmed[int(record.employee_id)] = confirmed_record_payload(record)
    state["confirmed_records"] = confirmed


def prune_confirmed_records(
    confirmed: Mapping[int, Mapping[str, Any]],
    sql_df: Optional[pd.DataFrame],
) -> dict[int, dict[str, Any]]:
    """Drop overlays SQL has already reflected."""
    if not confirmed:
        return {}
    sql_versions: dict[int, int] = {}
    if (
        sql_df is not None
        and not sql_df.empty
        and "employee_id" in sql_df.columns
        and "version" in sql_df.columns
    ):
        for _, row in sql_df.iterrows():
            sql_versions[int(row["employee_id"])] = int(row["version"])
    kept: dict[int, dict[str, Any]] = {}
    for emp_id, rec in confirmed.items():
        sql_version = sql_versions.get(int(emp_id))
        if sql_version is not None and sql_version >= int(rec["version"]):
            continue
        kept[int(emp_id)] = dict(rec)
    return kept


def apply_confirmed_overlay(
    sql_df: pd.DataFrame,
    confirmed: Mapping[int, Mapping[str, Any]],
) -> pd.DataFrame:
    """Show confirmed Delta fields over a staler SQL directory frame.

    A SQL row at the confirmed version or newer is left unchanged.
    A missing SQL row is appended so a new create stays visible.
    """
    if not confirmed:
        return sql_df
    out = sql_df.copy(deep=True)
    extras: list[Mapping[str, Any]] = []
    has_ids = not out.empty and "employee_id" in out.columns
    for emp_id, rec in confirmed.items():
        emp_id = int(emp_id)
        version = int(rec["version"])
        if not has_ids:
            extras.append(rec)
            continue
        mask = out["employee_id"].astype(int) == emp_id
        if not bool(mask.any()):
            extras.append(rec)
            continue
        sql_version = int(out.loc[mask, "version"].iloc[0])
        if sql_version >= version:
            continue
        for field in _OVERLAY_FIELDS:
            if field in out.columns and field in rec:
                out.loc[mask, field] = rec[field]
    if extras:
        extra_df = pd.DataFrame(list(extras))
        out = pd.concat([out, extra_df], ignore_index=True)
        if "employee_id" in out.columns:
            out = out.sort_values("employee_id").reset_index(drop=True)
    return out


def sync_directory_with_confirmed(
    state: MutableMapping[str, Any],
    sql_df: pd.DataFrame,
) -> pd.DataFrame:
    """Prune caught-up overlays and return the frame to display."""
    pruned = prune_confirmed_records(state.get("confirmed_records") or {}, sql_df)
    state["confirmed_records"] = pruned
    return apply_confirmed_overlay(sql_df, pruned)
