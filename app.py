"""Streamlit UI for employee CRUD with pluggable LOCAL / FABRIC backends."""

from __future__ import annotations

import logging

import streamlit as st
from pydantic import ValidationError

from config.settings import DataBackend, clear_settings_cache, get_settings
from services.auth import AuthError, TokenAudience, get_authenticator, reset_authenticator
from services.employee_directory_ui import (
    DIRECTORY_COL_WEIGHTS,
    DIRECTORY_HEADERS,
    EditSession,
    apply_reload_latest,
    apply_update_failure,
    apply_update_success,
    build_update_kwargs,
    cancel_inline_editor,
    clear_editor,
    conflict_reload_message,
    edit_form_key,
    edit_widget_key,
    editor_controls_locked,
    form_display_values,
    get_pending_update,
    is_editor_open_for,
    open_edit_session_from_row,
    open_inline_editor,
    queue_inline_update,
    should_execute_pending_update,
)
from services.employee_models import ALLOWED_DEPARTMENTS, EmployeeStatus
from services.employee_service import EmployeeService
from services.logging_config import configure_logging
from services.repositories import (
    BackendConfigurationError,
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
    RepositoryError,
    WriteStateUnknownError,
    create_employee_repository,
)

clear_settings_cache()
try:
    settings = get_settings()
except ValidationError as exc:
    st.set_page_config(page_title="Employees POC", layout="wide")
    st.error(f"Invalid configuration: {exc}")
    st.stop()

configure_logging(settings.log_level)
logger = logging.getLogger(__name__)

st.set_page_config(
    page_title="Employees POC",
    page_icon=None,
    layout="wide",
)

DEPARTMENT_OPTIONS = sorted(ALLOWED_DEPARTMENTS)
STATUS_OPTIONS = [s.value for s in EmployeeStatus]


def _init_session() -> None:
    if "auth_ready" not in st.session_state:
        st.session_state.auth_ready = settings.data_backend == DataBackend.LOCAL
    if "last_job_id" not in st.session_state:
        st.session_state.last_job_id = None
    if "last_idempotency_key" not in st.session_state:
        st.session_state.last_idempotency_key = None
    if "pending_create_employee_id" not in st.session_state:
        st.session_state.pending_create_employee_id = None
    if "employees_df" not in st.session_state:
        st.session_state.employees_df = None
    if "last_duration" not in st.session_state:
        st.session_state.last_duration = None
    if "service_error" not in st.session_state:
        st.session_state.service_error = None
    if "show_create" not in st.session_state:
        st.session_state.show_create = False
    # Inline accordion editor (single active row)
    if "active_edit_employee_id" not in st.session_state:
        st.session_state.active_edit_employee_id = None
    if "edit_session" not in st.session_state:
        st.session_state.edit_session = None
    if "edit_form_revision" not in st.session_state:
        st.session_state.edit_form_revision = 0
    if "edit_error" not in st.session_state:
        st.session_state.edit_error = None
    if "edit_conflict" not in st.session_state:
        st.session_state.edit_conflict = None
    if "update_in_progress" not in st.session_state:
        st.session_state.update_in_progress = False
    if "pending_update" not in st.session_state:
        st.session_state.pending_update = None
    if "edit_draft" not in st.session_state:
        st.session_state.edit_draft = None
    if "row_success" not in st.session_state:
        st.session_state.row_success = None


@st.cache_resource
def _build_service() -> EmployeeService:
    repo = create_employee_repository(settings)
    return EmployeeService(repo)


def _get_service() -> EmployeeService | None:
    try:
        return _build_service()
    except BackendConfigurationError as exc:
        st.session_state.service_error = str(exc)
        return None
    except Exception as exc:  # noqa: BLE001
        st.session_state.service_error = str(exc)
        return None


def _requires_auth() -> bool:
    return settings.data_backend == DataBackend.FABRIC


def render_backend_sidebar(service: EmployeeService | None) -> None:
    st.sidebar.header("Backend")
    backend_label = settings.data_backend.value.upper()
    st.sidebar.markdown(f"**Backend:** `{backend_label}`")

    if service is None:
        st.sidebar.error(st.session_state.service_error or "Backend unavailable")
        st.sidebar.caption("Fabric failures do not fall back to SQLite.")
        return

    st.sidebar.caption(f"Repository: `{service.backend_name}`")
    status = service.check_connection()
    if status.connected:
        st.sidebar.success("Connection: OK")
    else:
        st.sidebar.warning(f"Connection: {status.message}")

    if st.session_state.last_duration is not None:
        st.sidebar.caption(
            f"Last operation: {st.session_state.last_duration:.2f}s"
        )
    if st.session_state.last_job_id:
        st.sidebar.caption(f"Last job: `{st.session_state.last_job_id}`")
    if st.session_state.last_idempotency_key:
        st.sidebar.caption(
            f"Last idempotency key: `{st.session_state.last_idempotency_key}`"
        )


def render_auth_sidebar() -> None:
    if not _requires_auth():
        st.sidebar.header("Authentication")
        st.sidebar.info("LOCAL backend — Entra sign-in not required")
        return

    st.sidebar.header("Authentication")
    st.sidebar.caption(
        f"Mode: `{settings.auth_mode.value}` · "
        f"Tenant: `{'set' if settings.azure_tenant_id else 'missing'}`"
    )

    col_a, col_b = st.sidebar.columns(2)
    with col_a:
        if st.button("Sign in", use_container_width=True):
            try:
                auth = get_authenticator(settings)
                sql_info = auth.get_token_info(TokenAudience.FABRIC_SQL)
                api_info = auth.get_token_info(TokenAudience.FABRIC_API)
                st.session_state.auth_ready = True
                st.sidebar.success(
                    f"Signed in. SQL expires_on={sql_info.expires_on}; "
                    f"API expires_on={api_info.expires_on}"
                )
            except AuthError as exc:
                st.session_state.auth_ready = False
                st.sidebar.error(f"Sign-in failed: {exc}")
            except Exception as exc:  # noqa: BLE001
                st.session_state.auth_ready = False
                st.sidebar.error(f"Sign-in failed: {exc}")

    with col_b:
        if st.button("Sign out", use_container_width=True):
            reset_authenticator()
            st.session_state.auth_ready = False
            st.session_state.employees_df = None
            clear_editor(st.session_state)  # force-close even if update was in flight
            st.sidebar.info("Credential cache cleared")

    if st.session_state.auth_ready:
        st.sidebar.success("Session authenticated")
    else:
        st.sidebar.warning("Not authenticated")


def _ensure_ready() -> bool:
    if _requires_auth() and not st.session_state.auth_ready:
        st.warning("Sign in first (Fabric backend).")
        return False
    return True


def _refresh_directory(
    service: EmployeeService,
    *,
    search: str | None = None,
    department: str | None = None,
) -> bool:
    """Load directory into session state. Returns True on success."""
    try:
        timed = service.list_employees_dataframe(
            search=search or None,
            department=department,
        )
        st.session_state.employees_df = timed.value
        st.session_state.last_duration = timed.duration_seconds
        return True
    except (RepositoryError, AuthError, ValueError) as exc:
        st.error(f"Directory refresh failed: {exc}")
        return False


def _current_filters() -> tuple[str | None, str | None]:
    search = st.session_state.get("dir_search") or ""
    department = st.session_state.get("dir_department") or "All"
    return (search or None, None if department == "All" else department)


def _render_directory_header() -> None:
    cols = st.columns(DIRECTORY_COL_WEIGHTS)
    for col, label in zip(cols, DIRECTORY_HEADERS):
        col.markdown(f"**{label}**")
    st.divider()


def _seed_edit_widget_values(
    emp_id: int,
    revision: int,
    values: dict,
    *,
    force: bool = False,
) -> None:
    """Set widget keys BEFORE widgets are instantiated (Streamlit rule).

    When ``force`` is False, only fill missing keys so user typing is kept.
    When ``force`` is True (pending submit / reload seed), overwrite keys
    before the widgets are created on this run.
    """
    mapping = {
        edit_widget_key("name", emp_id, revision): values["name"],
        edit_widget_key("department", emp_id, revision): values["department"],
        edit_widget_key("salary", emp_id, revision): int(values["salary"]),
        edit_widget_key("status", emp_id, revision): values["status"],
    }
    for key, value in mapping.items():
        if force or key not in st.session_state:
            st.session_state[key] = value


def _render_inline_editor(service: EmployeeService, emp_id: int) -> None:
    raw = st.session_state.edit_session
    if raw is None or int(raw.get("employee_id", -1)) != emp_id:
        return

    session = EditSession.from_dict(raw)
    revision = int(st.session_state.edit_form_revision or 0)
    busy = editor_controls_locked(st.session_state)
    display = form_display_values(st.session_state, session)
    # Must run before any widget with these keys; never assign after instantiate.
    _seed_edit_widget_values(
        emp_id,
        revision,
        display,
        force=bool(busy and get_pending_update(st.session_state)),
    )

    with st.container(border=True):
        st.caption(
            "Inline edit — version captured at open (OCC expected_version). "
            "Not refreshed before submit."
        )
        if busy:
            st.info("Updating employee...")

        r1, r2 = st.columns(2)
        with r1:
            st.text_input(
                "Employee ID",
                value=str(session.employee_id),
                disabled=True,
                key=edit_widget_key("id_ro", emp_id, revision),
            )
        with r2:
            st.text_input(
                "Version (read-only)",
                value=str(session.expected_version),
                disabled=True,
                key=edit_widget_key("ver_ro", emp_id, revision),
                help="Captured at edit open; used as expected_version on Update.",
            )

        form_key = edit_form_key(emp_id, revision)
        with st.form(form_key, clear_on_submit=False):
            # Values come from session_state keys seeded above (no value=/index=).
            name = st.text_input(
                "Name",
                key=edit_widget_key("name", emp_id, revision),
                disabled=busy,
            )
            department = st.selectbox(
                "Department",
                options=DEPARTMENT_OPTIONS,
                key=edit_widget_key("department", emp_id, revision),
                disabled=busy,
            )
            salary = st.number_input(
                "Salary",
                min_value=0,
                step=1000,
                key=edit_widget_key("salary", emp_id, revision),
                disabled=busy,
            )
            status = st.selectbox(
                "Status",
                options=STATUS_OPTIONS,
                key=edit_widget_key("status", emp_id, revision),
                disabled=busy,
            )
            col_u, col_c = st.columns(2)
            with col_u:
                submitted = st.form_submit_button(
                    "Update",
                    type="primary",
                    use_container_width=True,
                    disabled=busy,
                )
            with col_c:
                cancelled = st.form_submit_button(
                    "Cancel",
                    use_container_width=True,
                    disabled=busy,
                )

        if cancelled and not busy:
            if cancel_inline_editor(st.session_state):
                st.rerun()

        if submitted and not busy:
            # Phase 1: lock immediately, then rerun so disabled UI paints first
            if not _ensure_ready():
                return
            if queue_inline_update(
                st.session_state,
                employee_id=session.employee_id,
                name=str(name),
                department=str(department),
                salary=int(salary),
                status=str(status),
            ):
                # Do not write widget keys here — widgets already exist this run.
                # pending_update + next-run pre-widget seed preserve values.
                st.rerun()
            else:
                st.warning("Update already in progress.")

        # Phase 2: after rerun, controls are locked; run the repository call
        if should_execute_pending_update(st.session_state, emp_id):
            _execute_pending_update(service, session)

        # Errors / OCC reload stay inside this expanded block (unlocked)
        if (
            st.session_state.edit_error
            and is_editor_open_for(st.session_state, emp_id)
            and not busy
        ):
            st.error(st.session_state.edit_error)

        conflict = st.session_state.edit_conflict
        if (
            conflict
            and int(conflict.get("employee_id", -1)) == emp_id
            and is_editor_open_for(st.session_state, emp_id)
            and not editor_controls_locked(st.session_state)
        ):
            if st.button(
                "Reload Latest",
                key=f"reload_latest_{emp_id}",
                use_container_width=False,
            ):
                _handle_reload_latest(service, emp_id)


def _execute_pending_update(
    service: EmployeeService,
    session: EditSession,
) -> None:
    pending = get_pending_update(st.session_state)
    if not pending:
        return

    kwargs = build_update_kwargs(
        session,
        name=str(pending["name"]),
        department=str(pending["department"]),
        salary=int(pending["salary"]),
        status=str(pending["status"]),
    )
    try:
        with st.spinner("Updating employee..."):
            timed = service.update_employee(**kwargs)
        st.session_state.last_duration = timed.duration_seconds
        apply_update_success(
            st.session_state,
            employee_id=timed.value.employee_id,
            version=timed.value.version,
            duration_seconds=timed.duration_seconds,
        )
        search, dept = _current_filters()
        _refresh_directory(service, search=search, department=dept)
        st.rerun()
    except ConcurrencyConflictError as exc:
        apply_update_failure(
            st.session_state,
            error_message=conflict_reload_message(exc.actual_version),
            conflict_actual_version=exc.actual_version,
            is_conflict=True,
        )
        search, dept = _current_filters()
        _refresh_directory(service, search=search, department=dept)
        st.rerun()
    except EmployeeNotFoundError as exc:
        apply_update_failure(st.session_state, error_message=str(exc))
        st.rerun()
    except WriteStateUnknownError as exc:
        st.session_state.last_job_id = exc.job_id
        apply_update_failure(
            st.session_state,
            error_message=(
                f"Update pending verification / UNKNOWN (job_id={exc.job_id}). "
                "Re-check before retrying."
            ),
        )
        st.rerun()
    except (RepositoryError, AuthError, ValueError) as exc:
        apply_update_failure(
            st.session_state,
            error_message=f"Update failed: {exc}",
        )
        st.rerun()


def _handle_reload_latest(service: EmployeeService, emp_id: int) -> None:
    if editor_controls_locked(st.session_state):
        return
    if not _ensure_ready():
        return
    try:
        timed = service.get_employee(emp_id)
        record = timed.value
        if record is None:
            apply_update_failure(
                st.session_state,
                error_message=f"Employee {emp_id} no longer exists.",
            )
            cancel_inline_editor(st.session_state)
        else:
            apply_reload_latest(st.session_state, record)
        search, dept = _current_filters()
        _refresh_directory(service, search=search, department=dept)
        st.rerun()
    except (RepositoryError, AuthError, ValueError) as exc:
        apply_update_failure(
            st.session_state,
            error_message=f"Reload failed: {exc}",
        )


def render_employee_directory(service: EmployeeService) -> None:
    st.header("Employee Directory")

    col_search, col_dept, col_actions = st.columns([3, 2, 2])
    with col_search:
        search = st.text_input("Search (name or employee id)", value="", key="dir_search")
    with col_dept:
        department = st.selectbox(
            "Department filter",
            options=["All", *DEPARTMENT_OPTIONS],
            index=0,
            key="dir_department",
        )
    with col_actions:
        st.write("")
        b1, b2 = st.columns(2)
        with b1:
            refresh_clicked = st.button("Refresh", type="primary", use_container_width=True)
        with b2:
            create_clicked = st.button("Add Employee", use_container_width=True)

    if create_clicked:
        if editor_controls_locked(st.session_state):
            st.warning("Wait for the in-progress update to finish.")
        else:
            st.session_state.show_create = True
            cancel_inline_editor(st.session_state)
            st.rerun()

    if refresh_clicked:
        if editor_controls_locked(st.session_state):
            st.warning("Wait for the in-progress update to finish.")
        elif _ensure_ready():
            dept = None if department == "All" else department
            _refresh_directory(service, search=search or None, department=dept)

    df = st.session_state.employees_df
    if df is None:
        st.caption("Click **Refresh** to load the employee directory.")
        return

    st.caption(f"{len(df)} employee(s)")
    if st.session_state.last_duration is not None:
        st.caption(f"Last load: {st.session_state.last_duration:.2f}s")

    if len(df) == 0:
        st.info("No employees match the current filters.")
        return

    _render_directory_header()

    for _, row in df.iterrows():
        emp_id = int(row["employee_id"])
        cols = st.columns(DIRECTORY_COL_WEIGHTS)
        cols[0].write(str(emp_id))
        cols[1].write(str(row["name"]))
        cols[2].write(str(row["department"]))
        cols[3].write(f"{int(row['salary']):,}")
        cols[4].write(str(row["status"]))
        cols[5].write(str(int(row["version"])))
        with cols[6]:
            edit_locked = editor_controls_locked(st.session_state)
            if st.button(
                "Edit",
                key=f"edit_row_{emp_id}",
                use_container_width=True,
                disabled=edit_locked,
            ):
                if _ensure_ready() and open_inline_editor(
                    st.session_state, open_edit_session_from_row(row)
                ):
                    st.rerun()
                elif editor_controls_locked(st.session_state):
                    st.warning("Wait for the in-progress update to finish.")

        # Success message only near the updated row (not duplicated elsewhere)
        row_success = st.session_state.row_success
        if (
            row_success
            and int(row_success.get("employee_id", -1)) == emp_id
        ):
            st.success(row_success["message"])

        if is_editor_open_for(st.session_state, emp_id):
            _render_inline_editor(service, emp_id)

        st.divider()


def render_create_employee(service: EmployeeService) -> None:
    if not st.session_state.show_create:
        return

    st.divider()
    st.header("Add Employee")
    if settings.data_backend == DataBackend.FABRIC:
        st.caption(
            "Fabric writes use Notebook REST (Delta INSERT/MERGE). "
            "SQL analytics endpoint is read-only."
        )
    else:
        st.caption("LOCAL writes persist to SQLite.")

    if st.button("Close create form"):
        st.session_state.show_create = False
        st.rerun()

    with st.form("create_employee_form"):
        employee_id = st.number_input("Employee ID", min_value=1, step=1, value=2001)
        name = st.text_input("Name")
        department = st.selectbox("Department", options=DEPARTMENT_OPTIONS)
        salary = st.number_input("Salary", min_value=0, step=1000, value=100000)
        status = st.selectbox("Status", options=STATUS_OPTIONS)
        submitted = st.form_submit_button("Create", type="primary")

    if not submitted:
        pass
    elif st.session_state.pending_create_employee_id:
        st.error(
            "A create job is still unresolved (UNKNOWN). "
            "Use **Reconcile pending create job** below — do not submit another create."
        )
    elif not _ensure_ready():
        pass
    else:
        _submit_create(service, int(employee_id), name, department, int(salary), status)

    if (
        settings.data_backend == DataBackend.FABRIC
        and st.session_state.last_job_id
        and st.session_state.pending_create_employee_id
    ):
        st.info(
            f"Pending create: employee_id={st.session_state.pending_create_employee_id}, "
            f"job_id=`{st.session_state.last_job_id}`"
        )
        if st.button("Reconcile pending create job"):
            try:
                timed = service.reconcile_create(
                    job_id=st.session_state.last_job_id,
                    employee_id=int(st.session_state.pending_create_employee_id),
                    idempotency_key=st.session_state.last_idempotency_key,
                )
                st.session_state.pending_create_employee_id = None
                st.session_state.last_duration = timed.duration_seconds
                st.success(
                    f"Reconciled employee_id={timed.value.employee_id} "
                    f"v{timed.value.version}"
                )
                _refresh_directory(service)
            except WriteStateUnknownError as exc:
                st.warning(f"Still UNKNOWN: {exc}")
            except DuplicateEmployeeError as exc:
                st.error(str(exc))
            except (RepositoryError, AuthError, ValueError) as exc:
                st.error(f"Reconcile failed: {exc}")


def _submit_create(
    service: EmployeeService,
    employee_id: int,
    name: str,
    department: str,
    salary: int,
    status: str,
) -> None:
    try:
        with st.spinner("Creating employee..."):
            timed = service.create_employee(
                employee_id=employee_id,
                name=name,
                department=department,
                salary=salary,
                status=status,
            )
        st.session_state.last_duration = timed.duration_seconds
        st.session_state.last_idempotency_key = timed.idempotency_key
        st.session_state.last_job_id = timed.job_id
        st.session_state.show_create = False
        st.success(
            f"Created employee_id={timed.value.employee_id} "
            f"v{timed.value.version} ({timed.duration_seconds:.2f}s)"
        )
        _refresh_directory(service)
    except WriteStateUnknownError as exc:
        st.session_state.last_job_id = exc.job_id
        st.session_state.last_idempotency_key = exc.idempotency_key
        st.session_state.pending_create_employee_id = exc.employee_id or int(employee_id)
        st.warning(
            f"Create pending verification / UNKNOWN (job_id={exc.job_id}). "
            "Do not resubmit — use Reconcile below."
        )
    except DuplicateEmployeeError as exc:
        st.error(str(exc))
    except (RepositoryError, AuthError, ValueError) as exc:
        st.error(f"Create failed: {exc}")


def main() -> None:
    _init_session()
    st.title("Employees POC")
    st.caption("Streamlit ↔ EmployeeService ↔ LOCAL SQLite | FABRIC Lakehouse")

    service = _get_service()
    render_backend_sidebar(service)
    render_auth_sidebar()

    if service is None:
        st.error(
            st.session_state.service_error
            or "Backend could not be initialized."
        )
        st.info(
            "Set `DATA_BACKEND=local` for SQLite, or configure Fabric variables "
            "for `DATA_BACKEND=fabric`. Failures never fall back silently."
        )
        return

    render_employee_directory(service)
    render_create_employee(service)


if __name__ == "__main__":
    main()
