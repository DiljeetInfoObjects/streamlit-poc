"""Streamlit UI — Employee Hub (LOCAL / FABRIC backends)."""

from __future__ import annotations

import logging
import time
from typing import Optional

import pandas as pd
import streamlit as st
from pydantic import ValidationError

from config.settings import (
    AuthMode,
    DataBackend,
    FabricWriteMode,
    clear_settings_cache,
    get_settings,
)
from services.auth import AuthError, TokenAudience, get_authenticator
from services.employee_directory_ui import (
    DIRECTORY_COL_WEIGHTS,
    DIRECTORY_HEADERS,
    EditSession,
    apply_reload_latest,
    apply_update_failure,
    apply_update_success,
    build_update_kwargs,
    cancel_inline_editor,
    conflict_reload_message,
    edit_form_key,
    edit_widget_key,
    editor_controls_locked,
    form_display_values,
    get_pending_update,
    is_editor_open_for,
    open_edit_session,
    open_inline_editor,
    remember_confirmed_record,
    sync_directory_with_confirmed,
    write_success_message,
    queue_inline_update,
    should_execute_pending_update,
)
from services.employee_hub_ui import (
    ProcessOnceGate,
    apply_mid_session_auth_failure,
    auth_mode_caption,
    bump_directory_cache_generation,
    clear_mutation_notice,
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
    should_auto_warm_app_credentials,
    should_initial_load_directory,
    sql_warmup_process_gate,
)
from services.employee_models import ALLOWED_DEPARTMENTS, EmployeeStatus
from services.fabric_delta_write import DeltaIntegrityError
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
    st.set_page_config(page_title="Employee Hub", layout="wide")
    st.error(f"Invalid configuration: {exc}")
    st.stop()

configure_logging(settings.log_level)
logger = logging.getLogger(__name__)

st.set_page_config(
    page_title="Employee Hub",
    page_icon=None,
    layout="wide",
)

DEPARTMENT_OPTIONS = sorted(ALLOWED_DEPARTMENTS)
STATUS_OPTIONS = [s.value for s in EmployeeStatus]

_HUB_CSS = """
<style>
    .block-container { padding-top: 1.5rem; padding-bottom: 2rem; max-width: 1200px; }
    h1 { letter-spacing: -0.02em; margin-bottom: 0.15rem !important; }
    .hub-subtitle { color: #5c6570; font-size: 1.05rem; margin-bottom: 1.25rem; }
    .hub-section-title { font-size: 1.25rem; font-weight: 600; margin-bottom: 0.35rem; }
</style>
"""


def _init_session() -> None:
    if "auth_ready" not in st.session_state:
        st.session_state.auth_ready = settings.data_backend == DataBackend.LOCAL
    if "auth_error" not in st.session_state:
        st.session_state.auth_error = None
    if "auth_retry_required" not in st.session_state:
        st.session_state.auth_retry_required = False
    if "directory_load_attempted" not in st.session_state:
        st.session_state.directory_load_attempted = False
    if "directory_load_error" not in st.session_state:
        st.session_state.directory_load_error = None
    if "mutation_notice" not in st.session_state:
        st.session_state.mutation_notice = None
    if "directory_cache_generation" not in st.session_state:
        st.session_state.directory_cache_generation = 0
    if "directory_load_count" not in st.session_state:
        st.session_state.directory_load_count = 0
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
    if "confirmed_records" not in st.session_state:
        st.session_state.confirmed_records = {}


@st.cache_resource
def _build_service() -> EmployeeService:
    repo = create_employee_repository(settings)
    return EmployeeService(repo)


@st.cache_resource
def _sql_warmup_gate() -> ProcessOnceGate:
    """Process-scoped warm-up gate via Streamlit cache_resource + module singleton.

    Do not assign ``ProcessOnceGate()`` at app.py module level: the main script
    re-executes on every Streamlit rerun and would recreate the gate.
    """
    return sql_warmup_process_gate()


def _get_service() -> EmployeeService | None:
    try:
        return _build_service()
    except BackendConfigurationError as exc:
        st.session_state.service_error = str(exc)
        return None
    except Exception as exc:  # noqa: BLE001
        st.session_state.service_error = str(exc)
        return None


def _invalidate_directory_cache() -> None:
    """Drop cached directory reads (successful mutations / explicit Refresh)."""
    _cached_directory_dataframe.clear()


@st.cache_data(
    ttl=settings.directory_cache_ttl_seconds,
    show_spinner=False,
)
def _cached_directory_dataframe(
    data_backend: str,
    sql_server: Optional[str],
    sql_database: Optional[str],
    schema: str,
    table: str,
    search: Optional[str],
    department: Optional[str],
    cache_generation: int,
) -> pd.DataFrame:
    """TTL-cached directory read. Returns a DataFrame copy (st.cache_data).

    ``cache_generation`` changes after successful create/update so stale
    entries are not reused. Failed/uncertain mutations must not bump it.
    """
    _ = (data_backend, sql_server, sql_database, schema, table, cache_generation)
    service = _build_service()
    timed = service.list_employees_dataframe(
        search=search or None,
        department=department,
    )
    # Explicit copy so callers cannot mutate the cached object in-place.
    return timed.value.copy(deep=True)


def _load_directory_dataframe(
    *,
    search: str | None,
    department: str | None,
    bypass_cache: bool = False,
) -> pd.DataFrame:
    """Load directory via cache unless bypassed (Refresh / post-mutation)."""
    if bypass_cache:
        _invalidate_directory_cache()
        bump_directory_cache_generation(st.session_state)

    return _cached_directory_dataframe(
        settings.data_backend.value,
        settings.fabric_sql_server,
        settings.fabric_sql_database,
        settings.fabric_schema,
        settings.fabric_employees_table,
        search,
        department,
        int(st.session_state.directory_cache_generation or 0),
    )


def _requires_auth() -> bool:
    return fabric_backend_requires_app_auth(settings.data_backend)


def _ensure_app_auth() -> bool:
    """Warm Fabric app credentials once (MI / interactive / client secret).

    This authenticates the *application* to Azure Fabric — not the human visitor.
    On AUTH_MODE=default, uses DefaultAzureCredential (Managed Identity on Azure).
    On AUTH_MODE=interactive, may open a browser once for local development.
    """
    if not _requires_auth():
        st.session_state.auth_ready = True
        st.session_state.auth_error = None
        return True

    if not should_auto_warm_app_credentials(
        data_backend=settings.data_backend,
        auth_ready=bool(st.session_state.auth_ready),
        auth_retry_required=bool(st.session_state.auth_retry_required),
    ):
        return bool(st.session_state.auth_ready) and not bool(
            st.session_state.auth_retry_required
        )

    label = (
        "Connecting to the employee directory..."
        if settings.auth_mode == AuthMode.DEFAULT
        else "Signing in to Azure for local development..."
    )
    try:
        with st.spinner(label):
            auth = get_authenticator(settings)
            auth.get_token_info(TokenAudience.FABRIC_SQL)
            if fabric_api_token_warmup_required(settings.fabric_write_mode):
                auth.get_token_info(TokenAudience.FABRIC_API)
            elif settings.fabric_write_mode == FabricWriteMode.DELTA_RS:
                logger.info(
                    "Skipping Fabric REST API token warm-up "
                    "(FABRIC_WRITE_MODE=delta_rs)"
                )
        st.session_state.auth_ready = True
        st.session_state.auth_error = None
        st.session_state.auth_retry_required = False
        return True
    except (AuthError, Exception) as exc:  # noqa: BLE001
        st.session_state.auth_ready = False
        st.session_state.auth_retry_required = True
        st.session_state.auth_error = friendly_auth_error(
            exc, auth_mode=settings.auth_mode
        )
        logger.error("App credential warm-up failed: %s", type(exc).__name__)
        return False


def _run_sql_warmup_once(service: EmployeeService) -> None:
    """Optional lightweight SQL round-trip once per process; failures are non-fatal.

    Default off (``FABRIC_SQL_WARMUP_ENABLED=false``) until measured safe in App Service.
    Gate is process-scoped via ``st.cache_resource`` + imported-module singleton —
    not session_state and not an app.py module-level assignment.
    """
    if not settings.fabric_sql_warmup_enabled:
        return
    gate = _sql_warmup_gate()
    if not gate.try_enter(enabled=True):
        return
    try:
        started = time.perf_counter()
        service.warmup_sql_read()
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        logger.info(
            "fabric_sql.warmup outcome=ok duration_ms=%.1f",
            elapsed_ms,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "fabric_sql.warmup outcome=failed non_fatal=true error_type=%s",
            type(exc).__name__,
        )


def _ensure_ready() -> bool:
    if st.session_state.auth_retry_required:
        st.warning(
            st.session_state.auth_error
            or "Application authentication needs to be retried."
        )
        return False
    if _requires_auth() and not st.session_state.auth_ready:
        st.warning(
            st.session_state.auth_error
            or "The application is not connected to the employee directory yet."
        )
        return False
    return True


def _refresh_directory(
    service: EmployeeService,
    *,
    search: str | None = None,
    department: str | None = None,
    show_errors: bool = True,
    bypass_cache: bool = False,
) -> bool:
    """Load directory into session state. Returns True on success.

    On failure the displayed directory is invalidated (no stale rows).
    AuthError is separated from ordinary read errors.
    ``service`` is retained for call-site compatibility; reads go through
    ``_load_directory_dataframe`` (cache_resource-backed EmployeeService).
    """
    _ = service
    load_started = time.perf_counter()
    try:
        df = _load_directory_dataframe(
            search=search or None,
            department=department,
            bypass_cache=bypass_cache,
        )
        duration = time.perf_counter() - load_started
        st.session_state.employees_df = sync_directory_with_confirmed(
            st.session_state, df
        )
        st.session_state.last_duration = duration
        st.session_state.directory_load_error = None
        mark_directory_load_attempted(st.session_state)
        load_count = increment_directory_load_count(st.session_state)
        logger.info(
            "employee_directory.load_duration_ms=%.1f "
            "session_load_count=%s bypass_cache=%s row_count=%s",
            duration * 1000.0,
            load_count,
            bypass_cache,
            len(df),
        )
        return True
    except AuthError as exc:
        apply_mid_session_auth_failure(
            st.session_state,
            error_message=friendly_auth_error(exc, auth_mode=settings.auth_mode),
        )
        logger.error("Directory refresh AuthError: %s", type(exc).__name__)
        if show_errors:
            st.error(st.session_state.auth_error)
        return False
    except (RepositoryError, ValueError) as exc:
        invalidate_directory_on_load_failure(
            st.session_state, friendly_directory_error(exc)
        )
        logger.error("Directory refresh failed: %s", type(exc).__name__)
        if show_errors:
            st.error(st.session_state.directory_load_error)
        return False


def _ensure_directory_loaded(service: EmployeeService) -> None:
    """Initial directory fetch once per session (not on every Streamlit rerun)."""
    if not should_initial_load_directory(
        auth_ready=bool(st.session_state.auth_ready),
        employees_df=st.session_state.employees_df,
        directory_load_attempted=bool(st.session_state.directory_load_attempted),
    ):
        return

    search, dept = _current_filters()
    with st.spinner("Loading employees..."):
        _refresh_directory(
            service,
            search=search,
            department=dept,
            show_errors=False,
        )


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
    """Set widget keys BEFORE widgets are instantiated (Streamlit rule)."""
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
    _seed_edit_widget_values(
        emp_id,
        revision,
        display,
        force=bool(busy and get_pending_update(st.session_state)),
    )

    with st.container(border=True):
        st.caption(
            "Editing this employee — updates use the version shown below "
            "to prevent conflicting changes."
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
                "Version",
                value=str(session.expected_version),
                disabled=True,
                key=edit_widget_key("ver_ro", emp_id, revision),
                help="Captured when edit opened; used for conflict detection.",
            )

        form_key = edit_form_key(emp_id, revision)
        with st.form(form_key, clear_on_submit=False):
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
                    "Save changes",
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
                st.rerun()
            else:
                st.warning("Update already in progress.")

        if should_execute_pending_update(st.session_state, emp_id):
            _execute_pending_update(service, session)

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
                "Reload latest",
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
            committed_version=timed.value.committed_version,
        )
        remember_confirmed_record(st.session_state, timed.value)
        record_mutation_notice(
            st.session_state,
            operation="update",
            message=write_success_message(timed.value, verb="Updated"),
            employee_id=timed.value.employee_id,
            version=timed.value.version,
            job_id=timed.job_id or st.session_state.last_job_id,
        )
        search, dept = _current_filters()
        _refresh_directory(
            service,
            search=search,
            department=dept,
            show_errors=False,
            bypass_cache=True,
        )
        # Never re-run the update — only directory reload may be retried.
        st.rerun()
    except ConcurrencyConflictError as exc:
        apply_update_failure(
            st.session_state,
            error_message=conflict_reload_message(exc.actual_version),
            conflict_actual_version=exc.actual_version,
            is_conflict=True,
        )
        search, dept = _current_filters()
        _refresh_directory(
            service,
            search=search,
            department=dept,
            show_errors=False,
            bypass_cache=True,
        )
        st.rerun()
    except EmployeeNotFoundError as exc:
        apply_update_failure(st.session_state, error_message=str(exc))
        st.rerun()
    except DeltaIntegrityError as exc:
        apply_update_failure(st.session_state, error_message=str(exc))
        st.rerun()
    except WriteStateUnknownError as exc:
        st.session_state.last_job_id = exc.job_id
        apply_update_failure(
            st.session_state,
            error_message=(
                f"Update is still being verified (reference={exc.job_id}). "
                "Re-check before retrying."
            ),
        )
        st.rerun()
    except AuthError as exc:
        apply_update_failure(
            st.session_state,
            error_message=friendly_auth_error(exc, auth_mode=settings.auth_mode),
        )
        apply_mid_session_auth_failure(
            st.session_state,
            error_message=friendly_auth_error(exc, auth_mode=settings.auth_mode),
        )
        st.rerun()
    except (RepositoryError, ValueError) as exc:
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
        timed = service.get_employee_for_edit(emp_id)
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
        _refresh_directory(
            service,
            search=search,
            department=dept,
            bypass_cache=True,
        )
        st.rerun()
    except (RepositoryError, AuthError, ValueError) as exc:
        apply_update_failure(
            st.session_state,
            error_message=f"Reload failed: {exc}",
        )


def render_employee_directory(service: EmployeeService) -> None:
    st.markdown('<p class="hub-section-title">Employee Directory</p>', unsafe_allow_html=True)
    st.caption("Search, filter, and manage employees.")

    col_search, col_dept, col_actions = st.columns([3, 2, 2])
    with col_search:
        search = st.text_input(
            "Search",
            value="",
            key="dir_search",
            placeholder="Name or employee ID",
            label_visibility="collapsed",
        )
        st.caption("Search by name or employee ID")
    with col_dept:
        department = st.selectbox(
            "Department",
            options=["All", *DEPARTMENT_OPTIONS],
            index=0,
            key="dir_department",
        )
    with col_actions:
        st.write("")
        b1, b2 = st.columns(2)
        with b1:
            refresh_clicked = st.button(
                "Refresh", use_container_width=True
            )
        with b2:
            create_clicked = st.button(
                "Add employee", type="primary", use_container_width=True
            )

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
            prepare_retry_directory_load(st.session_state)
            clear_mutation_notice(st.session_state)
            dept = None if department == "All" else department
            with st.spinner("Refreshing employees..."):
                _refresh_directory(
                    service,
                    search=search or None,
                    department=dept,
                    bypass_cache=True,
                )

    notice = st.session_state.mutation_notice
    if notice:
        st.success(notice["message"])
        if notice.get("job_id"):
            st.caption(f"Reference: `{notice['job_id']}`")

    if st.session_state.auth_retry_required:
        st.error(
            st.session_state.auth_error
            or "Application authentication failed."
        )
        if st.button("Retry connection", key="dir_retry_auth"):
            prepare_retry_connection(st.session_state)
            st.rerun()
        return

    if st.session_state.directory_load_error and st.session_state.employees_df is None:
        st.error(st.session_state.directory_load_error)
        st.info(
            "Retry reloads the employee list only — it does not repeat "
            "create or update."
        )
        if st.button("Retry", key="dir_retry_load"):
            prepare_retry_directory_load(st.session_state)
            with st.spinner("Loading employees..."):
                search_f, dept_f = _current_filters()
                _refresh_directory(
                    service,
                    search=search_f,
                    department=dept_f,
                    show_errors=False,
                    bypass_cache=True,
                )
            st.rerun()
        return

    df = st.session_state.employees_df
    if df is None:
        st.info("Preparing the employee directory…")
        return

    # Directory is current — clear one-shot mutation banner after a successful load.
    if notice:
        clear_mutation_notice(st.session_state)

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
                if _ensure_ready():
                    try:
                        timed = service.get_employee_for_edit(emp_id)
                    except (RepositoryError, AuthError, ValueError) as exc:
                        st.error(f"Could not open employee {emp_id}: {exc}")
                    else:
                        record = timed.value
                        if record is None:
                            st.error(
                                f"Employee {emp_id} was not found in the write store."
                            )
                        elif open_inline_editor(
                            st.session_state, open_edit_session(record)
                        ):
                            st.rerun()
                elif editor_controls_locked(st.session_state):
                    st.warning("Wait for the in-progress update to finish.")

        row_success = st.session_state.row_success
        if row_success and int(row_success.get("employee_id", -1)) == emp_id:
            st.success(row_success["message"])

        if is_editor_open_for(st.session_state, emp_id):
            _render_inline_editor(service, emp_id)

        st.divider()


def render_create_employee(service: EmployeeService) -> None:
    if not st.session_state.show_create:
        return

    st.divider()
    st.markdown('<p class="hub-section-title">Add employee</p>', unsafe_allow_html=True)
    st.caption("Create a new employee record in the directory.")

    if st.button("Close"):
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
            "A previous create is still unresolved. "
            "Use **Check pending create** below — do not submit another create."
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
            f"Pending create for employee "
            f"{st.session_state.pending_create_employee_id}."
        )
        if st.button("Check pending create"):
            try:
                timed = service.reconcile_create(
                    job_id=st.session_state.last_job_id,
                    employee_id=int(st.session_state.pending_create_employee_id),
                    idempotency_key=st.session_state.last_idempotency_key,
                )
                st.session_state.pending_create_employee_id = None
                st.session_state.last_duration = timed.duration_seconds
                st.success(
                    f"Employee {timed.value.employee_id} is ready "
                    f"(version {timed.value.version})."
                )
                search, dept = _current_filters()
                _refresh_directory(
                    service,
                    search=search,
                    department=dept,
                    show_errors=False,
                    bypass_cache=True,
                )
            except WriteStateUnknownError as exc:
                st.warning(f"Still pending verification: {exc}")
            except DuplicateEmployeeError as exc:
                st.error(str(exc))
            except AuthError as exc:
                apply_mid_session_auth_failure(
                    st.session_state,
                    error_message=friendly_auth_error(
                        exc, auth_mode=settings.auth_mode
                    ),
                )
                st.error(st.session_state.auth_error)
            except (RepositoryError, ValueError) as exc:
                st.error(f"Could not verify create: {exc}")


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
        remember_confirmed_record(st.session_state, timed.value)
        record_mutation_notice(
            st.session_state,
            operation="create",
            message=write_success_message(timed.value, verb="Created"),
            employee_id=timed.value.employee_id,
            version=timed.value.version,
            job_id=timed.job_id,
            idempotency_key=timed.idempotency_key,
        )
        search, dept = _current_filters()
        # Directory reload only — never re-submit the create on failure.
        _refresh_directory(
            service,
            search=search,
            department=dept,
            show_errors=False,
            bypass_cache=True,
        )
        st.rerun()
    except WriteStateUnknownError as exc:
        st.session_state.last_job_id = exc.job_id
        st.session_state.last_idempotency_key = exc.idempotency_key
        st.session_state.pending_create_employee_id = exc.employee_id or int(employee_id)
        st.warning(
            "Create is still being verified. Do not resubmit — "
            "use Check pending create."
        )
    except DuplicateEmployeeError as exc:
        st.error(str(exc))
    except DeltaIntegrityError as exc:
        st.error(str(exc))
    except AuthError as exc:
        apply_mid_session_auth_failure(
            st.session_state,
            error_message=friendly_auth_error(exc, auth_mode=settings.auth_mode),
        )
        st.error(st.session_state.auth_error)
    except (RepositoryError, ValueError) as exc:
        st.error(f"Create failed: {exc}")


def main() -> None:
    _init_session()
    st.markdown(_HUB_CSS, unsafe_allow_html=True)

    st.title("Employee Hub")
    st.markdown(
        '<p class="hub-subtitle">Employee Management</p>',
        unsafe_allow_html=True,
    )

    caption = auth_mode_caption(settings.auth_mode, settings.data_backend)
    if caption:
        st.caption(caption)

    service = _get_service()
    if service is None:
        st.error(
            "The employee directory is temporarily unavailable. "
            "Please try again shortly or contact the demo host."
        )
        if st.session_state.service_error:
            logger.error("Service init failed: %s", st.session_state.service_error)
        return

    if st.session_state.auth_retry_required or not _ensure_app_auth():
        notice = st.session_state.mutation_notice
        if notice:
            st.success(notice["message"])
            if notice.get("job_id"):
                st.caption(f"Reference: `{notice['job_id']}`")
            st.info(
                "The change was saved, but the directory could not be reloaded "
                "because application authentication failed. Retry connection "
                "reloads credentials and the list — it does not repeat the change."
            )
        st.error(
            st.session_state.auth_error
            or "Could not connect to the employee directory."
        )
        if st.button("Retry connection", key="main_retry_auth"):
            prepare_retry_connection(st.session_state)
            st.rerun()
        return

    _run_sql_warmup_once(service)
    _ensure_directory_loaded(service)
    render_employee_directory(service)
    render_create_employee(service)


if __name__ == "__main__":
    main()
