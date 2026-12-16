"""Streamlit UI — Customer Calling directory.

Run with ``streamlit run customer_app.py``. The Employee Hub in ``app.py``
is a separate entry point and is not modified by this screen.

Called edits stay in the grid until Update. Update writes every changed
row in one call. Only ``called`` is sent to the repository.
"""

from __future__ import annotations

import logging
from typing import Any, Optional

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
from services.customer_directory_ui import (
    apply_customer_overlay,
    begin_called_update,
    called_edits_from_selection,
    change_directory_page,
    complete_called_batch,
    editor_is_locked,
    finish_update_failure,
    has_unsaved_called_edits,
    locked_display_rows,
    mark_update_painted,
    note_update_success,
    record_from_mapping,
    refresh_directory,
    reset_page_for_query_change,
    run_shared_update,
)
from services.customer_errors import (
    CustomerConcurrencyConflictError,
    CustomerNotFoundError,
)
from services.customer_models import (
    CALLED_FILTERS,
    CUSTOMER_VISIBLE_FIELDS,
    DEFAULT_CUSTOMER_PAGE_SIZE,
    normalize_called,
)
from services.customer_service import CustomerService
from services.employee_hub_ui import (
    fabric_api_token_warmup_required,
    fabric_backend_requires_app_auth,
    should_auto_warm_app_credentials,
    sql_warmup_process_gate,
)
from services.fabric_delta_write import (
    CustomerDeltaIntegrityError,
    DeltaIntegrityError,
)
from services.logging_config import configure_logging
from services.repositories import create_customer_repository
from services.repositories.base import (
    BackendConfigurationError,
    RepositoryError,
    WriteStateUnknownError,
)

clear_settings_cache()
try:
    settings = get_settings()
except ValidationError as exc:
    st.set_page_config(page_title="Customer Directory", layout="wide")
    st.error(f"Invalid configuration: {exc}")
    st.stop()

configure_logging(settings.log_level)
logger = logging.getLogger(__name__)

st.set_page_config(page_title="Customer Directory", page_icon=None, layout="wide")

_PAGE_CSS = """
<style>
    html, body { height: 100%; overflow: hidden; }
    [data-testid="stAppViewContainer"] {
        height: 100vh;
        max-height: 100vh;
        overflow: hidden;
        display: flex;
        flex-direction: column;
    }
    [data-testid="stAppViewContainer"] > div:has([data-testid="stMain"]) {
        flex: 1 1 auto;
        min-height: 0;
        display: flex;
        flex-direction: column;
        overflow: hidden;
    }
    [data-testid="stMain"] {
        flex: 1 1 auto;
        min-height: 0;
        overflow: hidden;
        display: flex;
        flex-direction: column;
    }
    [data-testid="stMainBlockContainer"],
    .block-container {
        flex: 1 1 auto;
        min-height: 0;
        height: auto;
        max-height: none;
        overflow: hidden;
        display: flex;
        flex-direction: column;
        box-sizing: border-box;
        padding-top: 0.75rem;
        padding-bottom: 0.5rem;
        max-width: 1200px;
    }
    [data-testid="stMainBlockContainer"] > [data-testid="stVerticalBlock"] {
        flex: 1 1 auto;
        min-height: 0;
        height: auto;
        overflow: hidden;
    }
    [data-testid="stMain"] [data-testid="stVerticalBlock"] > :not(:last-child) {
        margin-bottom: 0.35rem !important;
    }
    [data-testid="stElementContainer"]:has([data-testid="stDataFrame"]) {
        flex: 1 1 0 !important;
        min-height: 0 !important;
        overflow: hidden;
        display: flex !important;
        flex-direction: column !important;
    }
    [data-testid="stFullScreenFrame"]:has([data-testid="stDataFrame"]) {
        flex: 1 1 auto;
        min-height: 0;
        height: 100%;
        display: flex;
        flex-direction: column;
    }
    [data-testid="stDataFrame"] {
        flex: 1 1 auto;
        min-height: 0 !important;
        width: 100% !important;
        height: 100% !important;
    }
    [data-testid="stDataFrameResizable"],
    .stDataFrameGlideDataEditor,
    [data-testid="stDataFrame"] .gdg-wmyidgi {
        width: 100% !important;
        height: 100% !important;
        max-height: 100% !important;
    }
    [data-testid="stDataFrame"] .gdg-wmyidgi {
        --wmyidgi-1: 100%;
    }
    [data-testid="stDataFrame"] .dvn-scroller,
    [data-testid="stDataFrame"] .gdg-wmyidgi div:has(> .dvn-scroller) {
        height: 100% !important;
        max-height: 100% !important;
    }
    h1 { letter-spacing: -0.02em; margin-bottom: 0 !important; }
    .hub-subtitle { color: #5c6570; font-size: 1.05rem; margin: 0; }
    [data-testid="stCaptionContainer"] { margin-bottom: 0; }
    #customer-filter-row, #customer-editor-locked, #customer-editor-open,
    #customer-toast-success, #customer-toast-error, #customer-toast-warning {
        display: none;
    }
    div[data-testid="stElementContainer"]:has(#customer-filter-row),
    div[data-testid="stElementContainer"]:has(#customer-editor-locked),
    div[data-testid="stElementContainer"]:has(#customer-editor-open),
    div[data-testid="stElementContainer"]:has(#customer-toast-success),
    div[data-testid="stElementContainer"]:has(#customer-toast-error),
    div[data-testid="stElementContainer"]:has(#customer-toast-warning) {
        display: none;
    }
    body:has(#customer-editor-locked) [data-testid="stDataFrame"] {
        pointer-events: none;
    }
    div[data-testid="stElementContainer"]:has(#customer-filter-row)
        + div [data-testid="stColumn"]:nth-child(3) button,
    div[data-testid="stElementContainer"]:has(#customer-filter-row)
        + div [data-testid="stColumn"]:nth-child(4) button {
        height: 2.5rem;
        min-height: 2.5rem;
        padding-top: 0;
        padding-bottom: 0;
    }
    body:has(#customer-toast-success) [data-testid="stToast"] {
        background-color: #e7f6ec !important;
        color: #146c36 !important;
        filter: none !important;
        box-shadow: inset 4px 0 0 #1b8a3e, 0 4px 16px rgba(20, 108, 54, 0.12) !important;
    }
    body:has(#customer-toast-error) [data-testid="stToast"] {
        background-color: #fdecea !important;
        color: #9b1c1c !important;
        filter: none !important;
        box-shadow: inset 4px 0 0 #d32f2f, 0 4px 16px rgba(155, 28, 28, 0.12) !important;
    }
    body:has(#customer-toast-warning) [data-testid="stToast"] {
        background-color: #fff6db !important;
        color: #8a5a00 !important;
        filter: none !important;
        box-shadow: inset 4px 0 0 #f9a825, 0 4px 16px rgba(138, 90, 0, 0.12) !important;
    }
    body:has(#customer-toast-success) [data-testid="stToast"] [data-testid="stToastDynamicIcon"],
    body:has(#customer-toast-error) [data-testid="stToast"] [data-testid="stToastDynamicIcon"],
    body:has(#customer-toast-warning) [data-testid="stToast"] [data-testid="stToastDynamicIcon"] {
        color: inherit !important;
    }
</style>
"""

_EDITOR_COLUMNS = list(CUSTOMER_VISIBLE_FIELDS)


def _init_session() -> None:
    defaults: dict[str, Any] = {
        "auth_ready": settings.data_backend == DataBackend.LOCAL,
        "auth_error": None,
        "auth_retry_required": False,
        "customer_page_index": 0,
        "customer_update_phase": None,
        "customer_pending": None,
        "customer_locked_rows": None,
        "customer_confirmed": {},
        "customer_updated_ids": set(),
        "customer_editor_generation": 0,
        "customer_cache_generation": 0,
        "customer_error": None,
        "customer_notice": None,
        "customer_editor_rows": [],
        "customer_editor_key": "customer_grid_0",
        "service_error": None,
    }
    for key, value in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = value


@st.cache_resource
def _build_service() -> CustomerService:
    return CustomerService(create_customer_repository(settings))


@st.cache_resource
def _sql_warmup_gate():
    return sql_warmup_process_gate()


def _get_service() -> CustomerService | None:
    try:
        return _build_service()
    except BackendConfigurationError as exc:
        st.session_state.service_error = str(exc)
        return None
    except Exception as exc:  # noqa: BLE001
        st.session_state.service_error = str(exc)
        return None


@st.cache_data(ttl=settings.directory_cache_ttl_seconds, show_spinner=False)
def _cached_customer_page(
    data_backend: str,
    sql_server: Optional[str],
    sql_database: Optional[str],
    schema: str,
    table: str,
    search: Optional[str],
    called_filter: str,
    page_index: int,
    page_size: int,
    cache_generation: int,
) -> tuple[list[dict[str, Any]], int]:
    _ = (data_backend, sql_server, sql_database, schema, table, cache_generation)
    page = _build_service().list_customers(
        search=search,
        called_filter=called_filter,
        page_index=page_index,
        page_size=page_size,
    ).value
    return [row.model_dump() for row in page.rows], int(page.total)


@st.cache_data(ttl=settings.directory_cache_ttl_seconds, show_spinner=False)
def _cached_called_lookup(
    data_backend: str,
    sql_server: Optional[str],
    sql_database: Optional[str],
    schema: str,
    table: str,
    customer_ids: tuple[str, ...],
    cache_generation: int,
) -> dict[str, Optional[bool]]:
    _ = (data_backend, sql_server, sql_database, schema, table, cache_generation)
    if not customer_ids:
        return {}
    return _build_service().called_by_ids(list(customer_ids))


def _on_search_or_filter() -> None:
    reset_page_for_query_change(st.session_state)


def _editor_key() -> str:
    generation = int(st.session_state.customer_editor_generation or 0)
    return f"customer_grid_{generation}"


def _selected_positions() -> list[int] | None:
    """Rows checked in the grid, or None before that grid has rendered."""
    state = st.session_state.get(_editor_key())
    if not isinstance(state, dict):
        return None
    selection = state.get("selection")
    if not isinstance(selection, dict):
        return None
    rows = selection.get("rows")
    if rows is None:
        return None
    return [int(index) for index in rows]


def _pending_called_edits() -> dict[int, dict[str, Any]]:
    selected = _selected_positions()
    if selected is None:
        return {}
    page = list(st.session_state.get("customer_editor_rows") or [])
    return called_edits_from_selection(page, set(selected))


def _called_text(value: Any) -> str:
    called = normalize_called(value)
    if called is True:
        return "Yes"
    if called is False:
        return "No"
    return ""


def _editor_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    data = []
    for row in rows:
        data.append(
            {
                "customer_id": row.get("customer_id") or "",
                "customer_name": row.get("customer_name") or "",
                "city": row.get("city") or "",
                "segment": row.get("segment") or "",
                "called": _called_text(row.get("called")),
            }
        )
    return pd.DataFrame(data, columns=_EDITOR_COLUMNS)


def _column_config() -> dict[str, Any]:
    return {
        "customer_id": st.column_config.TextColumn("Customer ID"),
        "customer_name": st.column_config.TextColumn("Customer Name"),
        "city": st.column_config.TextColumn("City"),
        "segment": st.column_config.TextColumn("Segment"),
        "called": st.column_config.TextColumn("Contacted"),
    }


def _saved_selection(page_rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Rows whose saved Called value is checked. Applied only on a new grid."""
    selected = [
        index
        for index, row in enumerate(page_rows)
        if normalize_called(row.get("called")) is True
    ]
    return {"selection": {"rows": selected}}


def _render_editor(frame: pd.DataFrame, *, lock_called: bool = False) -> None:
    # The widget key stays the same while a write runs. A new key rebuilds
    # the grid and scrolls it to the top.
    key = _editor_key()
    st.session_state.customer_editor_key = key
    # Same element every run. A style block that appears only while saving
    # shifts the grid, so Streamlit throws it away and the page goes blank.
    marker = "customer-editor-locked" if lock_called else "customer-editor-open"
    st.markdown(
        f'<span id="{marker}"></span>',
        unsafe_allow_html=True,
    )
    page_rows = list(st.session_state.get("customer_editor_rows") or [])
    st.caption(
        "Check rows to mark the customer as contacted. "
        "The header checkbox selects this page."
    )
    # Streamlit's in-grid header checkbox is row selection on st.dataframe.
    # Checkbox columns cannot host one. The selection is not written here.
    st.dataframe(
        frame,
        hide_index=True,
        column_config=_column_config(),
        column_order=_EDITOR_COLUMNS,
        key=key,
        height="stretch",
        width="stretch",
        on_select="rerun",
        selection_mode="multi-row",
        selection_default=_saved_selection(page_rows),
    )


def _current_search() -> str | None:
    text = st.session_state.get("customer_search") or ""
    return text.strip() or None


def _contacted_filter_label(value: str) -> str:
    return {"All": "All", "Called": "Contacted", "Not Called": "Not contacted"}.get(
        value, value
    )


def _current_filter() -> str:
    value = st.session_state.get("customer_called_filter") or "All"
    if value not in CALLED_FILTERS:
        return "All"
    return str(value)


def _load_view(service: CustomerService):
    _ = service
    search = _current_search()
    called_filter = _current_filter()
    page_index = int(st.session_state.customer_page_index or 0)
    generation = int(st.session_state.customer_cache_generation or 0)
    raw_rows, total = _cached_customer_page(
        settings.data_backend.value,
        settings.fabric_sql_server,
        settings.fabric_sql_database,
        settings.fabric_schema,
        settings.fabric_customers_table,
        search,
        called_filter,
        page_index,
        DEFAULT_CUSTOMER_PAGE_SIZE,
        generation,
    )
    confirmed = dict(st.session_state.get("customer_confirmed") or {})
    lookup = _cached_called_lookup(
        settings.data_backend.value,
        settings.fabric_sql_server,
        settings.fabric_sql_database,
        settings.fabric_schema,
        settings.fabric_customers_table,
        tuple(sorted(confirmed)),
        generation,
    )
    view = apply_customer_overlay(
        [record_from_mapping(row) for row in raw_rows],
        total,
        page_index=page_index,
        page_size=DEFAULT_CUSTOMER_PAGE_SIZE,
        search=search,
        called_filter=called_filter,
        confirmed=confirmed,
        sql_called_by_id=lookup,
    )
    st.session_state.customer_confirmed = view.confirmed
    return view


def _render_filters(*, disabled: bool) -> None:
    st.markdown('<span id="customer-filter-row"></span>', unsafe_allow_html=True)
    search_col, filter_col, refresh_col, update_col = st.columns(
        [3, 2, 1, 1], vertical_alignment="bottom"
    )
    with search_col:
        st.text_input(
            "Search",
            key="customer_search",
            placeholder="Name or customer ID",
            on_change=_on_search_or_filter,
            disabled=disabled,
        )
    with filter_col:
        st.selectbox(
            "Contacted",
            options=list(CALLED_FILTERS),
            format_func=_contacted_filter_label,
            key="customer_called_filter",
            on_change=_on_search_or_filter,
            disabled=disabled,
        )
    with refresh_col:
        if st.button(
            "Refresh",
            key="customer_refresh",
            disabled=disabled,
            use_container_width=True,
        ):
            refresh_directory(st.session_state)
            st.rerun()
    with update_col:
        page_rows = list(st.session_state.get("customer_editor_rows") or [])
        edits = _pending_called_edits()
        can_update = has_unsaved_called_edits(edits, page_rows)
        if st.button(
            "Updating" if disabled else "Update",
            key="customer_update",
            disabled=disabled or not can_update,
            type="primary",
            icon="spinner" if disabled else None,
            use_container_width=True,
        ):
            outcome = begin_called_update(
                st.session_state,
                edited_rows=edits,
                page_rows=page_rows,
            )
            if outcome in {"queued", "rejected"}:
                st.rerun()


def _render_pager(view, *, disabled: bool) -> None:
    page_number = view.page_index + 1
    st.caption(
        f"Page {page_number} of {view.page_count} · {view.total} customers"
    )
    previous, _spacer, following = st.columns([1, 3, 1])
    with previous:
        if st.button(
            "Previous",
            disabled=disabled or view.page_index <= 0 or view.total == 0,
            use_container_width=True,
        ):
            change_directory_page(st.session_state, view.page_index - 1)
            st.rerun()
    with following:
        at_end = view.page_index >= view.page_count - 1
        if st.button(
            "Next",
            disabled=disabled or at_end or view.total == 0,
            use_container_width=True,
        ):
            change_directory_page(st.session_state, view.page_index + 1)
            st.rerun()


def _queue_notice(body: str, *, icon: str, kind: str) -> None:
    st.session_state.customer_notice = {"body": body, "icon": icon, "kind": kind}


def _emit_notice() -> None:
    """Show one toast. It closes after 5 seconds, or sooner from its Close button."""
    notice = st.session_state.get("customer_notice")
    if not notice:
        return
    st.session_state.customer_notice = None
    kind = notice.get("kind")
    if kind not in {"success", "error", "warning"}:
        kind = "success"
    st.markdown(
        f'<span id="customer-toast-{kind}"></span>',
        unsafe_allow_html=True,
    )
    st.toast(str(notice["body"]), icon=notice.get("icon"), duration=5)


def _queue_update_notice(saved: int, errors: list[str]) -> None:
    if errors and saved:
        noun = "customer" if saved == 1 else "customers"
        _queue_notice(
            f"Saved {saved} {noun}. " + " ".join(errors),
            icon=":material/warning:",
            kind="warning",
        )
        return
    if errors:
        _queue_notice(" ".join(errors), icon=":material/error:", kind="error")
        return
    if saved:
        noun = "customer" if saved == 1 else "customers"
        _queue_notice(
            f"Saved {saved} {noun}.",
            icon=":material/check:",
            kind="success",
        )


def _failure_message(exc: BaseException) -> str:
    if isinstance(exc, CustomerConcurrencyConflictError):
        return (
            f"Customer {exc.customer_id} was changed by someone else. "
            "The previous contact status was restored."
        )
    if isinstance(exc, CustomerNotFoundError):
        return (
            f"Customer {exc.customer_id} was not found. "
            "The previous contact status was restored."
        )
    if isinstance(exc, (CustomerDeltaIntegrityError, DeltaIntegrityError)):
        return str(exc)
    if isinstance(exc, WriteStateUnknownError):
        return (
            f"Update could not be confirmed (reference={exc.job_id}). "
            "Re-check before retrying. The previous contact status was restored."
        )
    if isinstance(exc, AuthError):
        return f"Could not update the contact status ({type(exc).__name__})."
    return f"Update failed: {exc}"


def _pending_batch() -> list[dict[str, Any]]:
    pending = st.session_state.customer_pending or []
    if isinstance(pending, dict):
        return [pending]
    return [dict(item) for item in pending]


def _confirmed_row(
    pending: dict[str, Any],
    record: Any = None,
    *,
    called: bool | None = None,
) -> dict[str, Any]:
    if record is None:
        return {
            "customer_id": pending.get("customer_id"),
            "customer_name": pending.get("customer_name"),
            "city": pending.get("city"),
            "segment": pending.get("segment"),
            "called": called,
        }
    confirmed = record.model_dump()
    confirmed["customer_name"] = pending.get("customer_name") or confirmed.get(
        "customer_name"
    )
    confirmed["city"] = pending.get("city") or confirmed.get("city")
    confirmed["segment"] = pending.get("segment") or confirmed.get("segment")
    return confirmed


def _execute_pending(service: CustomerService) -> None:
    pending = _pending_batch()
    if not pending:
        complete_called_batch(st.session_state)
        st.rerun()
        return
    # One click can reach this twice, from two open browser sessions. The
    # second call must not start another merge.
    batch_key = tuple(
        sorted(
            (
                str(item["customer_id"]),
                normalize_called(item.get("expected_called")),
                bool(item["called"]),
            )
            for item in pending
        )
    )
    outcome = run_shared_update(
        batch_key,
        lambda pending=pending: service.update_called_many(pending),
    )
    if outcome.error is not None:
        logger.error(
            "Customer called batch update failed: %s",
            type(outcome.error).__name__,
        )
        message = _failure_message(outcome.error)
        finish_update_failure(st.session_state, message)
        _queue_update_notice(0, [message])
        st.rerun()
        return
    result = outcome.value.value
    pending_by_id = {str(item["customer_id"]): item for item in pending}
    for record in result.saved:
        note_update_success(
            st.session_state,
            _confirmed_row(pending_by_id[record.customer_id], record=record),
        )
    errors = [_failure_message(exc) for exc in result.errors]
    _queue_update_notice(len(result.saved), errors)
    if result.saved and errors:
        st.session_state.customer_cache_generation = int(
            st.session_state.customer_cache_generation or 0
        ) + 1
    if errors:
        finish_update_failure(st.session_state, " ".join(errors))
        st.rerun()
        return
    complete_called_batch(st.session_state)
    st.rerun()


def _render_locked(service: CustomerService) -> None:
    _render_filters(disabled=True)
    rows = locked_display_rows(st.session_state)
    st.session_state.customer_editor_rows = rows
    _render_editor(_editor_frame(rows), lock_called=True)
    page_index = int(st.session_state.customer_page_index or 0)
    st.caption(f"Page {page_index + 1}")
    previous, _spacer, following = st.columns([1, 3, 1])
    with previous:
        st.button("Previous", disabled=True, use_container_width=True)
    with following:
        st.button("Next", disabled=True, use_container_width=True)
    if st.session_state.customer_update_phase == "paint":
        mark_update_painted(st.session_state)
    # The locked grid is already sent. Write in this same run so a second
    # rerun does not clear the page before the save finishes.
    _execute_pending(service)


def render_customer_directory(service: CustomerService) -> None:
    _emit_notice()
    if editor_is_locked(st.session_state):
        _render_locked(service)
        return

    _render_filters(disabled=False)

    try:
        view = _load_view(service)
    except AuthError as exc:
        st.session_state.auth_ready = False
        st.session_state.auth_retry_required = True
        st.session_state.auth_error = f"Could not load customers ({type(exc).__name__})."
        st.error(st.session_state.auth_error)
        return
    except (RepositoryError, ValueError) as exc:
        logger.error("Customer page load failed: %s", type(exc).__name__)
        st.error(f"Unable to load customers ({type(exc).__name__}).")
        return

    if view.needs_refetch:
        st.session_state.customer_page_index = view.page_index
        st.rerun()

    if view.total == 0:
        st.info("No customers match the current filters.")
        _render_pager(view, disabled=False)
        return

    rows = [row.model_dump() for row in view.rows]
    st.session_state.customer_editor_rows = rows
    _render_editor(_editor_frame(rows))
    _render_pager(view, disabled=False)


def _requires_auth() -> bool:
    return fabric_backend_requires_app_auth(settings.data_backend)


def _ensure_app_auth() -> bool:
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
        "Connecting to the customer directory..."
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
        st.session_state.auth_error = (
            f"Could not connect to the customer directory ({type(exc).__name__})."
        )
        logger.error("App credential warm-up failed: %s", type(exc).__name__)
        return False


def _run_sql_warmup_once(service: CustomerService) -> None:
    if not settings.fabric_sql_warmup_enabled:
        return
    gate = _sql_warmup_gate()
    if not gate.try_enter(enabled=True):
        return
    try:
        service.warmup_sql_read()
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "fabric_sql.warmup outcome=failed non_fatal=true error_type=%s",
            type(exc).__name__,
        )


def main() -> None:
    _init_session()
    st.markdown(_PAGE_CSS, unsafe_allow_html=True)
    st.title("Customer Directory")
    st.markdown(
        '<p class="hub-subtitle">Customer Calling</p>',
        unsafe_allow_html=True,
    )
    if (
        settings.data_backend == DataBackend.FABRIC
        and settings.auth_mode == AuthMode.INTERACTIVE
    ):
        st.caption("Local development: Azure browser sign-in may open once.")

    service = _get_service()
    if service is None:
        st.error(
            "The customer directory is temporarily unavailable. "
            "Please try again shortly."
        )
        if st.session_state.service_error:
            logger.error("Service init failed: %s", st.session_state.service_error)
        return

    if st.session_state.auth_retry_required or not _ensure_app_auth():
        st.error(
            st.session_state.auth_error
            or "Could not connect to the customer directory."
        )
        if st.button("Retry connection"):
            st.session_state.auth_ready = False
            st.session_state.auth_retry_required = False
            st.session_state.auth_error = None
            st.rerun()
        return

    _run_sql_warmup_once(service)
    render_customer_directory(service)


if __name__ == "__main__":
    main()
