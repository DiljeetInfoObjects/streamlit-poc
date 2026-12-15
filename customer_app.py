"""Streamlit UI — Customer Calling directory.

Run with ``streamlit run customer_app.py``. The Employee Hub in ``app.py``
is a separate entry point and is not modified by this screen.

Called edits queue, rerun into a disabled grid, then write. Only ``called``
is sent to the repository.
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
    apply_update_status,
    begin_called_update,
    change_directory_page,
    conflict_already_has_called,
    editor_is_locked,
    finish_update_failure,
    finish_update_success,
    locked_display_rows,
    mark_update_painted,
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
    .block-container { padding-top: 1.5rem; padding-bottom: 2rem; max-width: 1200px; }
    h1 { letter-spacing: -0.02em; margin-bottom: 0.15rem !important; }
    .hub-subtitle { color: #5c6570; font-size: 1.05rem; margin-bottom: 1.25rem; }
    #customer-filter-row, #customer-editor-locked, #customer-editor-open { display: none; }
    body:has(#customer-editor-locked) [data-testid="stDataFrame"] {
        pointer-events: none;
    }
    div[data-testid="stElementContainer"]:has(#customer-filter-row)
        + div [data-testid="stColumn"]:nth-child(3) button {
        height: 2.5rem;
        min-height: 2.5rem;
        padding-top: 0;
        padding-bottom: 0;
    }
</style>
"""

_EDITOR_HEIGHT = 640
_EDITOR_COLUMNS = [*CUSTOMER_VISIBLE_FIELDS, "status"]
_LOCKED_COLUMNS = ["customer_id", "customer_name", "city", "segment", "status"]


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
        "customer_editor_rows": [],
        "customer_editor_key": "customer_editor_0",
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


def _on_called_edit() -> None:
    key = st.session_state.get("customer_editor_key")
    edited = st.session_state.get(key) or {}
    edited_rows = edited.get("edited_rows") or {}
    begin_called_update(
        st.session_state,
        edited_rows=edited_rows,
        page_rows=list(st.session_state.get("customer_editor_rows") or []),
    )


def _editor_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    data = []
    for row in rows:
        called = row.get("called")
        data.append(
            {
                "customer_id": row.get("customer_id") or "",
                "customer_name": row.get("customer_name") or "",
                "city": row.get("city") or "",
                "segment": row.get("segment") or "",
                "called": False if called is None else bool(called),
                "status": row.get("status") or "",
            }
        )
    return pd.DataFrame(data, columns=_EDITOR_COLUMNS)


def _column_config() -> dict[str, Any]:
    return {
        "customer_id": st.column_config.TextColumn("Customer ID", disabled=True),
        "customer_name": st.column_config.TextColumn("Customer Name", disabled=True),
        "city": st.column_config.TextColumn("City", disabled=True),
        "segment": st.column_config.TextColumn("Segment", disabled=True),
        "called": st.column_config.CheckboxColumn("Called"),
        "status": st.column_config.TextColumn("Status", disabled=True),
    }


def _render_editor(frame: pd.DataFrame, *, lock_called: bool = False) -> None:
    # The disabled list and widget key stay the same while a write runs.
    # Adding Called to disabled rebuilds the grid and scrolls it to the top.
    generation = int(st.session_state.customer_editor_generation or 0)
    key = f"customer_editor_{generation}"
    st.session_state.customer_editor_key = key
    # Same element every run. A style block that appears only while saving
    # shifts the grid, so Streamlit throws it away and the page goes blank.
    marker = "customer-editor-locked" if lock_called else "customer-editor-open"
    st.markdown(
        f'<span id="{marker}"></span>',
        unsafe_allow_html=True,
    )
    st.data_editor(
        frame,
        hide_index=True,
        num_rows="fixed",
        disabled=list(_LOCKED_COLUMNS),
        column_config=_column_config(),
        column_order=_EDITOR_COLUMNS,
        key=key,
        on_change=_on_called_edit,
        height=_EDITOR_HEIGHT,
        width="stretch",
    )


def _current_search() -> str | None:
    text = st.session_state.get("customer_search") or ""
    return text.strip() or None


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
    search_col, filter_col, refresh_col = st.columns(
        [3, 2, 1], vertical_alignment="bottom"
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
            "Called",
            options=list(CALLED_FILTERS),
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
    hint_col, _filter_pad, _refresh_pad = st.columns([3, 2, 1])
    with hint_col:
        st.caption("Search by name or customer ID")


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


def _failure_message(exc: BaseException) -> str:
    if isinstance(exc, CustomerConcurrencyConflictError):
        return (
            f"Customer {exc.customer_id} was changed by someone else. "
            "The previous Called value was restored."
        )
    if isinstance(exc, CustomerNotFoundError):
        return f"Customer {exc.customer_id} was not found. The previous Called value was restored."
    if isinstance(exc, (CustomerDeltaIntegrityError, DeltaIntegrityError)):
        return str(exc)
    if isinstance(exc, WriteStateUnknownError):
        return (
            f"Update could not be confirmed (reference={exc.job_id}). "
            "Re-check before retrying. The previous Called value was restored."
        )
    if isinstance(exc, AuthError):
        return f"Could not update Called ({type(exc).__name__})."
    return f"Update failed: {exc}"


def _execute_pending(service: CustomerService) -> None:
    pending = st.session_state.customer_pending or {}
    customer_id = str(pending["customer_id"])
    requested = bool(pending["called"])
    # One click can reach this twice, from two open browser sessions. The
    # second merge must not race the first.
    outcome = run_shared_update(
        (customer_id, normalize_called(pending.get("expected_called")), requested),
        lambda: service.update_called(
            customer_id=customer_id,
            expected_called=pending.get("expected_called"),
            called=requested,
        ),
    )
    if outcome.error is not None:
        if conflict_already_has_called(outcome.error, requested):
            logger.info(
                "Customer called update already stored customer_id=%s called=%s",
                customer_id,
                requested,
            )
            _finish_called_success(pending, called=requested)
            return
        logger.error(
            "Customer called update failed: %s",
            type(outcome.error).__name__,
        )
        finish_update_failure(st.session_state, _failure_message(outcome.error))
        st.rerun()
        return
    _finish_called_success(pending, record=outcome.value.value)


def _finish_called_success(
    pending: dict[str, Any],
    record: Any = None,
    *,
    called: bool | None = None,
) -> None:
    if record is None:
        confirmed = {
            "customer_id": pending.get("customer_id"),
            "customer_name": pending.get("customer_name"),
            "city": pending.get("city"),
            "segment": pending.get("segment"),
            "called": called,
        }
    else:
        confirmed = record.model_dump()
        confirmed["customer_name"] = pending.get("customer_name") or confirmed.get(
            "customer_name"
        )
        confirmed["city"] = pending.get("city") or confirmed.get("city")
        confirmed["segment"] = pending.get("segment") or confirmed.get("segment")
    finish_update_success(st.session_state, confirmed)
    st.rerun()


def _render_locked(service: CustomerService) -> None:
    _render_filters(disabled=True)
    if st.session_state.customer_error:
        st.error(st.session_state.customer_error)
    rows = locked_display_rows(st.session_state)
    st.session_state.customer_editor_rows = rows
    _render_editor(
        _editor_frame(
            apply_update_status(
                rows,
                st.session_state.get("customer_pending"),
                st.session_state.get("customer_updated_ids"),
            )
        ),
        lock_called=True,
    )
    page_index = int(st.session_state.customer_page_index or 0)
    st.caption(f"Page {page_index + 1}")
    previous, _spacer, following = st.columns([1, 3, 1])
    with previous:
        st.button("Previous", disabled=True, use_container_width=True)
    with following:
        st.button("Next", disabled=True, use_container_width=True)
    if st.session_state.customer_update_phase == "paint":
        mark_update_painted(st.session_state)
    # The Updating… grid is already sent. Write in this same run so a second
    # rerun does not clear the page before the save finishes.
    _execute_pending(service)


def render_customer_directory(service: CustomerService) -> None:
    if editor_is_locked(st.session_state):
        _render_locked(service)
        return

    _render_filters(disabled=False)
    if st.session_state.customer_error:
        st.error(st.session_state.customer_error)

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
    _render_editor(
        _editor_frame(
            apply_update_status(
                rows,
                None,
                st.session_state.get("customer_updated_ids"),
            )
        )
    )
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
