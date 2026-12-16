"""Pure customer directory state: editor queue and SQL overlay.

No Streamlit import. Hidden customer fields are not stored.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Callable, Mapping, MutableMapping, Optional

from services.customer_models import (
    CALLED_FILTERS,
    CUSTOMER_VISIBLE_FIELDS,
    CustomerRecord,
    called_equal,
    normalize_called,
)


def called_matches_filter(called: Optional[bool], called_filter: str) -> bool:
    if called_filter not in CALLED_FILTERS:
        raise ValueError(
            f"called_filter must be one of: {', '.join(CALLED_FILTERS)}"
        )
    value = normalize_called(called)
    if called_filter == "All":
        return True
    if called_filter == "Called":
        return value is True
    return value is not True


def matches_search(row: CustomerRecord, search: Optional[str]) -> bool:
    if search is None or not search.strip():
        return True
    term = search.strip().casefold()
    return term in row.customer_name.casefold() or term in row.customer_id.casefold()


def record_from_mapping(row: Mapping[str, Any]) -> CustomerRecord:
    return CustomerRecord(
        customer_id=str(row["customer_id"]),
        customer_name=row.get("customer_name"),
        city=row.get("city"),
        segment=row.get("segment"),
        called=row.get("called"),
    )


def visible_payload(record: CustomerRecord) -> dict[str, Any]:
    """Session payload. Only the five directory fields."""
    payload = {
        "customer_id": record.customer_id,
        "customer_name": record.customer_name,
        "city": record.city,
        "segment": record.segment,
        "called": record.called,
    }
    if set(payload) != set(CUSTOMER_VISIBLE_FIELDS):
        raise RuntimeError("visible customer payload drifted")
    return payload


@dataclass
class CustomerPageView:
    rows: list[CustomerRecord]
    total: int
    page_index: int
    page_count: int
    needs_refetch: bool
    confirmed: dict[str, dict[str, Any]]


def apply_customer_overlay(
    sql_rows: list[CustomerRecord],
    sql_total: int,
    *,
    page_index: int,
    page_size: int,
    search: Optional[str],
    called_filter: str,
    confirmed: Mapping[str, Mapping[str, Any]],
    sql_called_by_id: Mapping[str, Optional[bool]],
) -> CustomerPageView:
    """Apply confirmed called values on top of one SQL page.

    Rows that no longer match the active filter are removed and are not
    replaced from the next page. Counts change immediately. A confirmed row
    is pruned once SQL reports the same called value.
    """
    if page_size < 1:
        raise ValueError("page_size must be >= 1")
    if page_index < 0:
        raise ValueError("page_index must be >= 0")

    remaining: dict[str, CustomerRecord] = {}
    for customer_id, raw in confirmed.items():
        record = record_from_mapping(raw)
        if customer_id in sql_called_by_id and called_equal(
            sql_called_by_id[customer_id], record.called
        ):
            continue
        remaining[record.customer_id] = record

    delta = 0
    for record in remaining.values():
        if not matches_search(record, search):
            continue
        if record.customer_id in sql_called_by_id:
            sql_in = called_matches_filter(
                sql_called_by_id[record.customer_id], called_filter
            )
        else:
            sql_in = False
        confirmed_in = called_matches_filter(record.called, called_filter)
        if sql_in and not confirmed_in:
            delta -= 1
        elif confirmed_in and not sql_in:
            delta += 1

    total = max(0, int(sql_total) + delta)
    if total == 0:
        page_count = 1
        clamped = 0
    else:
        page_count = (total + page_size - 1) // page_size
        clamped = min(page_index, page_count - 1)
    needs_refetch = clamped != page_index

    visible: list[CustomerRecord] = []
    if not needs_refetch:
        present: set[str] = set()
        for row in sql_rows:
            present.add(row.customer_id)
            confirmed_row = remaining.get(row.customer_id)
            if confirmed_row is None:
                visible.append(row)
                continue
            if not called_matches_filter(confirmed_row.called, called_filter):
                continue
            visible.append(confirmed_row)

        is_last = clamped >= page_count - 1
        for record in remaining.values():
            if record.customer_id in present:
                continue
            if not matches_search(record, search):
                continue
            if not called_matches_filter(record.called, called_filter):
                continue
            if _belongs_on_page(
                record.customer_id,
                sql_rows,
                page_index=clamped,
                is_last=is_last,
            ):
                visible.append(record)
        visible.sort(key=lambda row: row.customer_id)

    stored = {row.customer_id: visible_payload(row) for row in remaining.values()}
    return CustomerPageView(
        rows=visible,
        total=total,
        page_index=clamped,
        page_count=page_count,
        needs_refetch=needs_refetch,
        confirmed=stored,
    )


def _belongs_on_page(
    customer_id: str,
    sql_rows: list[CustomerRecord],
    *,
    page_index: int,
    is_last: bool,
) -> bool:
    if not sql_rows:
        return page_index == 0
    first = sql_rows[0].customer_id
    last = sql_rows[-1].customer_id
    if first <= customer_id <= last:
        return True
    if page_index == 0 and customer_id < first:
        return True
    if is_last and customer_id > last:
        return True
    return False


def editor_is_locked(state: Mapping[str, Any]) -> bool:
    return state.get("customer_update_phase") in {"paint", "execute"}


def reset_page_for_query_change(state: MutableMapping[str, Any]) -> None:
    """Search and filter changes start again at page zero."""
    if editor_is_locked(state):
        return
    state["customer_page_index"] = 0
    state["customer_editor_generation"] = int(
        state.get("customer_editor_generation") or 0
    ) + 1
    clear_successful_updates(state)


def has_unsaved_called_edits(
    edited_rows: Mapping[Any, Mapping[str, Any]],
    page_rows: list[Mapping[str, Any]],
) -> bool:
    """True when the grid has Called changes that have not been written."""
    return bool(
        _edits_that_change_called(_normalize_edited_rows(edited_rows), page_rows)
    )


def begin_called_update(
    state: MutableMapping[str, Any],
    *,
    edited_rows: Mapping[Any, Mapping[str, Any]],
    page_rows: list[Mapping[str, Any]],
) -> str:
    """Queue every Called change on the page.

    Returns ``queued``, ``rejected``, ``busy``, or ``ignored``.
    """
    if editor_is_locked(state):
        return "busy"
    normalized = _edits_that_change_called(
        _normalize_edited_rows(edited_rows),
        page_rows,
    )
    if not normalized:
        return "ignored"
    pending: list[dict[str, Any]] = []
    for position in sorted(normalized):
        changes = normalized[position]
        if set(changes) != {"called"}:
            _reject_batch(state)
            return "rejected"
        if position < 0 or position >= len(page_rows):
            _reject_batch(state)
            return "rejected"
        original = record_from_mapping(page_rows[position])
        requested = normalize_called(changes["called"])
        if requested is None or not isinstance(requested, bool):
            _reject_batch(state)
            return "rejected"
        if called_equal(original.called, requested):
            continue
        pending.append(
            {
                **visible_payload(original),
                "expected_called": original.called,
                "called": requested,
            }
        )
    if not pending:
        return "ignored"
    state["customer_pending"] = pending
    state["customer_locked_rows"] = [
        visible_payload(record_from_mapping(row)) for row in page_rows
    ]
    state["customer_update_phase"] = "paint"
    state["customer_error"] = None
    return "queued"


UPDATE_STATUS_TEXT = "Updating…"
UPDATED_STATUS_TEXT = "Updated ✓"


def clear_successful_updates(state: MutableMapping[str, Any]) -> None:
    """Drop session success markers. Does not write to the database."""
    state["customer_updated_ids"] = set()


def change_directory_page(state: MutableMapping[str, Any], page_index: int) -> None:
    """Move to another page and drop success markers from the previous page."""
    if editor_is_locked(state):
        return
    state["customer_page_index"] = int(page_index)
    state["customer_editor_generation"] = int(
        state.get("customer_editor_generation") or 0
    ) + 1
    clear_successful_updates(state)


def refresh_directory(state: MutableMapping[str, Any]) -> None:
    """Reload the current page. Success markers belong to the old view."""
    if editor_is_locked(state):
        return
    state["customer_editor_generation"] = int(
        state.get("customer_editor_generation") or 0
    ) + 1
    state["customer_cache_generation"] = int(
        state.get("customer_cache_generation") or 0
    ) + 1
    clear_successful_updates(state)


def _pending_items(pending: Mapping[str, Any] | list[Mapping[str, Any]] | None) -> list[Mapping[str, Any]]:
    if not pending:
        return []
    if isinstance(pending, Mapping):
        return [pending]
    return [item for item in pending if isinstance(item, Mapping)]


def apply_update_status(
    rows: list[Mapping[str, Any]],
    pending: Mapping[str, Any] | list[Mapping[str, Any]] | None,
    updated_ids: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Mark in-flight customers and every successful update still in session."""
    pending_ids = {
        item.get("customer_id")
        for item in _pending_items(pending)
        if item.get("customer_id")
    }
    succeeded = set(updated_ids or ())
    marked: list[dict[str, Any]] = []
    for raw in rows:
        row = dict(raw)
        customer_id = row.get("customer_id")
        row.pop("status", None)
        if customer_id in pending_ids:
            row["status"] = UPDATE_STATUS_TEXT
        elif customer_id in succeeded:
            row["status"] = UPDATED_STATUS_TEXT
        else:
            row["status"] = ""
        marked.append(row)
    return marked


def locked_display_rows(state: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Page snapshot with each queued Called value shown on its row."""
    pending_called = {
        item.get("customer_id"): item.get("called")
        for item in _pending_items(state.get("customer_pending"))
    }
    rows: list[dict[str, Any]] = []
    for raw in state.get("customer_locked_rows") or []:
        row = dict(raw)
        customer_id = row.get("customer_id")
        if customer_id in pending_called:
            row["called"] = pending_called[customer_id]
        rows.append(row)
    return rows


def mark_update_painted(state: MutableMapping[str, Any]) -> None:
    if state.get("customer_update_phase") == "paint":
        state["customer_update_phase"] = "execute"


def note_update_success(
    state: MutableMapping[str, Any],
    confirmed_row: Mapping[str, Any],
) -> None:
    """Remember one saved row without ending the rest of the batch."""
    record = record_from_mapping(confirmed_row)
    confirmed = dict(state.get("customer_confirmed") or {})
    confirmed[record.customer_id] = visible_payload(record)
    state["customer_confirmed"] = confirmed
    updated = set(state.get("customer_updated_ids") or ())
    updated.add(record.customer_id)
    state["customer_updated_ids"] = updated


def finish_update_success(
    state: MutableMapping[str, Any],
    confirmed_row: Mapping[str, Any],
) -> None:
    note_update_success(state, confirmed_row)
    # Keep the editor key stable so the grid scroll position survives the write.
    complete_called_batch(state)


def complete_called_batch(state: MutableMapping[str, Any]) -> None:
    """Close a finished batch and reload the page once."""
    _clear_update(state, reset_editor=False)
    state["customer_cache_generation"] = int(
        state.get("customer_cache_generation") or 0
    ) + 1


def finish_update_failure(state: MutableMapping[str, Any], message: str) -> None:
    state["customer_error"] = message
    _clear_update(state, reset_editor=True)


def conflict_already_has_called(exc: BaseException, requested_called: bool) -> bool:
    """True when the row already holds the Called value this update wanted.

    A second write of the same click loses the Delta race after the first
    commit. That is not a conflicting edit, and the checkbox must stay.
    """
    if type(exc).__name__ != "CustomerConcurrencyConflictError":
        return False
    return called_equal(getattr(exc, "actual_called", None), requested_called)


@dataclass
class _SharedUpdate:
    event: threading.Event
    waiters: int = 0
    done: bool = False
    value: Any = None
    error: BaseException | None = None


_shared_updates: dict[tuple[Any, ...], _SharedUpdate] = {}
_shared_update_guard = threading.Lock()


@dataclass
class SharedUpdateResult:
    value: Any = None
    error: BaseException | None = None


def run_shared_update(
    key: tuple[Any, ...],
    operation: Callable[[], Any],
) -> SharedUpdateResult:
    """Run one identical Called update even if two sessions start it together.

    The waiting caller receives the leader's result and does not merge again.
    """
    with _shared_update_guard:
        shared = _shared_updates.get(key)
        if shared is None or shared.done:
            shared = _SharedUpdate(event=threading.Event())
            _shared_updates[key] = shared
            leader = True
        else:
            shared.waiters += 1
            leader = False
    if not leader:
        shared.event.wait()
        result = SharedUpdateResult(value=shared.value, error=shared.error)
        _release_shared_update(key, shared, is_waiter=True)
        return result
    try:
        shared.value = operation()
    except Exception as exc:
        shared.error = exc
    finally:
        shared.done = True
        shared.event.set()
        _release_shared_update(key, shared, is_waiter=False)
    return SharedUpdateResult(value=shared.value, error=shared.error)


def _release_shared_update(
    key: tuple[Any, ...],
    shared: _SharedUpdate,
    *,
    is_waiter: bool,
) -> None:
    with _shared_update_guard:
        if is_waiter and shared.waiters > 0:
            shared.waiters -= 1
        if (
            shared.done
            and shared.waiters == 0
            and _shared_updates.get(key) is shared
        ):
            _shared_updates.pop(key, None)


def _clear_update(state: MutableMapping[str, Any], *, reset_editor: bool) -> None:
    state["customer_update_phase"] = None
    state["customer_pending"] = None
    state["customer_locked_rows"] = None
    if reset_editor:
        state["customer_editor_generation"] = int(
            state.get("customer_editor_generation") or 0
        ) + 1


def _edits_that_change_called(
    edited_rows: Mapping[int, Mapping[str, Any]],
    page_rows: list[Mapping[str, Any]],
) -> dict[int, dict[str, Any]]:
    """Drop Called edits that already match the checkbox on screen.

    A finished update leaves that edit in the data editor. Keeping the same
    editor key preserves scroll position, so the next click must not be
    treated as a second simultaneous edit.
    """
    effective: dict[int, dict[str, Any]] = {}
    for position, changes in edited_rows.items():
        if not _called_edit_matches_display(changes, position, page_rows):
            effective[position] = dict(changes)
    return effective


def _called_edit_matches_display(
    changes: Mapping[str, Any],
    position: int,
    page_rows: list[Mapping[str, Any]],
) -> bool:
    if set(changes) != {"called"}:
        return False
    if position < 0 or position >= len(page_rows):
        return False
    requested = normalize_called(changes.get("called"))
    if not isinstance(requested, bool):
        return False
    shown = normalize_called(record_from_mapping(page_rows[position]).called)
    if shown is None:
        shown = False
    return requested is shown


def _reject_batch(state: MutableMapping[str, Any]) -> None:
    state["customer_error"] = (
        "Only the Called column can be updated. The page was restored."
    )
    state["customer_editor_generation"] = int(
        state.get("customer_editor_generation") or 0
    ) + 1


def _normalize_edited_rows(
    edited_rows: Mapping[Any, Mapping[str, Any]],
) -> dict[int, dict[str, Any]]:
    normalized: dict[int, dict[str, Any]] = {}
    for key, changes in edited_rows.items():
        normalized[int(key)] = dict(changes)
    return normalized


def called_edits_from_selection(
    page_rows: list[Mapping[str, Any]],
    selected_positions: set[int],
) -> dict[int, dict[str, Any]]:
    """Called edits for the rows whose selection differs from the saved value.

    A selected row means Called. This matches the grid's header checkbox:
    select all, or clear all.
    """
    edits: dict[int, dict[str, Any]] = {}
    for index, row in enumerate(page_rows):
        desired = index in selected_positions
        base = normalize_called(row.get("called"))
        base_shown = False if base is None else bool(base)
        if desired is not base_shown:
            edits[index] = {"called": desired}
    return edits


def _shown_called(row: Mapping[str, Any], changes: Mapping[str, Any] | None) -> bool:
    """Called value on screen. An unsaved edit wins; a blank value is unchecked."""
    if changes is not None and "called" in changes:
        return bool(changes.get("called"))
    value = normalize_called(row.get("called"))
    return False if value is None else bool(value)


def page_all_called(
    page_rows: list[Mapping[str, Any]],
    edited_rows: Mapping[Any, Mapping[str, Any]] | None = None,
) -> bool:
    """True when every row on the page is checked, including unsaved edits."""
    if not page_rows:
        return False
    edits = _normalize_edited_rows(edited_rows or {})
    return all(_shown_called(row, edits.get(index)) for index, row in enumerate(page_rows))


def bulk_toggle_called_edits(
    page_rows: list[Mapping[str, Any]],
    edited_rows: Mapping[Any, Mapping[str, Any]] | None = None,
) -> dict[int, dict[str, Any]]:
    """Check every row on the page, or uncheck them when they are already all checked.

    The result is the data editor's edited rows. Rows that already show the
    target value do not keep a Called edit. Nothing is written.
    """
    edits = _normalize_edited_rows(edited_rows or {})
    target = not page_all_called(page_rows, edits)
    updated: dict[int, dict[str, Any]] = {}
    for index, row in enumerate(page_rows):
        changes = dict(edits.get(index) or {})
        base = normalize_called(row.get("called"))
        base_shown = False if base is None else bool(base)
        if target is base_shown:
            changes.pop("called", None)
        else:
            changes["called"] = target
        if changes:
            updated[index] = changes
    return updated
