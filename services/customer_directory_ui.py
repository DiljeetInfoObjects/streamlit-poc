"""Pure customer directory state: editor queue and SQL overlay.

No Streamlit import. Hidden customer fields are not stored.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, MutableMapping, Optional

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


def begin_called_update(
    state: MutableMapping[str, Any],
    *,
    edited_rows: Mapping[Any, Mapping[str, Any]],
    page_rows: list[Mapping[str, Any]],
) -> str:
    """Queue one Called edit, or reject a multi-row edit batch.

    Returns ``queued``, ``rejected``, ``busy``, or ``ignored``.
    """
    if editor_is_locked(state):
        return "busy"
    normalized = _normalize_edited_rows(edited_rows)
    if not normalized:
        return "ignored"
    if len(normalized) != 1:
        _reject_batch(state)
        return "rejected"
    position, changes = next(iter(normalized.items()))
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
        return "ignored"
    state["customer_pending"] = {
        **visible_payload(original),
        "expected_called": original.called,
        "called": requested,
    }
    state["customer_locked_rows"] = [
        visible_payload(record_from_mapping(row)) for row in page_rows
    ]
    state["customer_update_phase"] = "paint"
    state["customer_error"] = None
    return "queued"


def locked_display_rows(state: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Page snapshot with the pending Called value shown on the edited row."""
    pending = state.get("customer_pending") or {}
    rows: list[dict[str, Any]] = []
    for raw in state.get("customer_locked_rows") or []:
        row = dict(raw)
        if row.get("customer_id") == pending.get("customer_id"):
            row["called"] = pending.get("called")
        rows.append(row)
    return rows


def mark_update_painted(state: MutableMapping[str, Any]) -> None:
    if state.get("customer_update_phase") == "paint":
        state["customer_update_phase"] = "execute"


def finish_update_success(
    state: MutableMapping[str, Any],
    confirmed_row: Mapping[str, Any],
) -> None:
    record = record_from_mapping(confirmed_row)
    confirmed = dict(state.get("customer_confirmed") or {})
    confirmed[record.customer_id] = visible_payload(record)
    state["customer_confirmed"] = confirmed
    _clear_update(state)
    state["customer_cache_generation"] = int(
        state.get("customer_cache_generation") or 0
    ) + 1


def finish_update_failure(state: MutableMapping[str, Any], message: str) -> None:
    state["customer_error"] = message
    _clear_update(state)


def _clear_update(state: MutableMapping[str, Any]) -> None:
    state["customer_update_phase"] = None
    state["customer_pending"] = None
    state["customer_locked_rows"] = None
    state["customer_editor_generation"] = int(
        state.get("customer_editor_generation") or 0
    ) + 1


def _reject_batch(state: MutableMapping[str, Any]) -> None:
    state["customer_error"] = (
        "Change one customer at a time. The page was restored."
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
