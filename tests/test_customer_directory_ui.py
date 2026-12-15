"""Overlay and editor-queue behavior without Streamlit."""

from __future__ import annotations

from services.customer_directory_ui import (
    apply_customer_overlay,
    begin_called_update,
    finish_update_failure,
    finish_update_success,
    locked_display_rows,
    reset_page_for_query_change,
)
from services.customer_models import CUSTOMER_VISIBLE_FIELDS, CustomerRecord


def _row(customer_id: str, called, name: str = "Ada") -> CustomerRecord:
    return CustomerRecord(
        customer_id=customer_id,
        customer_name=name,
        city="Austin",
        segment="A",
        called=called,
    )


def test_overlay_removes_row_from_not_called_and_adjusts_count():
    sql_rows = [_row("C100001", False), _row("C100002", None)]
    confirmed = {
        "C100001": {
            **_row("C100001", True).model_dump(),
            "phone": "hidden",
        }
    }
    view = apply_customer_overlay(
        sql_rows,
        3,
        page_index=0,
        page_size=2,
        search=None,
        called_filter="Not Called",
        confirmed=confirmed,
        sql_called_by_id={"C100001": False},
    )
    assert [row.customer_id for row in view.rows] == ["C100002"]
    assert view.total == 2
    assert view.page_count == 1
    assert "phone" not in view.confirmed["C100001"]
    assert set(view.confirmed["C100001"]) == set(CUSTOMER_VISIBLE_FIELDS)
    assert view.confirmed["C100001"]["called"] is True


def test_overlay_keeps_confirmed_value_on_all_and_prunes_when_sql_matches():
    kept = apply_customer_overlay(
        [_row("C100001", False)],
        1,
        page_index=0,
        page_size=100,
        search=None,
        called_filter="All",
        confirmed={"C100001": _row("C100001", True).model_dump()},
        sql_called_by_id={"C100001": False},
    )
    assert kept.rows[0].called is True
    assert kept.total == 1

    pruned = apply_customer_overlay(
        [_row("C100001", True)],
        1,
        page_index=0,
        page_size=100,
        search=None,
        called_filter="All",
        confirmed={"C100001": _row("C100001", True).model_dump()},
        sql_called_by_id={"C100001": True},
    )
    assert pruned.confirmed == {}
    assert pruned.rows[0].called is True
    assert pruned.total == 1


def test_overlay_shows_search_hit_missing_from_stale_sql():
    view = apply_customer_overlay(
        [],
        0,
        page_index=0,
        page_size=100,
        search="C100050",
        called_filter="Called",
        confirmed={"C100050": _row("C100050", True, name="North").model_dump()},
        sql_called_by_id={"C100050": False},
    )
    assert [row.customer_id for row in view.rows] == ["C100050"]
    assert view.total == 1


def test_overlay_does_not_backfill_from_the_next_page():
    view = apply_customer_overlay(
        [_row("C100001", False), _row("C100002", False)],
        4,
        page_index=0,
        page_size=2,
        search=None,
        called_filter="Not Called",
        confirmed={"C100001": _row("C100001", True).model_dump()},
        sql_called_by_id={"C100001": False},
    )
    assert [row.customer_id for row in view.rows] == ["C100002"]
    assert view.total == 3
    assert view.page_count == 2


def test_overlay_clamps_when_the_page_disappears():
    view = apply_customer_overlay(
        [_row("C100010", False)],
        1,
        page_index=2,
        page_size=100,
        search=None,
        called_filter="Not Called",
        confirmed={"C100010": _row("C100010", True).model_dump()},
        sql_called_by_id={"C100010": False},
    )
    assert view.total == 0
    assert view.page_index == 0
    assert view.needs_refetch is True
    assert view.rows == []


def test_queue_rejects_multiple_edits_and_restores_generation():
    state = {
        "customer_update_phase": None,
        "customer_editor_generation": 4,
        "customer_page_index": 3,
        "customer_error": None,
    }
    page = [
        _row("C100001", False).model_dump(),
        _row("C100002", False).model_dump(),
    ]
    outcome = begin_called_update(
        state,
        edited_rows={0: {"called": True}, 1: {"called": True}},
        page_rows=page,
    )
    assert outcome == "rejected"
    assert state["customer_update_phase"] is None
    assert state["customer_pending"] is None if "customer_pending" in state else True
    assert state["customer_editor_generation"] == 5
    assert state["customer_page_index"] == 3
    assert "one customer" in state["customer_error"]


def test_queue_then_success_and_failure():
    state = {
        "customer_update_phase": None,
        "customer_editor_generation": 0,
        "customer_cache_generation": 2,
        "customer_confirmed": {},
        "customer_error": "old",
    }
    page = [_row("C100001", None, name="Bea").model_dump()]
    assert (
        begin_called_update(
            state,
            edited_rows={0: {"called": True}},
            page_rows=page,
        )
        == "queued"
    )
    assert state["customer_pending"]["expected_called"] is None
    assert state["customer_pending"]["called"] is True
    assert "phone" not in state["customer_pending"]
    shown = locked_display_rows(state)
    assert shown[0]["called"] is True
    assert state["customer_update_phase"] == "paint"

    finish_update_success(state, _row("C100001", True, name="Bea").model_dump())
    assert state["customer_confirmed"]["C100001"]["called"] is True
    assert set(state["customer_confirmed"]["C100001"]) == set(CUSTOMER_VISIBLE_FIELDS)
    assert state["customer_cache_generation"] == 3
    assert state["customer_update_phase"] is None

    begin_called_update(
        state,
        edited_rows={0: {"called": False}},
        page_rows=[_row("C100001", True, name="Bea").model_dump()],
    )
    finish_update_failure(state, "conflict")
    assert state["customer_error"] == "conflict"
    assert state["customer_update_phase"] is None
    assert state["customer_cache_generation"] == 3
    assert state["customer_confirmed"]["C100001"]["called"] is True


def test_search_change_resets_page_unless_locked():
    state = {"customer_page_index": 4, "customer_editor_generation": 1}
    reset_page_for_query_change(state)
    assert state["customer_page_index"] == 0
    assert state["customer_editor_generation"] == 2

    state["customer_update_phase"] = "execute"
    state["customer_page_index"] = 4
    reset_page_for_query_change(state)
    assert state["customer_page_index"] == 4
