"""Overlay and editor-queue behavior without Streamlit."""

from __future__ import annotations

import threading

from services.customer_directory_ui import (
    UPDATED_STATUS_TEXT,
    UPDATE_STATUS_TEXT,
    apply_customer_overlay,
    apply_update_status,
    begin_called_update,
    bulk_toggle_called_edits,
    called_edits_from_selection,
    change_directory_page,
    conflict_already_has_called,
    finish_update_failure,
    finish_update_success,
    has_unsaved_called_edits,
    locked_display_rows,
    note_update_success,
    page_all_called,
    refresh_directory,
    reset_page_for_query_change,
    run_shared_update,
    _shared_update_guard,
    _shared_updates,
)
from services.customer_errors import CustomerConcurrencyConflictError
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


def test_queue_accepts_every_changed_called_checkbox():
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
    assert outcome == "queued"
    assert [item["customer_id"] for item in state["customer_pending"]] == [
        "C100001",
        "C100002",
    ]
    assert state["customer_editor_generation"] == 4
    assert state["customer_page_index"] == 3
    assert state["customer_error"] is None
    shown = locked_display_rows(state)
    assert [row["called"] for row in shown] == [True, True]
    marked = apply_update_status(shown, state["customer_pending"])
    assert [row["status"] for row in marked] == [
        UPDATE_STATUS_TEXT,
        UPDATE_STATUS_TEXT,
    ]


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
    assert state["customer_pending"][0]["expected_called"] is None
    assert state["customer_pending"][0]["called"] is True
    assert "phone" not in state["customer_pending"][0]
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


def test_update_status_marks_only_the_pending_customer():
    page = [
        _row("C100001", False).model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
        _row("C100003", True, name="Cara").model_dump(),
    ]
    pending = {"customer_id": "C100002", "called": True}
    marked = apply_update_status(page, pending)
    assert [row["status"] for row in marked] == ["", UPDATE_STATUS_TEXT, ""]
    assert marked[1]["called"] is False
    assert marked[1]["customer_name"] == "Bea"
    assert marked[2]["called"] is True
    assert "status" not in page[1]


def test_success_clears_pending_status_and_shows_confirmed_called():
    state = {
        "customer_update_phase": None,
        "customer_editor_generation": 1,
        "customer_cache_generation": 0,
        "customer_confirmed": {},
        "customer_error": None,
    }
    page = [
        _row("C100001", False).model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
    ]
    begin_called_update(state, edited_rows={1: {"called": True}}, page_rows=page)
    shown = apply_update_status(locked_display_rows(state), state["customer_pending"])
    assert [row["status"] for row in shown] == ["", UPDATE_STATUS_TEXT]
    assert shown[1]["called"] is True
    assert shown[0]["called"] is False

    finish_update_success(state, _row("C100002", True, name="Bea").model_dump())
    cleared = apply_update_status(
        [state["customer_confirmed"]["C100002"]],
        state["customer_pending"],
    )
    assert cleared[0]["status"] == ""
    assert cleared[0]["called"] is True
    assert state["customer_pending"] is None
    assert state["customer_editor_generation"] == 1


def test_completed_edit_does_not_block_the_next_customer():
    state = {
        "customer_update_phase": None,
        "customer_editor_generation": 1,
        "customer_cache_generation": 0,
        "customer_confirmed": {},
        "customer_error": None,
    }
    page = [
        _row("C100001", True, name="Ada").model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
    ]
    outcome = begin_called_update(
        state,
        edited_rows={0: {"called": True}, 1: {"called": True}},
        page_rows=page,
    )
    assert outcome == "queued"
    assert state["customer_pending"][0]["customer_id"] == "C100002"
    assert state["customer_editor_generation"] == 1


def test_failure_clears_status_and_restores_original_called():
    state = {
        "customer_update_phase": None,
        "customer_editor_generation": 4,
        "customer_cache_generation": 0,
        "customer_confirmed": {},
        "customer_error": None,
    }
    page = [
        _row("C100001", False, name="Ada").model_dump(),
        _row("C100002", True, name="Bea").model_dump(),
    ]
    begin_called_update(state, edited_rows={0: {"called": True}}, page_rows=page)
    finish_update_failure(state, "conflict")
    restored = apply_update_status(page, state["customer_pending"])
    assert [row["status"] for row in restored] == ["", ""]
    assert restored[0]["called"] is False
    assert restored[1]["called"] is True
    assert state["customer_error"] == "conflict"
    assert state["customer_update_phase"] is None
    assert state["customer_editor_generation"] == 5
    assert state["customer_cache_generation"] == 0


def _session() -> dict:
    return {
        "customer_update_phase": None,
        "customer_editor_generation": 0,
        "customer_cache_generation": 0,
        "customer_confirmed": {},
        "customer_updated_ids": set(),
        "customer_error": None,
        "customer_page_index": 0,
    }


def test_successful_updates_accumulate_until_the_view_changes():
    state = _session()
    page = [
        _row("C100001", False, name="Ada").model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
        _row("C100003", False, name="Cara").model_dump(),
    ]
    begin_called_update(state, edited_rows={0: {"called": True}}, page_rows=page)
    finish_update_success(state, _row("C100001", True, name="Ada").model_dump())
    page[0]["called"] = True
    begin_called_update(state, edited_rows={1: {"called": True}}, page_rows=page)
    in_flight = apply_update_status(
        locked_display_rows(state),
        state["customer_pending"],
        state["customer_updated_ids"],
    )
    assert [row["status"] for row in in_flight] == [
        UPDATED_STATUS_TEXT,
        UPDATE_STATUS_TEXT,
        "",
    ]
    finish_update_success(state, _row("C100002", True, name="Bea").model_dump())
    page[1]["called"] = True
    shown = apply_update_status(page, None, state["customer_updated_ids"])
    assert [row["status"] for row in shown] == [
        UPDATED_STATUS_TEXT,
        UPDATED_STATUS_TEXT,
        "",
    ]
    assert state["customer_updated_ids"] == {"C100001", "C100002"}

    reset_page_for_query_change(state)
    assert state["customer_updated_ids"] == set()
    assert apply_update_status(page, None, state["customer_updated_ids"])[0]["status"] == ""


def test_page_change_and_refresh_clear_successful_updates():
    state = _session()
    state["customer_updated_ids"] = {"C100001", "C100002"}
    state["customer_page_index"] = 1
    change_directory_page(state, 2)
    assert state["customer_page_index"] == 2
    assert state["customer_updated_ids"] == set()

    state["customer_updated_ids"] = {"C100003"}
    state["customer_cache_generation"] = 4
    refresh_directory(state)
    assert state["customer_updated_ids"] == set()
    assert state["customer_page_index"] == 2
    assert state["customer_cache_generation"] == 5


def test_unsaved_called_edits_ignore_values_already_on_screen():
    page = [
        _row("C100001", True, name="Ada").model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
    ]
    assert has_unsaved_called_edits(
        {0: {"called": True}, 1: {"called": True}},
        page,
    )
    assert not has_unsaved_called_edits({0: {"called": True}}, page)


def test_selection_becomes_called_edits_for_the_page():
    page = [
        _row("C100001", True, name="Ada").model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
        _row("C100003", None, name="Cara").model_dump(),
    ]
    checked = called_edits_from_selection(page, {0, 1, 2})
    assert 0 not in checked
    assert checked[1]["called"] is True
    assert checked[2]["called"] is True

    cleared = called_edits_from_selection(page, set())
    assert cleared == {0: {"called": False}}

    one = called_edits_from_selection(page, {0, 1})
    assert one == {1: {"called": True}}


def test_bulk_check_selects_the_page_then_clears_it():
    page = [
        _row("C100001", True, name="Ada").model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
        _row("C100003", None, name="Cara").model_dump(),
    ]
    assert page_all_called(page) is False
    checked = bulk_toggle_called_edits(page)
    assert "called" not in checked.get(0, {})
    assert checked[1]["called"] is True
    assert checked[2]["called"] is True
    assert page_all_called(page, checked) is True
    assert has_unsaved_called_edits(checked, page) is True

    cleared = bulk_toggle_called_edits(page, checked)
    assert cleared == {0: {"called": False}}
    assert page_all_called(page, cleared) is False
    assert has_unsaved_called_edits(cleared, page) is True


def test_batch_keeps_rows_saved_before_a_failure():
    state = _session()
    page = [
        _row("C100001", False, name="Ada").model_dump(),
        _row("C100002", False, name="Bea").model_dump(),
    ]
    begin_called_update(
        state,
        edited_rows={0: {"called": True}, 1: {"called": True}},
        page_rows=page,
    )
    note_update_success(state, _row("C100001", True, name="Ada").model_dump())
    finish_update_failure(state, "conflict")
    assert state["customer_updated_ids"] == {"C100001"}
    assert state["customer_confirmed"]["C100001"]["called"] is True
    assert state["customer_update_phase"] is None
    assert state["customer_pending"] is None
    assert state["customer_editor_generation"] == 1


def test_failed_update_does_not_join_successful_ids():
    state = _session()
    state["customer_updated_ids"] = {"C100002"}
    page = [
        _row("C100001", False, name="Ada").model_dump(),
        _row("C100002", True, name="Bea").model_dump(),
    ]
    begin_called_update(state, edited_rows={0: {"called": True}}, page_rows=page)
    finish_update_failure(state, "conflict")
    shown = apply_update_status(page, None, state["customer_updated_ids"])
    assert shown[0]["status"] == ""
    assert shown[0]["called"] is False
    assert shown[1]["status"] == UPDATED_STATUS_TEXT
    assert state["customer_updated_ids"] == {"C100002"}


def test_duplicate_called_update_runs_once():
    calls = {"count": 0}
    started = threading.Event()
    release = threading.Event()
    key = ("C100011", False, True)

    def write():
        calls["count"] += 1
        started.set()
        assert release.wait(timeout=5)
        return "stored"

    boxes: list[dict] = [{}, {}]

    def worker(box: dict) -> None:
        box["result"] = run_shared_update(key, write)

    first = threading.Thread(target=worker, args=(boxes[0],))
    second = threading.Thread(target=worker, args=(boxes[1],))
    first.start()
    assert started.wait(timeout=5)
    second.start()
    joined = False
    for _ in range(100):
        with _shared_update_guard:
            shared = _shared_updates.get(key)
            joined = shared is not None and shared.waiters == 1
        if joined:
            break
        threading.Event().wait(0.02)
    assert joined
    release.set()
    first.join(timeout=5)
    second.join(timeout=5)
    assert calls["count"] == 1
    assert boxes[0]["result"].value == "stored"
    assert boxes[1]["result"].value == "stored"
    assert boxes[0]["result"].error is None
    assert boxes[1]["result"].error is None


def test_duplicate_called_update_shares_one_failure():
    calls = {"count": 0}
    started = threading.Event()
    release = threading.Event()
    key = ("C100012", False, True)

    def write():
        calls["count"] += 1
        started.set()
        assert release.wait(timeout=5)
        raise CustomerConcurrencyConflictError(
            "C100012",
            expected_called=False,
            actual_called=False,
        )

    boxes: list[dict] = [{}, {}]

    def worker(box: dict) -> None:
        box["result"] = run_shared_update(key, write)

    first = threading.Thread(target=worker, args=(boxes[0],))
    second = threading.Thread(target=worker, args=(boxes[1],))
    first.start()
    assert started.wait(timeout=5)
    second.start()
    joined = False
    for _ in range(100):
        with _shared_update_guard:
            shared = _shared_updates.get(key)
            joined = shared is not None and shared.waiters == 1
        if joined:
            break
        threading.Event().wait(0.02)
    assert joined
    release.set()
    first.join(timeout=5)
    second.join(timeout=5)
    assert calls["count"] == 1
    assert boxes[0]["result"].error is boxes[1]["result"].error
    assert isinstance(boxes[0]["result"].error, CustomerConcurrencyConflictError)


def test_conflict_with_the_requested_value_is_already_applied():
    stored = CustomerConcurrencyConflictError(
        "C100011",
        expected_called=False,
        actual_called=True,
    )
    assert conflict_already_has_called(stored, True) is True
    other = CustomerConcurrencyConflictError(
        "C100011",
        expected_called=False,
        actual_called=False,
    )
    assert conflict_already_has_called(other, True) is False


def test_search_change_resets_page_unless_locked():
    state = {"customer_page_index": 4, "customer_editor_generation": 1}
    reset_page_for_query_change(state)
    assert state["customer_page_index"] == 0
    assert state["customer_editor_generation"] == 2

    state["customer_update_phase"] = "execute"
    state["customer_page_index"] = 4
    reset_page_for_query_change(state)
    assert state["customer_page_index"] == 4
