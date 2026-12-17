"""delta-rs 1.7.0 called-only updates, including a real concurrent MERGE."""

from __future__ import annotations

import threading
from datetime import datetime
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from config.settings import Settings
from services.customer_errors import CustomerConcurrencyConflictError
from services.customer_models import CustomerRecord
from services.fabric_delta_write import (
    DeltaCommitConflictError,
    DeltaCommitUncertainError,
    FabricDeltaWriteService,
)
from services.repositories.errors import WriteStateUnknownError
from services.repositories.fabric_customer_repository import FabricCustomerRepository


def _settings() -> Settings:
    return Settings(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="tenant",
        FABRIC_WORKSPACE_ID="ws-guid",
        FABRIC_LAKEHOUSE_ID="lh-guid",
        FABRIC_SCHEMA="dbo",
        FABRIC_CUSTOMERS_TABLE="customers_poc",
        FABRIC_SQL_SERVER="s.datawarehouse.fabric.microsoft.com",
        FABRIC_SQL_DATABASE="POC",
    )


def _customer_table(called) -> pa.Table:
    created = datetime(2024, 6, 1, 12, 0, 0)
    return pa.table(
        {
            "customer_id": pa.array(["C100001", "C100002"], type=pa.string()),
            "customer_name": pa.array(["Ada", "Bea"], type=pa.string()),
            "city": pa.array(["Austin", "Boston"], type=pa.string()),
            "segment": pa.array(["A", "B"], type=pa.string()),
            "called": pa.array(called, type=pa.bool_()),
            "phone": pa.array(["555-0100", "555-0199"], type=pa.string()),
            "email": pa.array(["ada@example.com", "bea@example.com"], type=pa.string()),
            "address": pa.array(["1 Main", "2 Main"], type=pa.string()),
            "annual_revenue": pa.array([10.5, 20.5], type=pa.float64()),
            "created_at": pa.array([created, created], type=pa.timestamp("us")),
        }
    )


def _write_table(path, called) -> int:
    write_deltalake(str(path), _customer_table(called), mode="overwrite")
    return int(DeltaTable(str(path)).version())


def _service(path) -> FabricDeltaWriteService:
    def factory(uri, options):
        _ = (uri, options)
        return DeltaTable(str(path))

    return FabricDeltaWriteService(
        _settings(),
        token_provider=lambda: "token",
        delta_table_factory=factory,
    )


def _row(path, customer_id: str) -> dict:
    table = DeltaTable(str(path))
    rows = table.to_pyarrow_table(
        filters=[("customer_id", "=", customer_id)],
        engine="datafusion",
    ).to_pylist()
    assert len(rows) == 1
    return rows[0]


def test_update_called_writes_only_called_and_reads_it_back(tmp_path):
    path = tmp_path / "customers"
    version = _write_table(path, [False, None])
    svc = _service(path)
    confirmed = svc.update_customer_called(
        "C100001", expected_called=False, called=True
    )
    assert confirmed.called is True
    assert set(confirmed.model_dump()) == {
        "customer_id",
        "customer_name",
        "city",
        "segment",
        "called",
    }
    stored = _row(path, "C100001")
    assert stored["called"] is True
    assert stored["phone"] == "555-0100"
    assert stored["email"] == "ada@example.com"
    assert stored["address"] == "1 Main"
    assert stored["annual_revenue"] == 10.5
    assert stored["created_at"] == datetime(2024, 6, 1, 12, 0, 0)
    assert stored["customer_name"] == "Ada"
    other = _row(path, "C100002")
    assert other["called"] is None
    assert other["phone"] == "555-0199"
    assert int(DeltaTable(str(path)).version()) == version + 1


def test_null_expected_called_uses_is_null_predicate(tmp_path):
    path = tmp_path / "customers"
    _write_table(path, [False, None])
    seen: list[str] = []

    def factory(uri, options):
        _ = (uri, options)
        table = DeltaTable(str(path))
        original = table.merge

        def merge(*args, **kwargs):
            seen.append(kwargs["predicate"])
            assert set(kwargs["source"].column_names) == {"customer_id", "called"}
            return original(*args, **kwargs)

        table.merge = merge
        return table

    svc = FabricDeltaWriteService(
        _settings(),
        token_provider=lambda: "token",
        delta_table_factory=factory,
    )
    confirmed = svc.update_customer_called(
        "C100002", expected_called=None, called=True
    )
    assert confirmed.called is True
    assert seen == ["t.customer_id = s.customer_id AND t.called IS NULL"]
    assert _row(path, "C100002")["phone"] == "555-0199"


def test_stale_expected_called_conflicts_without_a_second_commit(tmp_path):
    path = tmp_path / "customers"
    version = _write_table(path, [False, False])
    svc = _service(path)
    svc.update_customer_called("C100001", expected_called=False, called=True)
    after_first = int(DeltaTable(str(path)).version())
    with pytest.raises(CustomerConcurrencyConflictError) as caught:
        svc.update_customer_called("C100001", expected_called=False, called=False)
    assert caught.value.actual_called is True
    assert int(DeltaTable(str(path)).version()) == after_first == version + 1


def test_two_concurrent_updates_commit_once_and_do_not_retry(tmp_path):
    """delta-rs 1.7.0: overlapping MERGE on the same row, one commit wins.

    The losing writer raises CommitFailedError. This test barriers inside
    merge() so both writers snapshot the old called value first. The service
    must not issue another merge for the loser.
    """
    path = tmp_path / "customers"
    version = _write_table(path, [False, False])
    barrier = threading.Barrier(2, timeout=20)
    merge_calls = {"count": 0}
    lock = threading.Lock()

    def factory(uri, options):
        _ = (uri, options)
        table = DeltaTable(str(path))
        original = table.merge

        def merge(*args, **kwargs):
            source = kwargs["source"]
            assert set(source.column_names) == {"customer_id", "called"}
            assert kwargs["predicate"] == (
                "t.customer_id = s.customer_id AND t.called = false"
            )
            with lock:
                merge_calls["count"] += 1
            barrier.wait()
            return original(*args, **kwargs)

        table.merge = merge
        return table

    def worker(box: dict) -> None:
        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "token",
            delta_table_factory=factory,
        )
        try:
            box["result"] = svc.update_customer_called(
                "C100001", expected_called=False, called=True
            )
            box["error"] = None
        except Exception as exc:  # noqa: BLE001
            box["result"] = None
            box["error"] = exc

    boxes = [{}, {}]
    threads = [
        threading.Thread(target=worker, args=(box,)) for box in boxes
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert all(not thread.is_alive() for thread in threads)

    errors = [box["error"] for box in boxes]
    results = [box["result"] for box in boxes]
    assert merge_calls["count"] == 2
    assert sum(result is not None for result in results) == 1
    assert sum(isinstance(error, DeltaCommitConflictError) for error in errors) == 1
    assert sum(error is None for error in errors) == 1
    winner = next(result for result in results if result is not None)
    assert winner.called is True
    stored = _row(path, "C100001")
    assert stored["called"] is True
    assert stored["phone"] == "555-0100"
    assert stored["created_at"] == datetime(2024, 6, 1, 12, 0, 0)
    assert stored["customer_name"] == "Ada"
    assert _row(path, "C100002")["called"] is False
    assert int(DeltaTable(str(path)).version()) == version + 1


def test_repository_conflict_rereads_once_and_does_not_merge_again():
    delta = MagicMock()
    delta.update_customer_called.side_effect = DeltaCommitConflictError("lost")
    delta.get_customer.return_value = CustomerRecord(
        customer_id="C100001",
        customer_name="Ada",
        city="Austin",
        segment="A",
        called=True,
    )
    repo = FabricCustomerRepository(
        _settings(),
        read_service=MagicMock(),
        delta_write_service=delta,
    )
    with pytest.raises(CustomerConcurrencyConflictError) as caught:
        repo.update_called("C100001", expected_called=False, called=True)
    assert caught.value.actual_called is True
    assert delta.update_customer_called.call_count == 1
    assert delta.get_customer.call_count == 1


def test_repository_uncertain_commit_is_not_retried():
    delta = MagicMock()
    delta.update_customer_called.side_effect = DeltaCommitUncertainError("unknown")
    repo = FabricCustomerRepository(
        _settings(),
        read_service=MagicMock(),
        delta_write_service=delta,
    )
    with pytest.raises(WriteStateUnknownError) as caught:
        repo.update_called("C100001", expected_called=False, called=True)
    assert "Do not retry automatically" in str(caught.value)
    assert delta.update_customer_called.call_count == 1
    assert delta.get_customer.call_count == 0


def test_bulk_called_updates_mixed_values_in_one_commit(tmp_path):
    path = tmp_path / "customers"
    created = datetime(2024, 6, 1, 12, 0, 0)
    write_deltalake(
        str(path),
        pa.table(
            {
                "customer_id": pa.array(
                    ["C100001", "C100002", "C100003"], type=pa.string()
                ),
                "customer_name": pa.array(["Ada", "Bea", "Cara"], type=pa.string()),
                "city": pa.array(["Austin", "Boston", "Dallas"], type=pa.string()),
                "segment": pa.array(["A", "B", "C"], type=pa.string()),
                "called": pa.array([False, None, True], type=pa.bool_()),
                "phone": pa.array(["555-0100", "555-0199", "555-0177"], type=pa.string()),
                "email": pa.array(
                    ["ada@example.com", "bea@example.com", "cara@example.com"],
                    type=pa.string(),
                ),
                "address": pa.array(["1 Main", "2 Main", "3 Main"], type=pa.string()),
                "annual_revenue": pa.array([10.5, 20.5, 30.5], type=pa.float64()),
                "created_at": pa.array([created, created, created], type=pa.timestamp("us")),
            }
        ),
    )
    version = int(DeltaTable(str(path)).version())
    merges: list[str] = []

    def factory(uri, options):
        _ = (uri, options)
        table = DeltaTable(str(path))
        original = table.merge

        def merge(*args, **kwargs):
            merges.append(kwargs["predicate"])
            assert set(kwargs["source"].column_names) == {
                "customer_id",
                "called",
                "expected_called",
            }
            assert kwargs["source"].num_rows == 3
            return original(*args, **kwargs)

        table.merge = merge
        return table

    svc = FabricDeltaWriteService(
        _settings(),
        token_provider=lambda: "token",
        delta_table_factory=factory,
    )
    result = svc.update_customers_called(
        [
            {"customer_id": "C100001", "expected_called": False, "called": True},
            {"customer_id": "C100002", "expected_called": None, "called": True},
            # Stored called is True. A different expected value must not match.
            {"customer_id": "C100003", "expected_called": None, "called": False},
        ]
    )
    assert merges == [
        "t.customer_id = s.customer_id AND "
        "(t.called IS NOT DISTINCT FROM s.expected_called)"
    ]
    assert int(DeltaTable(str(path)).version()) == version + 1
    assert {row.customer_id for row in result.saved} == {"C100001", "C100002"}
    assert [error.customer_id for error in result.errors] == ["C100003"]
    assert result.errors[0].actual_called is True
    assert _row(path, "C100001")["called"] is True
    assert _row(path, "C100001")["phone"] == "555-0100"
    assert _row(path, "C100002")["called"] is True
    assert _row(path, "C100002")["email"] == "bea@example.com"
    assert _row(path, "C100003")["called"] is True
    assert _row(path, "C100003")["address"] == "3 Main"
    assert "expected_called" not in DeltaTable(str(path)).schema().to_arrow().names


class _CommitFailedError(Exception):
    pass


# _is_commit_conflict matches the delta-rs exception name.
_CommitFailedError.__name__ = "CommitFailedError"


def test_batch_commit_conflict_rereads_once_and_does_not_merge_again(tmp_path):
    path = tmp_path / "customers"
    version = _write_table(path, [False, None])
    merges = {"count": 0}

    def factory(uri, options):
        _ = (uri, options)
        table = DeltaTable(str(path))
        original_merge = table.merge

        def merge(*args, **kwargs):
            _ = (args, kwargs, original_merge)
            merges["count"] += 1
            raise _CommitFailedError("a concurrent transaction added new data")

        table.merge = merge
        return table

    svc = FabricDeltaWriteService(
        _settings(),
        token_provider=lambda: "token",
        delta_table_factory=factory,
    )
    repo = FabricCustomerRepository(
        _settings(),
        read_service=MagicMock(),
        delta_write_service=svc,
    )
    result = repo.update_called_many(
        [
            {"customer_id": "C100001", "expected_called": False, "called": True},
            {"customer_id": "C100002", "expected_called": None, "called": True},
        ]
    )
    assert merges["count"] == 1
    assert result.saved == []
    assert {error.customer_id for error in result.errors} == {"C100001", "C100002"}
    assert int(DeltaTable(str(path)).version()) == version


def test_batch_uncertain_commit_is_not_retried():
    delta = MagicMock()
    delta.update_customers_called.side_effect = DeltaCommitUncertainError("unknown")
    repo = FabricCustomerRepository(
        _settings(),
        read_service=MagicMock(),
        delta_write_service=delta,
    )
    with pytest.raises(WriteStateUnknownError) as caught:
        repo.update_called_many(
            [{"customer_id": "C100001", "expected_called": False, "called": True}]
        )
    assert "Do not retry automatically" in str(caught.value)
    assert delta.update_customers_called.call_count == 1
    assert delta.get_customers.call_count == 0
