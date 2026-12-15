"""FabricEmployeeRepository write-mode routing (notebook vs delta_rs)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pytest

from config.settings import FabricWriteMode, Settings
from services.employee_models import (
    EmployeeCreate,
    EmployeeRecord,
    EmployeeStatus,
    EmployeeUpdate,
)
from services.fabric_delta_write import (
    DeltaCommitConflictError,
    DeltaCommitUncertainError,
    DeltaIntegrityError,
    FabricDeltaWriteError,
)
from services.fabric_write import JobStatus, NotebookJobResult, WriteExecutionState
from services.repositories.base import (
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    RepositoryError,
    WriteStateUnknownError,
    WriteVerificationPendingError,
)
from services.repositories.fabric_repository import FabricEmployeeRepository


def _notebook_settings(**overrides) -> Settings:
    base = dict(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="server.datawarehouse.fabric.microsoft.com",
        FABRIC_SQL_DATABASE="EmployeesLH",
        FABRIC_WORKSPACE_ID="ws",
        FABRIC_NOTEBOOK_ID="nb",
        FABRIC_WRITE_MODE="notebook",
    )
    base.update(overrides)
    return Settings(**base)


def _delta_settings(**overrides) -> Settings:
    base = dict(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="server.datawarehouse.fabric.microsoft.com",
        FABRIC_SQL_DATABASE="EmployeesLH",
        FABRIC_WORKSPACE_ID="ws",
        FABRIC_LAKEHOUSE_ID="lh",
        FABRIC_WRITE_MODE="delta_rs",
        # Notebook id not required for delta_rs config validation.
    )
    base.update(overrides)
    return Settings(**base)


def _employee_series(**overrides):
    base = {
        "employee_id": 9,
        "name": "N",
        "department": "Sales",
        "salary": 10,
        "status": "Active",
        "version": 1,
        "created_at": None,
        "updated_at": None,
    }
    base.update(overrides)
    return pd.Series(base)


def _create_payload(**overrides) -> EmployeeCreate:
    data = dict(
        employee_id=9,
        name="N",
        department="Sales",
        salary=10,
        status=EmployeeStatus.ACTIVE,
    )
    data.update(overrides)
    return EmployeeCreate(**data)


def _completed_job(job_id: str = "j1") -> NotebookJobResult:
    return NotebookJobResult(
        job_id=job_id,
        status=JobStatus.COMPLETED,
        workspace_id="ws",
        notebook_id="nb",
        success=True,
        message="ok",
        execution_state=WriteExecutionState.SUCCESS,
    )


class TestNotebookModeUnchanged:
    def test_default_mode_is_notebook(self):
        assert _notebook_settings().fabric_write_mode == FabricWriteMode.NOTEBOOK

    def test_create_uses_notebook_writer_only(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series()
        write = MagicMock()
        write.create_employee.return_value = _completed_job("nb-1")
        delta = MagicMock()

        repo = FabricEmployeeRepository(
            _notebook_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        assert repo.write_mode == FabricWriteMode.NOTEBOOK
        assert repo._delta_write is None  # injected delta ignored in notebook mode

        record = repo.create(_create_payload(), idempotency_key="k1")
        assert record.employee_id == 9
        write.create_employee.assert_called_once()
        delta.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()  # create_employee wraps submit

    def test_notebook_mode_does_not_construct_delta_service(self, monkeypatch):
        boom = MagicMock(side_effect=AssertionError("delta must not init"))
        monkeypatch.setattr(
            "services.fabric_delta_write.FabricDeltaWriteService",
            boom,
        )
        write = MagicMock()
        write.create_employee.return_value = _completed_job()
        read = MagicMock()
        read.get_employee.return_value = _employee_series()
        FabricEmployeeRepository(
            _notebook_settings(),
            read_service=read,
            write_service=write,
            sleep_fn=MagicMock(),
        )
        boom.assert_not_called()


class TestDeltaRsMode:
    def test_create_calls_only_delta_writer(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series(version=1)
        write = MagicMock()
        delta = MagicMock()
        delta.create_employee.return_value = MagicMock(
            employee_id=9, version=1, name="N"
        )

        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        assert repo.write_mode == FabricWriteMode.DELTA_RS
        record = repo.create(_create_payload(), idempotency_key="k-delta")
        assert record.employee_id == 9
        delta.create_employee.assert_called_once()
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()
        write.reconcile_job.assert_not_called()
        assert repo.last_job_id and repo.last_job_id.startswith("delta_rs:create:9:")

    def test_update_calls_only_delta_writer(self):
        read = MagicMock()
        write = MagicMock()
        delta = MagicMock()
        delta.get_employee.return_value = MagicMock(
            employee_id=9, version=1, name="Old"
        )
        delta.update_employee.return_value = MagicMock(
            employee_id=9, version=2, name="New"
        )

        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        updated = repo.update(
            9,
            EmployeeUpdate(employee_id=9, expected_version=1, name="New"),
        )
        assert updated.version == 2
        delta.update_employee.assert_called_once()
        delta.get_employee.assert_not_called()
        read.open_connection.assert_not_called()
        write.update_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()

    def test_auth_failure_maps_to_repository_error(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.create_employee.side_effect = FabricDeltaWriteError(
            "Failed to acquire storage token: ClientAuthenticationError"
        )
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(RepositoryError, match="storage token"):
            repo.create(_create_payload(), idempotency_key="k-auth")
        write.create_employee.assert_not_called()

    def test_uncertain_commit_is_unknown_not_notebook_fallback(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.create_employee.side_effect = DeltaCommitUncertainError(
            "metrics missing"
        )
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(WriteStateUnknownError) as excinfo:
            repo.create(_create_payload(), idempotency_key="k-unc")
        assert excinfo.value.job_id.startswith("delta_rs:")
        assert "notebook" in str(excinfo.value).lower()
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()

    def test_duplicate_create(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.create_employee.side_effect = DuplicateEmployeeError(9)
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(DuplicateEmployeeError):
            repo.create(_create_payload(), idempotency_key="k-dup")

    def test_occ_conflict(self):
        """Stale form version is rejected by the writer, which owns the read."""
        read = MagicMock()
        delta = MagicMock()
        delta.update_employee.side_effect = ConcurrencyConflictError(
            9, expected_version=1, actual_version=3
        )
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(ConcurrencyConflictError) as excinfo:
            repo.update(
                9,
                EmployeeUpdate(employee_id=9, expected_version=1, name="X"),
            )
        assert excinfo.value.actual_version == 3
        delta.update_employee.assert_called_once()
        delta.get_employee.assert_not_called()
        read.open_connection.assert_not_called()

    def test_integrity_error_is_not_wrapped_as_repository_error(self):
        delta = MagicMock()
        delta.update_employee.side_effect = DeltaIntegrityError(
            operation="update_employee",
            employee_id=9,
            affected_rows=2,
        )
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=MagicMock(),
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(DeltaIntegrityError) as excinfo:
            repo.update(
                9,
                EmployeeUpdate(employee_id=9, expected_version=1, name="X"),
            )
        assert excinfo.value.affected_rows == 2
        assert type(excinfo.value) is DeltaIntegrityError

    def test_partial_update_forwarded(self):
        read = MagicMock()
        delta = MagicMock()
        delta.get_employee.return_value = MagicMock(
            employee_id=9, version=1, name="N", department="Sales"
        )
        delta.update_employee.return_value = MagicMock(version=2)
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        payload = EmployeeUpdate(
            employee_id=9, expected_version=1, department="HR"
        )
        repo.update(9, payload)
        args = delta.update_employee.call_args
        assert args.args[0] == 9
        assert args.args[1].department == "HR"
        assert args.args[1].name is None

    def test_create_returns_after_delta_readback_without_sql_wait(self):
        """SQL lag does not block a verified Delta create."""
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        confirmed = MagicMock(employee_id=9, version=1, name="N")
        delta.create_employee.return_value = confirmed
        sleep = MagicMock()
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=sleep,
        )
        record = repo.create(_create_payload(), idempotency_key="k-vis")
        assert record is confirmed
        assert record.version == 1
        sleep.assert_not_called()
        read.open_connection.assert_not_called()
        read.get_employee.assert_not_called()
        delta.create_employee.assert_called_once()
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()

    def test_create_idempotent_replay_does_not_rewrite_or_wait_for_sql(self):
        read = MagicMock()
        existing = MagicMock(employee_id=9, version=1, name="N")
        delta = MagicMock()
        delta.create_employee.return_value = existing
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        first = repo.create(_create_payload(), idempotency_key="same-key")
        second = repo.create(_create_payload(), idempotency_key="same-key")
        assert first is existing
        assert second is existing
        assert delta.create_employee.call_count == 2
        read.open_connection.assert_not_called()
        write.create_employee.assert_not_called()

    def test_update_returns_after_delta_readback_without_sql_wait(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series(version=1, name="Old")
        delta = MagicMock()
        delta.get_employee.return_value = MagicMock(
            employee_id=9, version=1, name="Old", department="Sales", salary=10
        )
        confirmed = MagicMock(employee_id=9, version=2, name="New", salary=10)
        delta.update_employee.return_value = confirmed
        sleep = MagicMock()
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=sleep,
        )
        record = repo.update(
            9,
            EmployeeUpdate(employee_id=9, expected_version=1, name="New"),
        )
        assert record is confirmed
        assert record.version == 2
        sleep.assert_not_called()
        read.open_connection.assert_not_called()
        delta.get_employee.assert_not_called()
        delta.update_employee.assert_called_once()
        write.update_employee.assert_not_called()

    def test_update_race_after_fresh_read_still_conflicts(self):
        """Delta OCC still rejects a commit that loses the version race."""
        read = MagicMock()
        delta = MagicMock()
        delta.get_employee.return_value = MagicMock(employee_id=9, version=1)
        delta.update_employee.side_effect = ConcurrencyConflictError(
            9, expected_version=1, actual_version=2
        )
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(ConcurrencyConflictError) as excinfo:
            repo.update(
                9,
                EmployeeUpdate(employee_id=9, expected_version=1, name="Late"),
            )
        assert excinfo.value.actual_version == 2
        delta.update_employee.assert_called_once()
        delta.get_employee.assert_not_called()
        read.open_connection.assert_not_called()

    def test_second_update_uses_committed_delta_version(self):
        read = MagicMock()
        delta = MagicMock()
        delta.get_employee.side_effect = [
            MagicMock(employee_id=9, version=1, name="Old"),
            MagicMock(employee_id=9, version=2, name="First"),
        ]
        delta.update_employee.side_effect = [
            MagicMock(employee_id=9, version=2, name="First"),
            MagicMock(employee_id=9, version=3, name="Second"),
        ]
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        first = repo.update(
            9, EmployeeUpdate(employee_id=9, expected_version=1, name="First")
        )
        second = repo.update(
            9,
            EmployeeUpdate(
                employee_id=9, expected_version=first.version, name="Second"
            ),
        )
        assert first.version == 2
        assert second.version == 3
        assert delta.update_employee.call_args_list[1].args[1].expected_version == 2
        delta.get_employee.assert_not_called()
        read.open_connection.assert_not_called()

    def test_edit_record_comes_from_delta_not_sql(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series(
            version=1, name="Stale SQL", salary=1
        )
        delta = MagicMock()
        latest = EmployeeRecord(
            employee_id=9,
            name="From Delta",
            department="Engineering",
            salary=80,
            status="Active",
            version=4,
        )
        delta.get_employee.return_value = latest
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        record = repo.get_authoritative_employee(9)
        assert record is latest
        assert record.version == 4
        assert record.name == "From Delta"
        read.get_employee.assert_not_called()


class TestDeltaReconcile:
    def test_reconcile_delta_never_calls_notebook(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series()
        write = MagicMock()
        delta = MagicMock()
        delta.get_idempotency_record.return_value = {
            "idempotency_key": "k1",
            "employee_id": 9,
        }
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        record = repo.reconcile_create(
            job_id="delta_rs:create:9:k1",
            employee_id=9,
            idempotency_key="k1",
        )
        assert record.employee_id == 9
        write.reconcile_job.assert_not_called()
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()

    def test_reconcile_unresolved_when_sql_and_onelake_missing(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.get_employee.return_value = None
        delta.get_idempotency_record.return_value = None
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(WriteStateUnknownError, match="Unresolved"):
            repo.reconcile_create(
                job_id="delta_rs:create:9:k1",
                employee_id=9,
                idempotency_key="k1",
            )
        write.reconcile_job.assert_not_called()
        write.create_employee.assert_not_called()
        delta.create_employee.assert_not_called()

    def test_reconcile_orphaned_key_is_unresolved(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.get_employee.return_value = None
        delta.get_idempotency_record.return_value = {
            "idempotency_key": "k1",
            "employee_id": 9,
        }
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(WriteStateUnknownError, match="two-table") as excinfo:
            repo.reconcile_create(
                job_id="delta_rs:create:9:k1",
                employee_id=9,
                idempotency_key="k1",
            )
        assert excinfo.value.idempotency_key == "k1"
        assert excinfo.value.job_id.startswith("delta_rs:")

    def test_notebook_mode_reconcile_with_delta_corr_id_skips_notebook(self):
        """Even if mode is notebook, delta_rs: ids must not hit Job Scheduler."""
        read = MagicMock()
        read.get_employee.return_value = _employee_series()
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _notebook_settings(),
            read_service=read,
            write_service=write,
            sleep_fn=MagicMock(),
        )
        repo.reconcile_create(
            job_id="delta_rs:create:9:k1",
            employee_id=9,
            idempotency_key="k1",
        )
        write.reconcile_job.assert_not_called()


class TestIdempotencyReconcile:
    def test_key_bound_to_different_employee_is_duplicate(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.get_idempotency_record.return_value = {
            "idempotency_key": "shared-key",
            "employee_id": 99,
        }
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(DuplicateEmployeeError) as excinfo:
            repo.reconcile_create(
                job_id="delta_rs:create:9:shared-key",
                employee_id=9,
                idempotency_key="shared-key",
            )
        assert excinfo.value.employee_id == 9
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()
        delta.create_employee.assert_not_called()
        # Must not fall through to generic unresolved after key conflict
        delta.get_employee.assert_not_called()

    def test_key_matches_and_sql_employee_returns_record(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series(name="Reconciled")
        delta = MagicMock()
        delta.get_idempotency_record.return_value = {
            "idempotency_key": "k1",
            "employee_id": 9,
        }
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        record = repo.reconcile_create(
            job_id="delta_rs:create:9:k1",
            employee_id=9,
            idempotency_key="k1",
        )
        assert record.name == "Reconciled"
        delta.create_employee.assert_not_called()

    def test_key_matches_onelake_employee_returns_without_sql_wait(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.get_idempotency_record.return_value = {
            "idempotency_key": "k1",
            "employee_id": 9,
        }
        confirmed = MagicMock(employee_id=9, version=1, name="FromDelta")
        delta.get_employee.return_value = confirmed
        sleep = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=sleep,
        )
        record = repo.reconcile_create(
            job_id="delta_rs:create:9:k1",
            employee_id=9,
            idempotency_key="k1",
        )
        assert record is confirmed
        sleep.assert_not_called()
        read.open_connection.assert_not_called()
        delta.create_employee.assert_not_called()

    def test_key_absent_does_not_assume_failure(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.get_idempotency_record.return_value = None
        delta.get_employee.return_value = None
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(WriteStateUnknownError) as excinfo:
            repo.reconcile_create(
                job_id="delta_rs:create:9:missing-key",
                employee_id=9,
                idempotency_key="missing-key",
            )
        assert "not assume" in str(excinfo.value).lower() or "absent" in str(
            excinfo.value
        ).lower() or "not found" in str(excinfo.value).lower()
        assert excinfo.value.idempotency_key == "missing-key"
        write.create_employee.assert_not_called()
        delta.create_employee.assert_not_called()

    def test_key_absent_but_sql_visible_returns_success(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series(name="Visible")
        delta = MagicMock()
        delta.get_idempotency_record.return_value = None
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=MagicMock(),
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        record = repo.reconcile_create(
            job_id="delta_rs:create:9:k-gone",
            employee_id=9,
            idempotency_key="k-gone",
        )
        assert record.name == "Visible"
        delta.create_employee.assert_not_called()


class TestDeltaCommitConflictMapping:
    def test_create_conflict_maps_to_concurrency_not_unknown(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.create_employee.side_effect = DeltaCommitConflictError(
            "Delta transaction conflict during claim_idempotency_key"
        )
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(ConcurrencyConflictError) as excinfo:
            repo.create(_create_payload(), idempotency_key="k-conf")
        assert excinfo.value.employee_id == 9
        assert repo.last_job_id and repo.last_job_id.startswith("delta_rs:create:9:")
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()

    def test_create_uncertain_stays_unknown_not_conflict(self):
        read = MagicMock()
        read.get_employee.return_value = None
        delta = MagicMock()
        delta.create_employee.side_effect = DeltaCommitUncertainError("no metrics")
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(WriteStateUnknownError) as excinfo:
            repo.create(_create_payload(), idempotency_key="k-unc2")
        assert excinfo.value.idempotency_key == "k-unc2"
        assert not isinstance(excinfo.value, ConcurrencyConflictError)
        write.create_employee.assert_not_called()

    def test_update_conflict_maps_to_concurrency_with_actual_version(self):
        read = MagicMock()
        delta = MagicMock()
        delta.get_employee.return_value = MagicMock(employee_id=9, version=3)
        delta.update_employee.side_effect = DeltaCommitConflictError(
            "Delta transaction conflict during update_employee"
        )
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        with pytest.raises(ConcurrencyConflictError) as excinfo:
            repo.update(
                9,
                EmployeeUpdate(employee_id=9, expected_version=2, name="X"),
            )
        assert excinfo.value.expected_version == 2
        assert excinfo.value.actual_version == 3
        delta.get_employee.assert_called_once()
        assert repo.last_job_id and repo.last_job_id.startswith("delta_rs:update:9")
        write.update_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()


class TestReconcileRoutingByCorrelationId:
    """Reconciliation must follow job_id shape, not FABRIC_WRITE_MODE."""

    def test_notebook_uuid_while_delta_mode_uses_notebook_reconcile(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series()
        write = MagicMock()
        write.reconcile_job.return_value = _completed_job("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
        delta = MagicMock()

        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        record = repo.reconcile_create(
            job_id="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            employee_id=9,
            idempotency_key="k-nb",
        )
        assert record.employee_id == 9
        write.reconcile_job.assert_called_once_with(
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        )
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()
        delta.get_employee.assert_not_called()
        delta.create_employee.assert_not_called()

    def test_delta_corr_id_while_notebook_mode_uses_delta_reconcile(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series(name="FromSQL")
        write = MagicMock()
        repo = FabricEmployeeRepository(
            _notebook_settings(),
            read_service=read,
            write_service=write,
            sleep_fn=MagicMock(),
        )
        record = repo.reconcile_create(
            job_id="delta_rs:create:9:same-key",
            employee_id=9,
            idempotency_key="same-key",
        )
        assert record.name == "FromSQL"
        write.reconcile_job.assert_not_called()
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()

    def test_empty_job_id_rejected(self):
        repo = FabricEmployeeRepository(
            _notebook_settings(),
            read_service=MagicMock(),
            write_service=MagicMock(),
            sleep_fn=MagicMock(),
        )
        with pytest.raises(ValueError, match="job_id"):
            repo.reconcile_create(job_id="  ", employee_id=9)

    def test_unrecognized_notebook_job_still_unknown_preserves_context(self):
        """Non-delta ids go to notebook status GET; in-progress stays UNKNOWN."""
        write = MagicMock()
        write.reconcile_job.return_value = NotebookJobResult(
            job_id="not-a-delta-id-or-known-shape",
            status=JobStatus.IN_PROGRESS,
            workspace_id="ws",
            notebook_id="nb",
            success=False,
            message="still running",
            execution_state=WriteExecutionState.UNKNOWN,
        )
        repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=MagicMock(),
            write_service=write,
            delta_write_service=MagicMock(),
            sleep_fn=MagicMock(),
        )
        with pytest.raises(WriteStateUnknownError) as excinfo:
            repo.reconcile_create(
                job_id="not-a-delta-id-or-known-shape",
                employee_id=9,
                idempotency_key="keep-me",
            )
        assert excinfo.value.job_id == "not-a-delta-id-or-known-shape"
        assert excinfo.value.idempotency_key == "keep-me"
        assert excinfo.value.employee_id == 9
        write.reconcile_job.assert_called_once()
        write.create_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()

    def test_reconcile_never_resubmits_write_either_path(self):
        read = MagicMock()
        read.get_employee.return_value = _employee_series()
        write = MagicMock()
        write.reconcile_job.return_value = _completed_job("job-uuid-1")
        delta = MagicMock()
        delta.get_idempotency_record.return_value = {
            "idempotency_key": "k",
            "employee_id": 9,
        }

        nb_repo = FabricEmployeeRepository(
            _notebook_settings(),
            read_service=read,
            write_service=write,
            sleep_fn=MagicMock(),
        )
        nb_repo.reconcile_create(job_id="job-uuid-1", employee_id=9)
        delta_repo = FabricEmployeeRepository(
            _delta_settings(),
            read_service=read,
            write_service=write,
            delta_write_service=delta,
            sleep_fn=MagicMock(),
        )
        delta_repo.reconcile_create(
            job_id="delta_rs:create:9:k", employee_id=9, idempotency_key="k"
        )
        delta_repo.reconcile_create(job_id="job-uuid-2", employee_id=9)

        write.create_employee.assert_not_called()
        write.update_employee.assert_not_called()
        write.submit_notebook_job.assert_not_called()
        delta.create_employee.assert_not_called()
        delta.update_employee.assert_not_called()
