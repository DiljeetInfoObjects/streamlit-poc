"""Unit tests for Phase 1 FabricDeltaWriteService (fully mocked — no OneLake)."""

from __future__ import annotations

from datetime import datetime
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from config.settings import Settings
from services.employee_models import EmployeeCreate, EmployeeStatus, EmployeeUpdate
from services.fabric_delta_write import (
    CREATE_KEYS_TABLE,
    EMPLOYEE_MERGE_FIELDS,
    STORAGE_SCOPE,
    DeltaCommitConflictError,
    DeltaCommitUncertainError,
    DeltaIntegrityError,
    FabricDeltaWriteError,
    FabricDeltaWriteService,
    build_storage_options,
    build_table_uri,
)
from services.repositories.base import (
    ConcurrencyConflictError,
    DuplicateEmployeeError,
    EmployeeNotFoundError,
)


def _settings(**overrides) -> Settings:
    base = dict(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="tenant",
        FABRIC_WORKSPACE_ID="ws-guid",
        FABRIC_LAKEHOUSE_ID="lh-guid",
        FABRIC_SCHEMA="dbo",
        FABRIC_EMPLOYEES_TABLE="employees",
        FABRIC_SQL_SERVER="s.datawarehouse.fabric.microsoft.com",
        FABRIC_SQL_DATABASE="POC",
        FABRIC_NOTEBOOK_ID="nb",
    )
    base.update(overrides)
    return Settings(**base)


def _employee_arrow(**overrides) -> pa.Table:
    row = {
        "employee_id": 42,
        "name": "Ada",
        "department": "Engineering",
        "salary": 100,
        "status": "Active",
        "version": 1,
        "created_at": datetime(2024, 1, 1),
        "updated_at": datetime(2024, 1, 1),
    }
    row.update(overrides)
    return pa.table(
        {
            "employee_id": pa.array([row["employee_id"]], type=pa.int32()),
            "name": pa.array([row["name"]], type=pa.string()),
            "department": pa.array([row["department"]], type=pa.string()),
            "salary": pa.array([row["salary"]], type=pa.int32()),
            "status": pa.array([row["status"]], type=pa.string()),
            "version": pa.array([row["version"]], type=pa.int32()),
            "created_at": pa.array([row["created_at"]], type=pa.timestamp("us")),
            "updated_at": pa.array([row["updated_at"]], type=pa.timestamp("us")),
        }
    )


def _empty_employee_arrow() -> pa.Table:
    return pa.table(
        {
            "employee_id": pa.array([], type=pa.int32()),
            "name": pa.array([], type=pa.string()),
            "department": pa.array([], type=pa.string()),
            "salary": pa.array([], type=pa.int32()),
            "status": pa.array([], type=pa.string()),
            "version": pa.array([], type=pa.int32()),
            "created_at": pa.array([], type=pa.timestamp("us")),
            "updated_at": pa.array([], type=pa.timestamp("us")),
        }
    )


def _keys_arrow(**overrides) -> pa.Table:
    row = {
        "idempotency_key": "key-1",
        "employee_id": 42,
        "operation": "insert",
        "status": "completed",
        "created_at": datetime(2024, 1, 1),
    }
    row.update(overrides)
    return pa.table(
        {
            "idempotency_key": pa.array([row["idempotency_key"]], type=pa.string()),
            "employee_id": pa.array([row["employee_id"]], type=pa.int32()),
            "operation": pa.array([row["operation"]], type=pa.string()),
            "status": pa.array([row["status"]], type=pa.string()),
            "created_at": pa.array([row["created_at"]], type=pa.timestamp("us")),
        }
    )


def _empty_keys_arrow() -> pa.Table:
    return pa.table(
        {
            "idempotency_key": pa.array([], type=pa.string()),
            "employee_id": pa.array([], type=pa.int32()),
            "operation": pa.array([], type=pa.string()),
            "status": pa.array([], type=pa.string()),
            "created_at": pa.array([], type=pa.timestamp("us")),
        }
    )


def merge_metrics(
    *,
    updated: int = 0,
    inserted: int = 0,
    deleted: int = 0,
    copied: int = 0,
) -> dict[str, int]:
    """Full deltalake 1.7.0 merge metrics dict."""
    return {
        "execution_time_ms": 1,
        "num_output_rows": updated + inserted,
        "num_source_rows": 1,
        "num_target_files_added": 1,
        "num_target_files_removed": 1 if (updated or deleted) else 0,
        "num_target_files_scanned": 1,
        "num_target_files_skipped_during_scan": 0,
        "num_target_rows_copied": copied,
        "num_target_rows_deleted": deleted,
        "num_target_rows_inserted": inserted,
        "num_target_rows_updated": updated,
        "rewrite_time_ms": 1,
        "scan_time_ms": 1,
    }


def _mock_table(arrow: pa.Table, *, version: int = 3) -> MagicMock:
    table = MagicMock()
    table.version.return_value = version
    table.to_pyarrow_table.return_value = arrow
    merger = MagicMock()
    merger.when_matched_update_all.return_value = merger
    merger.when_not_matched_insert_all.return_value = merger
    merger.execute.return_value = merge_metrics(inserted=1)
    table.merge.return_value = merger
    return table


class TestPathAndStorageOptions:
    def test_build_table_uri_guid_form(self):
        uri = build_table_uri(
            workspace_id="ws",
            lakehouse_id="lh",
            schema="dbo",
            table="employees",
        )
        assert uri == (
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/dbo/employees"
        )

    def test_create_keys_uri_uses_fixed_table_name(self):
        svc = FabricDeltaWriteService(
            _settings(), token_provider=lambda: "tok", delta_table_factory=MagicMock()
        )
        assert CREATE_KEYS_TABLE in svc.create_keys_uri()
        assert svc.create_keys_uri().endswith(f"/Tables/dbo/{CREATE_KEYS_TABLE}")

    def test_storage_options_verified_profile(self):
        opts = build_storage_options("secret-token")
        assert opts == {
            "azure_storage_account_name": "onelake",
            "azure_storage_token": "secret-token",
            "azure_use_fabric_endpoint": "true",
        }

    def test_service_uses_settings_guids_in_uris(self):
        svc = FabricDeltaWriteService(
            _settings(
                FABRIC_WORKSPACE_ID="23adfd69-ws",
                FABRIC_LAKEHOUSE_ID="4963fb44-lh",
            ),
            token_provider=lambda: "tok",
        )
        assert "23adfd69-ws@" in svc.employees_uri()
        assert "/4963fb44-lh/Tables/dbo/employees" in svc.employees_uri()


class TestAuthentication:
    def test_acquire_storage_token_success(self):
        credential = MagicMock()
        token = MagicMock()
        token.token = "storage-tok"
        token.expires_on = 123
        credential.get_token.return_value = token

        svc = FabricDeltaWriteService(_settings(), credential=credential)
        assert svc.acquire_storage_token() == "storage-tok"
        credential.get_token.assert_called_once_with(STORAGE_SCOPE)

    def test_acquire_storage_token_failure(self):
        credential = MagicMock()
        credential.get_token.side_effect = RuntimeError("no mi")
        svc = FabricDeltaWriteService(_settings(), credential=credential)
        with pytest.raises(FabricDeltaWriteError, match="Failed to acquire"):
            svc.acquire_storage_token()

    def test_default_credential_excludes_interactive_browser(self):
        with patch("azure.identity.DefaultAzureCredential") as mock_cls:
            mock_cred = MagicMock()
            mock_tok = MagicMock(token="t", expires_on=1)
            mock_cred.get_token.return_value = mock_tok
            mock_cls.return_value = mock_cred

            svc = FabricDeltaWriteService(_settings())
            svc.acquire_storage_token()

            mock_cls.assert_called_once_with(
                exclude_interactive_browser_credential=True
            )

    def test_token_never_appears_in_logged_storage_options_keys_only(self, caplog):
        import logging

        tables = {
            "employees": _mock_table(_empty_employee_arrow()),
        }

        def factory(uri, options):
            assert options["azure_storage_token"] == "super-secret"
            return tables["employees"]

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "super-secret",
            delta_table_factory=factory,
        )
        with caplog.at_level(logging.INFO):
            svc._open_table(svc.employees_uri(), purpose="test")
        joined = " ".join(r.message for r in caplog.records)
        assert "super-secret" not in joined
        assert "azure_storage_token" in joined  # key name only via sorted keys list


class TestValidateAndRead:
    def test_validate_tables_opens_both(self):
        opened: list[str] = []

        def factory(uri, options):
            opened.append(uri)
            if "employee_create_keys" in uri:
                return _mock_table(_empty_keys_arrow(), version=2)
            return _mock_table(_empty_employee_arrow(), version=5)

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        versions = svc.validate_tables()
        assert versions == {
            "employees_version": 5,
            "employee_create_keys_version": 2,
        }
        assert any("employees" in u and "employee_create_keys" not in u for u in opened)
        assert any("employee_create_keys" in u for u in opened)

    def test_get_employee_found(self):
        def factory(uri, options):
            return _mock_table(_employee_arrow(name="Zoe"))

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        record = svc.get_employee(42)
        assert record is not None
        assert record.name == "Zoe"
        assert record.version == 1

    def test_get_idempotency_record(self):
        def factory(uri, options):
            return _mock_table(_keys_arrow(idempotency_key="abc"))

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        row = svc.get_idempotency_record("abc")
        assert row is not None
        assert row["employee_id"] == 42


class TestCreate:
    def _create_payload(self) -> EmployeeCreate:
        return EmployeeCreate(
            employee_id=42,
            name="Ada",
            department="Engineering",
            salary=100,
            status=EmployeeStatus.ACTIVE,
        )

    def test_create_success(self):
        state = {"keys": _empty_keys_arrow(), "emp": _empty_employee_arrow()}
        merge_calls: list[str] = []

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            if "employee_create_keys" in uri:

                def keys_read(*a, **k):
                    return state["keys"]

                table.to_pyarrow_table.side_effect = keys_read

                def after_key_merge(*a, **k):
                    state["keys"] = _keys_arrow()
                    m = MagicMock()
                    m.when_not_matched_insert_all.return_value = m
                    m.execute.return_value = merge_metrics(inserted=1)
                    merge_calls.append("keys")
                    return m

                table.merge.side_effect = after_key_merge
            else:

                def emp_read(*a, **k):
                    return state["emp"]

                table.to_pyarrow_table.side_effect = emp_read

                def after_emp_merge(*a, **k):
                    state["emp"] = k["source"]
                    m = MagicMock()
                    m.when_not_matched_insert_all.return_value = m
                    m.execute.return_value = merge_metrics(inserted=1)
                    merge_calls.append("employees")
                    return m

                table.merge.side_effect = after_emp_merge
            return table

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        record = svc.create_employee(self._create_payload(), idempotency_key="key-1")
        assert record.employee_id == 42
        assert record.version == 1
        assert merge_calls == ["keys", "employees"]

    def test_create_duplicate_employee_id(self):
        def factory(uri, options):
            if "employee_create_keys" in uri:
                return _mock_table(_empty_keys_arrow())
            return _mock_table(_employee_arrow())

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        with pytest.raises(DuplicateEmployeeError):
            svc.create_employee(self._create_payload(), idempotency_key="new-key")

    def test_same_key_idempotent_replay(self):
        def factory(uri, options):
            if "employee_create_keys" in uri:
                return _mock_table(_keys_arrow(idempotency_key="same"))
            return _mock_table(_employee_arrow(name="Original"))

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        record = svc.create_employee(self._create_payload(), idempotency_key="same")
        assert record.name == "Original"
        # merge must not be used on replay
        # (factory returns fresh mocks each open — assert via no raise + name)

    def test_same_key_different_employee_is_duplicate(self):
        def factory(uri, options):
            if "employee_create_keys" in uri:
                return _mock_table(
                    _keys_arrow(idempotency_key="same", employee_id=99)
                )
            return _mock_table(_employee_arrow(employee_id=99))

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        with pytest.raises(DuplicateEmployeeError):
            svc.create_employee(self._create_payload(), idempotency_key="same")


class TestUpdate:
    def test_update_success_increments_version(self):
        state = {"emp": _employee_arrow(version=2, name="Old")}

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1

            def read(*a, **k):
                return state["emp"]

            table.to_pyarrow_table.side_effect = read

            def merge(*a, **k):
                state["emp"] = k["source"]
                m = MagicMock()
                m.when_matched_update_all.return_value = m
                m.execute.return_value = merge_metrics(updated=1)
                return m

            table.merge.side_effect = merge
            return table

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        updated = svc.update_employee(
            42,
            EmployeeUpdate(employee_id=42, expected_version=2, name="New"),
        )
        assert updated.version == 3
        assert updated.name == "New"

    def test_stale_version_conflict(self):
        def factory(uri, options):
            return _mock_table(_employee_arrow(version=5))

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        with pytest.raises(ConcurrencyConflictError) as excinfo:
            svc.update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=2, name="X"),
            )
        assert excinfo.value.expected_version == 2
        assert excinfo.value.actual_version == 5

    def test_missing_employee(self):
        def factory(uri, options):
            return _mock_table(_empty_employee_arrow())

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        with pytest.raises(EmployeeNotFoundError):
            svc.update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="X"),
            )

    def test_partial_update_preserves_omitted_fields(self):
        state = {
            "emp": _employee_arrow(
                version=1,
                name="KeepName",
                department="Engineering",
                salary=100,
                status="Active",
            )
        }
        captured_source: list[pa.Table] = []

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]

            def merge(source, predicate, **kwargs):
                captured_source.append(source)
                state["emp"] = source
                m = MagicMock()
                m.when_matched_update_all.return_value = m
                m.execute.return_value = merge_metrics(updated=1)
                return m

            table.merge.side_effect = merge
            return table

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        updated = svc.update_employee(
            42,
            EmployeeUpdate(
                employee_id=42, expected_version=1, department="Sales"
            ),
        )
        assert updated.department == "Sales"
        assert updated.name == "KeepName"
        assert updated.salary == 100
        assert updated.status == "Active"
        assert updated.version == 2
        src = captured_source[0].to_pydict()
        assert src["name"] == ["KeepName"]
        assert src["department"] == ["Sales"]
        assert src["salary"] == [100]
        assert src["status"] == ["Active"]

    def test_update_merge_predicate_includes_expected_version(self):
        state = {"emp": _employee_arrow(version=4)}
        predicates: list[str] = []

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]

            def merge(source, predicate, **kwargs):
                predicates.append(predicate)
                state["emp"] = source
                m = MagicMock()
                m.when_matched_update_all.return_value = m
                m.execute.return_value = merge_metrics(updated=1)
                return m

            table.merge.side_effect = merge
            return table

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        svc.update_employee(
            42,
            EmployeeUpdate(employee_id=42, expected_version=4, salary=999),
        )
        assert any("t.version = 4" in p for p in predicates)


class TestCommitReliability:
    def test_delta_transaction_conflict_on_merge(self):
        def factory(uri, options):
            table = _mock_table(_empty_keys_arrow())
            if "employee_create_keys" not in uri:
                table = _mock_table(_empty_employee_arrow())

            merger = MagicMock()
            merger.when_not_matched_insert_all.return_value = merger

            class FakeCommitFailed(Exception):
                pass

            FakeCommitFailed.__name__ = "CommitFailedError"
            merger.execute.side_effect = FakeCommitFailed("concurrent transaction")
            table.merge.return_value = merger

            # reads: empty keys / empty emp for create path start
            return table

        # More precise create-path conflict after empty checks:
        state = {"phase": "read"}

        def factory2(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            if "employee_create_keys" in uri:
                table.to_pyarrow_table.return_value = _empty_keys_arrow()
            else:
                table.to_pyarrow_table.return_value = _empty_employee_arrow()

            merger = MagicMock()
            merger.when_not_matched_insert_all.return_value = merger

            class FakeCommitFailed(Exception):
                pass

            FakeCommitFailed.__name__ = "CommitFailedError"
            merger.execute.side_effect = FakeCommitFailed("metadata changed")
            table.merge.return_value = merger
            return table

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory2,
        )
        with pytest.raises(DeltaCommitConflictError):
            svc.create_employee(
                EmployeeCreate(
                    employee_id=7,
                    name="A",
                    department="HR",
                    salary=1,
                    status=EmployeeStatus.ACTIVE,
                ),
                idempotency_key="k-conflict",
            )

    def test_uncertain_commit_when_metrics_missing(self):
        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            table.to_pyarrow_table.return_value = (
                _empty_keys_arrow()
                if "employee_create_keys" in uri
                else _empty_employee_arrow()
            )
            merger = MagicMock()
            merger.when_not_matched_insert_all.return_value = merger
            merger.execute.return_value = None
            table.merge.return_value = merger
            return table

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        with pytest.raises(DeltaCommitUncertainError):
            svc.create_employee(
                EmployeeCreate(
                    employee_id=8,
                    name="B",
                    department="HR",
                    salary=1,
                    status=EmployeeStatus.ACTIVE,
                ),
                idempotency_key="k-uncertain",
            )

    def test_update_conflict_when_version_not_advanced_after_merge(self):
        """Merge reported success but OCC did not land — treat as conflict."""
        state = {"emp": _employee_arrow(version=1)}

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]
            merger = MagicMock()
            merger.when_matched_update_all.return_value = merger
            merger.execute.return_value = merge_metrics(updated=0)
            table.merge.return_value = merger
            return table

        svc = FabricDeltaWriteService(
            _settings(),
            token_provider=lambda: "tok",
            delta_table_factory=factory,
        )
        with pytest.raises(ConcurrencyConflictError):
            svc.update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="Nope"),
            )

    def test_missing_onelake_config(self):
        svc = FabricDeltaWriteService(
            _settings(FABRIC_LAKEHOUSE_ID=None),
            token_provider=lambda: "tok",
        )
        with pytest.raises(FabricDeltaWriteError, match="FABRIC_LAKEHOUSE_ID"):
            svc.employees_uri()


def _leaf(uri: str) -> str:
    return uri.rstrip("/").rsplit("/", 1)[-1]


def _service(factory) -> FabricDeltaWriteService:
    return FabricDeltaWriteService(
        _settings(),
        token_provider=lambda: "tok",
        delta_table_factory=factory,
    )


def _create_payload() -> EmployeeCreate:
    return EmployeeCreate(
        employee_id=42,
        name="Ada",
        department="Engineering",
        salary=100,
        status=EmployeeStatus.ACTIVE,
    )


class TestRequestScopedTableReuse:
    def test_create_opens_each_table_once_and_logs_phases(self, caplog):
        import logging

        state = {"keys": _empty_keys_arrow(), "emp": _empty_employee_arrow()}
        opened: list[str] = []
        tables: list[MagicMock] = []

        def factory(uri, options):
            opened.append(uri)
            table = MagicMock()
            tables.append(table)
            table.version.return_value = 1
            if _leaf(uri) == CREATE_KEYS_TABLE:

                def after_key_merge(*a, **k):
                    state["keys"] = _keys_arrow()
                    merger = MagicMock()
                    merger.when_not_matched_insert_all.return_value = merger
                    merger.execute.return_value = merge_metrics(inserted=1)
                    return merger

                table.to_pyarrow_table.side_effect = lambda *a, **k: state["keys"]
                table.merge.side_effect = after_key_merge
            else:

                def after_emp_merge(*a, **k):
                    state["emp"] = k["source"]
                    merger = MagicMock()
                    merger.when_not_matched_insert_all.return_value = merger
                    merger.execute.return_value = merge_metrics(inserted=1)
                    return merger

                table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]
                table.merge.side_effect = after_emp_merge
            return table

        svc = _service(factory)
        with caplog.at_level(logging.INFO, logger="services.fabric_delta_write"):
            record = svc.create_employee(_create_payload(), idempotency_key="key-1")
        assert record.version == 1
        assert [_leaf(uri) for uri in opened] == [CREATE_KEYS_TABLE, "employees"]
        messages = [r.message for r in caplog.records]
        assert any("phase=open" in m and "table=employees" in m for m in messages)
        assert any("phase=refresh" in m for m in messages)
        assert any("phase=read " in m for m in messages)
        assert any("phase=merge" in m for m in messages)
        assert any("phase=readback" in m for m in messages)
        assert any("duration_ms=" in m for m in messages)
        for table in tables:
            assert all(value is not table for value in vars(svc).values())

    def test_external_key_commit_visible_through_refresh_is_idempotent(self):
        opened: list[str] = []

        def factory(uri, options):
            opened.append(uri)
            table = MagicMock()
            table.version.return_value = 1
            if _leaf(uri) == CREATE_KEYS_TABLE:
                state = {"arrow": _empty_keys_arrow()}

                def refresh():
                    state["arrow"] = _keys_arrow(
                        idempotency_key="ext", employee_id=42
                    )

                table.update_incremental.side_effect = refresh
                table.to_pyarrow_table.side_effect = lambda *a, **k: state["arrow"]
            else:
                table.to_pyarrow_table.return_value = _employee_arrow(name="Kept")
            table.merge.side_effect = AssertionError("merge is not part of replay")
            return table

        record = _service(factory).create_employee(
            _create_payload(), idempotency_key="ext"
        )
        assert record.name == "Kept"
        assert [_leaf(uri) for uri in opened] == [CREATE_KEYS_TABLE, "employees"]

    def test_external_employee_commit_visible_through_refresh_is_duplicate(self):
        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            if _leaf(uri) == CREATE_KEYS_TABLE:
                table.to_pyarrow_table.return_value = _empty_keys_arrow()
            else:
                state = {"arrow": _empty_employee_arrow()}

                def refresh():
                    state["arrow"] = _employee_arrow()

                table.update_incremental.side_effect = refresh
                table.to_pyarrow_table.side_effect = lambda *a, **k: state["arrow"]
            table.merge.side_effect = AssertionError("duplicate must not merge")
            return table

        with pytest.raises(DuplicateEmployeeError):
            _service(factory).create_employee(
                _create_payload(), idempotency_key="new-key"
            )

    def test_update_opens_employees_once_and_logs_phases(self, caplog):
        import logging

        state = {"emp": _employee_arrow(version=2, name="Old")}
        opened: list[MagicMock] = []

        def factory(uri, options):
            table = MagicMock()
            opened.append(table)
            table.version.return_value = 2
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]

            def merge(*a, **k):
                state["emp"] = k["source"]
                merger = MagicMock()
                merger.when_matched_update_all.return_value = merger
                merger.execute.return_value = merge_metrics(updated=1)
                return merger

            table.merge.side_effect = merge
            return table

        svc = _service(factory)
        with caplog.at_level(logging.INFO, logger="services.fabric_delta_write"):
            updated = svc.update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=2, name="New"),
            )
        assert updated.version == 3
        assert len(opened) == 1
        messages = [r.message for r in caplog.records]
        assert any("phase=open" in m and "purpose=update_employee" in m for m in messages)
        assert any("phase=refresh" in m and "purpose=update_occ" in m for m in messages)
        assert any("phase=refresh" in m and "purpose=update_merge" in m for m in messages)
        assert any("phase=merge" in m for m in messages)
        assert any("phase=readback" in m and "purpose=update_readback" in m for m in messages)
        assert all(value is not opened[0] for value in vars(svc).values())

    def test_refresh_exposes_stale_version_before_merge(self):
        state = {"emp": _employee_arrow(version=1)}

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1

            def refresh():
                state["emp"] = _employee_arrow(version=4)

            table.update_incremental.side_effect = refresh
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]
            table.merge.side_effect = AssertionError("stale version must not merge")
            return table

        with pytest.raises(ConcurrencyConflictError) as excinfo:
            _service(factory).update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="X"),
            )
        assert excinfo.value.expected_version == 1
        assert excinfo.value.actual_version == 4

    def test_concurrent_update_between_reads_conflicts_before_merge(self):
        state = {"emp": _employee_arrow(version=1, name="Old")}
        refreshes = {"n": 0}

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1

            def refresh():
                refreshes["n"] += 1
                if refreshes["n"] >= 2:
                    state["emp"] = _employee_arrow(version=2, name="Other")

            table.update_incremental.side_effect = refresh
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]
            table.merge.side_effect = AssertionError("concurrent update must not merge")
            return table

        with pytest.raises(ConcurrencyConflictError) as excinfo:
            _service(factory).update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
            )
        assert excinfo.value.actual_version == 2
        assert refreshes["n"] >= 2

    def test_concurrent_commit_visible_on_readback(self):
        state = {"emp": _employee_arrow(version=1, name="Old")}
        refreshes = {"n": 0}
        merges = {"n": 0}

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1

            def refresh():
                refreshes["n"] += 1
                if refreshes["n"] >= 3:
                    state["emp"] = _employee_arrow(version=5, name="Other")

            def merge(*a, **k):
                merges["n"] += 1
                state["emp"] = _employee_arrow(version=2, name="Mine")
                merger = MagicMock()
                merger.when_matched_update_all.return_value = merger
                merger.execute.return_value = merge_metrics(updated=1)
                return merger

            table.update_incremental.side_effect = refresh
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]
            table.merge.side_effect = merge
            return table

        record = _service(factory).update_employee(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
        )
        assert merges["n"] == 1
        assert refreshes["n"] >= 3
        assert record.version == 5
        assert record.name == "Other"
        assert record.committed_version == 2

    def test_edit_read_does_not_supply_the_update_snapshot(self):
        state = {"emp": _employee_arrow(version=1, name="Old")}
        opened: list[MagicMock] = []

        def factory(uri, options):
            table = MagicMock()
            opened.append(table)
            table.version.return_value = 1
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]

            def merge(*a, **k):
                state["emp"] = k["source"]
                merger = MagicMock()
                merger.when_matched_update_all.return_value = merger
                merger.execute.return_value = merge_metrics(updated=1)
                return merger

            table.merge.side_effect = merge
            return table

        svc = _service(factory)
        loaded = svc.get_employee(42)
        updated = svc.update_employee(
            42,
            EmployeeUpdate(employee_id=42, expected_version=loaded.version, name="New"),
        )
        assert loaded.version == 1
        assert updated.version == 2
        assert updated.committed_version is None
        assert len(opened) == 2
        assert opened[0] is not opened[1]


class TestMergeOutcome:
    def _table(self, state):
        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]

            def merge(*a, **k):
                state["merges"] += 1
                if state.get("on_merge"):
                    state["on_merge"](k["source"])
                merger = MagicMock()
                merger.when_matched_update_all.return_value = merger
                merger.when_not_matched_insert_all.return_value = merger
                merger.execute.return_value = state["metrics"]
                return merger

            table.merge.side_effect = merge
            return table

        return factory

    def test_other_writer_version_2_with_zero_rows_is_conflict(self):
        state = {
            "emp": _employee_arrow(version=1, name="Old"),
            "merges": 0,
            "metrics": merge_metrics(updated=0),
            "on_merge": lambda source: None,
        }

        def refresh_then_other(source):
            state["emp"] = _employee_arrow(version=2, name="Other", salary=50)

        state["on_merge"] = refresh_then_other
        # The other writer's row is what read-back sees; our merge updated nothing.
        state["emp"] = _employee_arrow(version=1, name="Old")

        def factory(uri, options):
            table = self._table(state)(uri, options)

            def read(*a, **k):
                return state["emp"]

            table.to_pyarrow_table.side_effect = read
            original_merge = table.merge.side_effect

            def merge(*a, **k):
                # OCC reads still see version 1. The competing commit is visible
                # only after our merge reports zero updated rows.
                result = original_merge(*a, **k)
                state["emp"] = _employee_arrow(version=2, name="Other", salary=50)
                return result

            table.merge.side_effect = merge
            return table

        with pytest.raises(ConcurrencyConflictError) as excinfo:
            _service(factory).update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
            )
        assert excinfo.value.actual_version == 2
        assert state["merges"] == 1

    def test_one_row_readback_matching_fields_is_normal_success(self):
        state = {
            "emp": _employee_arrow(version=1, name="Old"),
            "merges": 0,
            "metrics": merge_metrics(updated=1),
        }

        def factory(uri, options):
            table = self._table(state)(uri, options)
            original = table.merge.side_effect

            def merge(*a, **k):
                result = original(*a, **k)
                state["emp"] = k["source"]
                return result

            table.merge.side_effect = merge
            return table

        record = _service(factory).update_employee(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="Mine", salary=80),
        )
        assert record.version == 2
        assert record.name == "Mine"
        assert record.salary == 80
        assert record.committed_version is None
        assert "committed_version" not in record.model_dump()

    def test_superseded_readback_returns_latest_and_committed_version(self):
        state = {
            "emp": _employee_arrow(version=1, name="Old"),
            "merges": 0,
            "metrics": merge_metrics(updated=1),
        }

        def factory(uri, options):
            table = self._table(state)(uri, options)
            original = table.merge.side_effect

            def merge(*a, **k):
                result = original(*a, **k)
                state["emp"] = _employee_arrow(version=5, name="Later", salary=9)
                return result

            table.merge.side_effect = merge
            return table

        record = _service(factory).update_employee(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
        )
        assert record.committed_version == 2
        assert record.version == 5
        assert record.name == "Later"
        assert record.salary == 9
        assert "committed_version" not in record.model_dump()

    def test_zero_rows_with_expected_next_version_is_not_success(self):
        state = {
            "emp": _employee_arrow(version=2, name="Other", salary=7),
            "merges": 0,
            "metrics": merge_metrics(updated=0),
        }
        # Pre-merge reads must still see version 1 so OCC allows the merge.
        reads = {"n": 0}

        def factory(uri, options):
            table = self._table(state)(uri, options)

            def read(*a, **k):
                reads["n"] += 1
                if reads["n"] <= 2:
                    return _employee_arrow(version=1, name="Old")
                return state["emp"]

            table.to_pyarrow_table.side_effect = read
            return table

        with pytest.raises(ConcurrencyConflictError) as excinfo:
            _service(factory).update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
            )
        assert excinfo.value.actual_version == 2

    def test_zero_row_update_without_employee_is_not_found(self):
        state = {
            "emp": _employee_arrow(version=1),
            "merges": 0,
            "metrics": merge_metrics(updated=0),
        }
        reads = {"n": 0}

        def factory(uri, options):
            table = self._table(state)(uri, options)

            def read(*a, **k):
                reads["n"] += 1
                if reads["n"] <= 2:
                    return _employee_arrow(version=1)
                return _empty_employee_arrow()

            table.to_pyarrow_table.side_effect = read
            return table

        with pytest.raises(EmployeeNotFoundError):
            _service(factory).update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
            )

    def test_multiple_rows_updated_is_integrity_error(self):
        state = {
            "emp": _employee_arrow(version=1),
            "merges": 0,
            "metrics": merge_metrics(updated=2),
        }
        with pytest.raises(DeltaIntegrityError) as excinfo:
            _service(self._table(state)).update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
            )
        assert excinfo.value.affected_rows == 2
        assert "commit succeeded" in str(excinfo.value)
        assert "not a failed write" in str(excinfo.value)

    def test_matching_version_with_unexpected_fields_is_uncertain(self):
        state = {
            "emp": _employee_arrow(version=1, name="Old"),
            "merges": 0,
            "metrics": merge_metrics(updated=1),
        }

        def factory(uri, options):
            table = self._table(state)(uri, options)
            original = table.merge.side_effect

            def merge(*a, **k):
                result = original(*a, **k)
                state["emp"] = _employee_arrow(version=2, name="NotOurs", salary=1)
                return result

            table.merge.side_effect = merge
            return table

        with pytest.raises(DeltaCommitUncertainError):
            _service(factory).update_employee(
                42,
                EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
            )

    def test_create_zero_inserts_is_not_success_when_version_1_exists(self):
        calls = {"insert_metrics": merge_metrics(inserted=0)}

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            if _leaf(uri) == CREATE_KEYS_TABLE:
                table.to_pyarrow_table.return_value = _empty_keys_arrow()

                def key_merge(*a, **k):
                    merger = MagicMock()
                    merger.when_not_matched_insert_all.return_value = merger
                    merger.execute.return_value = merge_metrics(inserted=1)
                    table.to_pyarrow_table.return_value = _keys_arrow(
                        idempotency_key="new-key", employee_id=42
                    )
                    return merger

                table.merge.side_effect = key_merge
            else:
                table.to_pyarrow_table.return_value = _empty_employee_arrow()

                def emp_merge(*a, **k):
                    merger = MagicMock()
                    merger.when_not_matched_insert_all.return_value = merger
                    merger.execute.return_value = calls["insert_metrics"]
                    table.to_pyarrow_table.return_value = _employee_arrow(
                        version=1, name="SomeoneElse"
                    )
                    return merger

                table.merge.side_effect = emp_merge
            return table

        with pytest.raises(DuplicateEmployeeError):
            _service(factory).create_employee(
                _create_payload(), idempotency_key="new-key"
            )

    def test_create_one_insert_then_later_version_sets_committed_version(self):
        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            if _leaf(uri) == CREATE_KEYS_TABLE:
                table.to_pyarrow_table.return_value = _empty_keys_arrow()

                def key_merge(*a, **k):
                    merger = MagicMock()
                    merger.when_not_matched_insert_all.return_value = merger
                    merger.execute.return_value = merge_metrics(inserted=1)
                    table.to_pyarrow_table.return_value = _keys_arrow(
                        idempotency_key="new-key", employee_id=42
                    )
                    return merger

                table.merge.side_effect = key_merge
            else:
                seen = {"n": 0}

                def read(*a, **k):
                    seen["n"] += 1
                    if seen["n"] < 3:
                        return _empty_employee_arrow()
                    return _employee_arrow(version=4, name="EditedAfterCreate")

                table.to_pyarrow_table.side_effect = read

                def emp_merge(*a, **k):
                    merger = MagicMock()
                    merger.when_not_matched_insert_all.return_value = merger
                    merger.execute.return_value = merge_metrics(inserted=1)
                    return merger

                table.merge.side_effect = emp_merge
            return table

        record = _service(factory).create_employee(
            _create_payload(), idempotency_key="new-key"
        )
        assert record.committed_version == 1
        assert record.version == 4
        assert record.name == "EditedAfterCreate"

    def test_merge_payload_omits_committed_version(self):
        captured: list[pa.Table] = []
        state = {"emp": _employee_arrow(version=1, name="Old")}

        def factory(uri, options):
            table = MagicMock()
            table.version.return_value = 1
            table.to_pyarrow_table.side_effect = lambda *a, **k: state["emp"]

            def merge(source, predicate, **kwargs):
                captured.append(source)
                state["emp"] = source
                merger = MagicMock()
                merger.when_matched_update_all.return_value = merger
                merger.execute.return_value = merge_metrics(updated=1)
                return merger

            table.merge.side_effect = merge
            return table

        _service(factory).update_employee(
            42,
            EmployeeUpdate(employee_id=42, expected_version=1, name="Mine"),
        )
        assert captured
        assert list(captured[0].column_names) == list(EMPLOYEE_MERGE_FIELDS)
        assert "committed_version" not in captured[0].column_names
