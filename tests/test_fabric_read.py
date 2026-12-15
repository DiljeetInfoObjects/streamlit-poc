"""Unit tests for Fabric SQL read helpers (no live Fabric calls)."""

from __future__ import annotations

import struct
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from config.settings import Settings, clear_settings_cache
from services.auth import AuthError, reset_authenticator
from services.fabric_read import (
    FabricReadError,
    FabricReadService,
    _build_token_struct,
    _odbc_connection_string,
    close_odbc_connection,
)


@pytest.fixture(autouse=True)
def _reset():
    clear_settings_cache()
    reset_authenticator()
    yield
    reset_authenticator()
    clear_settings_cache()


def test_token_struct_encoding():
    token = "abc"
    raw = _build_token_struct(token)
    length = struct.unpack("<I", raw[:4])[0]
    body = raw[4:]
    assert length == len(body)
    assert body.decode("UTF-16-LE") == "abc"


def test_odbc_connection_string_contains_driver_and_encrypt():
    conn = _odbc_connection_string("server.fabric.microsoft.com", "Lakehouse")
    assert "ODBC Driver 18" in conn
    assert "Server=server.fabric.microsoft.com,1433" in conn
    assert "Database=Lakehouse" in conn
    assert "Encrypt=yes" in conn
    assert "Pooling=Yes" in conn
    assert "LoginTimeout=30" in conn
    assert "Timeout=30" in conn
    # Never embed credentials / tokens in the string builder.
    assert "token" not in conn.lower()
    assert "Password" not in conn
    assert "PWD=" not in conn.upper()


def test_odbc_connection_string_configurable_pooling_and_timeouts():
    conn = _odbc_connection_string(
        "srv",
        "db",
        pooling=False,
        login_timeout_seconds=15,
        connection_timeout_seconds=45,
    )
    assert "Pooling=No" in conn
    assert "LoginTimeout=15" in conn
    assert "Timeout=45" in conn


def test_check_connection_reports_missing_config():
    s = Settings(_env_file=None)
    svc = FabricReadService(settings=s, authenticator=MagicMock())
    status = svc.check_connection()
    assert status.connected is False
    assert "FABRIC_SQL_SERVER" in status.message


def test_list_employees_uses_parameters(monkeypatch):
    s = Settings(
        _env_file=None,
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="srv",
        FABRIC_SQL_DATABASE="db",
    )
    auth = MagicMock()
    svc = FabricReadService(settings=s, authenticator=auth)

    cursor = MagicMock()
    cursor.description = [
        ("employee_id",),
        ("name",),
        ("department",),
        ("salary",),
        ("status",),
        ("version",),
        ("created_at",),
        ("updated_at",),
    ]
    cursor.fetchall.return_value = [
        (1, "Ava", "Engineering", 100, "Active", 1, None, None)
    ]

    conn = MagicMock()
    conn.cursor.return_value = cursor
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)

    monkeypatch.setattr(svc, "_connect", MagicMock(return_value=conn))
    df = svc.list_employees(search="Ava", department="Engineering")

    assert len(df) == 1
    assert df.iloc[0]["name"] == "Ava"
    sql_arg = cursor.execute.call_args[0][0]
    params_arg = cursor.execute.call_args[0][1]
    assert "LIKE ?" in sql_arg
    assert "department = ?" in sql_arg
    assert params_arg[2] == "Engineering"


def test_list_employees_propagates_auth_error(monkeypatch):
    s = Settings(
        _env_file=None,
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="srv",
        FABRIC_SQL_DATABASE="db",
    )
    svc = FabricReadService(settings=s, authenticator=MagicMock())
    monkeypatch.setattr(
        svc, "_connect", MagicMock(side_effect=AuthError("token failed"))
    )
    with pytest.raises(AuthError, match="token failed"):
        svc.list_employees()


def test_list_employees_wraps_unexpected_errors(monkeypatch):
    s = Settings(
        _env_file=None,
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="srv",
        FABRIC_SQL_DATABASE="db",
    )
    svc = FabricReadService(settings=s, authenticator=MagicMock())
    monkeypatch.setattr(
        svc, "_connect", MagicMock(side_effect=RuntimeError("boom"))
    )
    with pytest.raises(FabricReadError, match="Failed to read employees"):
        svc.list_employees()


def test_close_odbc_connection_is_idempotent_and_skips_already_closed():
    conn = MagicMock()
    conn.closed = False

    def close():
        conn.closed = True

    conn.close.side_effect = close
    close_odbc_connection(conn)
    close_odbc_connection(conn)
    conn.close.assert_called_once()

    already = MagicMock()
    already.closed = True
    close_odbc_connection(already)
    already.close.assert_not_called()


def test_open_connection_closes_on_success_and_exception(monkeypatch):
    s = Settings(
        _env_file=None,
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="srv",
        FABRIC_SQL_DATABASE="db",
    )
    svc = FabricReadService(settings=s, authenticator=MagicMock())
    conn = MagicMock()
    monkeypatch.setattr(svc, "_connect", MagicMock(return_value=conn))

    with svc.open_connection() as yielded:
        assert yielded is conn
    conn.close.assert_called_once()

    conn2 = MagicMock()
    monkeypatch.setattr(svc, "_connect", MagicMock(return_value=conn2))
    with pytest.raises(RuntimeError, match="boom"):
        with svc.open_connection():
            raise RuntimeError("boom")
    conn2.close.assert_called_once()


def test_get_employee_reuses_provided_connection(monkeypatch):
    s = Settings(
        _env_file=None,
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="srv",
        FABRIC_SQL_DATABASE="db",
    )
    svc = FabricReadService(settings=s, authenticator=MagicMock())
    connect = MagicMock()
    monkeypatch.setattr(svc, "_connect", connect)

    cursor = MagicMock()
    cursor.description = [
        ("employee_id",),
        ("name",),
        ("department",),
        ("salary",),
        ("status",),
        ("version",),
        ("created_at",),
        ("updated_at",),
    ]
    cursor.fetchall.return_value = [
        (9, "N", "Sales", 10, "Active", 1, None, None)
    ]
    shared = MagicMock()
    shared.cursor.return_value = cursor

    row = svc.get_employee(9, connection=shared)
    assert row is not None
    assert int(row["employee_id"]) == 9
    connect.assert_not_called()
    cursor.execute.assert_called_once()


def test_warmup_connection_runs_select_one(monkeypatch):
    s = Settings(
        _env_file=None,
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="srv",
        FABRIC_SQL_DATABASE="db",
    )
    svc = FabricReadService(settings=s, authenticator=MagicMock())
    cursor = MagicMock()
    cursor.fetchone.return_value = (1,)
    conn = MagicMock()
    conn.cursor.return_value = cursor
    monkeypatch.setattr(svc, "_connect", MagicMock(return_value=conn))

    elapsed = svc.warmup_connection()
    assert elapsed >= 0
    cursor.execute.assert_called_once_with("SELECT 1 AS ok")
    conn.close.assert_called_once()


def test_settings_sql_odbc_and_warmup_defaults():
    s = Settings(_env_file=None)
    assert s.fabric_sql_odbc_pooling is True
    assert s.fabric_sql_login_timeout_seconds == 30
    assert s.fabric_sql_connection_timeout_seconds == 30
    assert s.fabric_sql_warmup_enabled is False
