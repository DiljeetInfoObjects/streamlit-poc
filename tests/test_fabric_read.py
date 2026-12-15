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
