"""Unit tests for Fabric SQL read helpers (no live Fabric calls)."""

from __future__ import annotations

import struct
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from config.settings import Settings, clear_settings_cache
from services.auth import reset_authenticator
from services.fabric_read import (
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

    fake_df = pd.DataFrame(
        [{"employee_id": 1, "name": "A", "department": "Engineering"}]
    )

    captured = {}

    def fake_read_sql(sql, conn, params=None):
        captured["sql"] = sql
        captured["params"] = params
        return fake_df

    conn = MagicMock()
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)

    monkeypatch.setattr(svc, "_connect", MagicMock(return_value=conn))
    with patch("services.fabric_read.pd.read_sql", side_effect=fake_read_sql):
        df = svc.list_employees(search="Ava", department="Engineering")

    assert len(df) == 1
    assert "LIKE ?" in captured["sql"]
    assert "department = ?" in captured["sql"]
    assert captured["params"][2] == "Engineering"
