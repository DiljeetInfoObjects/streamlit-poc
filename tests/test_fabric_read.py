"""Unit tests for Fabric SQL read helpers (no live Fabric calls)."""

from __future__ import annotations

import struct
from unittest.mock import MagicMock

import pytest

from config.settings import Settings, clear_settings_cache
from services.auth import AuthError, reset_authenticator
from services.fabric_read import (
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


def test_list_customers_page_uses_parameters(monkeypatch):
    s = Settings(
        _env_file=None,
        AZURE_TENANT_ID="t",
        FABRIC_SQL_SERVER="srv",
        FABRIC_SQL_DATABASE="db",
    )
    svc = FabricReadService(settings=s, authenticator=MagicMock())

    cursor = MagicMock()
    descriptions = [
        [("total",)],
        [
            ("customer_id",),
            ("customer_name",),
            ("city",),
            ("segment",),
            ("called",),
        ],
    ]
    frames = [[(1,)], [("C1", "Ada", "Austin", "A", None)]]

    def execute(sql, params=None):
        cursor.description = descriptions.pop(0)
        cursor.fetchall.return_value = frames.pop(0)

    cursor.execute.side_effect = execute
    conn = MagicMock()
    conn.cursor.return_value = cursor
    monkeypatch.setattr(svc, "_connect", MagicMock(return_value=conn))

    df, total = svc.list_customers_page(search="Ada", called_filter="Not Called")
    assert total == 1
    assert df.iloc[0]["customer_id"] == "C1"
    sqls = [call.args[0] for call in cursor.execute.call_args_list]
    assert any("CHARINDEX(LOWER(?), LOWER(customer_name))" in sql for sql in sqls)
    assert any("called = 0 OR called IS NULL" in sql for sql in sqls)
    assert all("phone" not in sql for sql in sqls)
    page_params = cursor.execute.call_args_list[1].args[1]
    assert page_params[:2] == ["Ada", "Ada"]


def test_list_customers_page_propagates_auth_error(monkeypatch):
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
        svc.list_customers_page()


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
