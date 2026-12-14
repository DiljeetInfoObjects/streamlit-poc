"""Unit tests for configuration settings."""

from __future__ import annotations

import pytest

from config.settings import AuthMode, Settings, clear_settings_cache


@pytest.fixture(autouse=True)
def _clear_cache():
    clear_settings_cache()
    yield
    clear_settings_cache()


def test_defaults():
    s = Settings(_env_file=None)
    assert s.auth_mode == AuthMode.INTERACTIVE
    assert s.data_backend.value == "local"
    assert s.sqlite_db_path == "data/employees.db"
    assert s.fabric_schema == "dbo"
    assert s.fabric_employees_table == "employees"
    assert "api.fabric.microsoft.com" in s.fabric_api_scope
    assert "database.windows.net" in s.fabric_sql_scope


def test_qualified_table_name_escapes_brackets():
    s = Settings(
        _env_file=None,
        FABRIC_SCHEMA="dbo",
        FABRIC_EMPLOYEES_TABLE="emp]oyees",
    )
    assert s.employees_qualified_name == "[dbo].[emp]]oyees]"


def test_require_sql_config_lists_missing():
    s = Settings(_env_file=None)
    with pytest.raises(ValueError, match="FABRIC_SQL_SERVER"):
        s.require_sql_config()


def test_require_write_config_lists_missing():
    s = Settings(_env_file=None, AZURE_TENANT_ID="t")
    with pytest.raises(ValueError, match="FABRIC_WORKSPACE_ID"):
        s.require_write_config()


def test_auth_mode_normalized():
    s = Settings(_env_file=None, AUTH_MODE="DEFAULT")
    assert s.auth_mode == AuthMode.DEFAULT
