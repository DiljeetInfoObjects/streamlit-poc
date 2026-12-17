"""Unit tests for Customer Calling configuration."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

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
    assert s.sqlite_db_path == "data/customers.db"
    assert s.fabric_schema == "dbo"
    assert s.fabric_customers_table == "customers_poc"
    assert s.customers_qualified_name == "[dbo].[customers_poc]"
    assert s.customer_page_cache_ttl_seconds == 60
    assert "database.windows.net" in s.fabric_sql_scope
    assert not hasattr(s, "fabric_write_mode")
    assert not hasattr(s, "fabric_notebook_id")
    assert not hasattr(s, "fabric_api_scope")


def test_qualified_table_name_escapes_brackets():
    s = Settings(
        _env_file=None,
        FABRIC_SCHEMA="dbo",
        FABRIC_CUSTOMERS_TABLE="cust]omers",
    )
    assert s.customers_qualified_name == "[dbo].[cust]]omers]"


def test_require_sql_config_lists_missing():
    s = Settings(_env_file=None, AUTH_MODE="default")
    with pytest.raises(ValueError, match="FABRIC_SQL_SERVER") as caught:
        s.require_sql_config()
    message = str(caught.value)
    assert "FABRIC_SQL_DATABASE" in message
    assert "AZURE_TENANT_ID" not in message
    assert "AZURE_CLIENT_SECRET" not in message


def test_production_defaults_need_only_fabric_endpoints():
    s = Settings(
        _env_file=None,
        DATA_BACKEND="fabric",
        AUTH_MODE="default",
        FABRIC_WORKSPACE_ID="ws",
        FABRIC_LAKEHOUSE_ID="lh",
        FABRIC_SQL_SERVER="sql.example",
        FABRIC_SQL_DATABASE="db",
    )
    s.require_sql_config()
    assert s.azure_tenant_id is None
    assert s.azure_client_id is None
    assert s.azure_client_secret is None
    assert s.fabric_schema == "dbo"
    assert s.fabric_customers_table == "customers_poc"
    assert s.fabric_sql_scope == "https://database.windows.net/.default"
    assert s.onelake_storage_scope == "https://storage.azure.com/.default"
    assert s.fabric_sql_odbc_pooling is True
    assert s.log_level == "INFO"
    assert s.customer_page_cache_ttl_seconds == 60


def test_blank_optional_values_use_defaults():
    s = Settings(
        _env_file=None,
        AZURE_CLIENT_ID="  ",
        FABRIC_SQL_SCOPE="",
        ONELAKE_STORAGE_SCOPE="  ",
    )
    assert s.azure_client_id is None
    assert s.fabric_sql_scope == "https://database.windows.net/.default"
    assert s.onelake_storage_scope == "https://storage.azure.com/.default"


def test_auth_mode_normalized():
    s = Settings(_env_file=None, AUTH_MODE="DEFAULT")
    assert s.auth_mode == AuthMode.DEFAULT


def test_unknown_backend_fails_validation():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, DATA_BACKEND="warehouse")
