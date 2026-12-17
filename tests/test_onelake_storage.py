"""OneLake path and storage-token behaviour for customer writes."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock, patch

import pytest

from config.settings import Settings
from services.fabric_delta_write import (
    STORAGE_SCOPE,
    FabricDeltaWriteError,
    FabricDeltaWriteService,
    build_storage_options,
    build_table_uri,
)


def _settings(**overrides) -> Settings:
    values = {
        "DATA_BACKEND": "fabric",
        "AUTH_MODE": "default",
        "AZURE_TENANT_ID": "tenant",
        "FABRIC_WORKSPACE_ID": "ws",
        "FABRIC_LAKEHOUSE_ID": "lh",
        "FABRIC_SCHEMA": "dbo",
        "FABRIC_CUSTOMERS_TABLE": "customers_poc",
        "FABRIC_SQL_SERVER": "sql.example",
        "FABRIC_SQL_DATABASE": "db",
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def test_build_table_uri_guid_form():
    uri = build_table_uri(
        workspace_id="ws",
        lakehouse_id="lh",
        schema="dbo",
        table="customers_poc",
    )
    assert uri == (
        "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/dbo/customers_poc"
    )


def test_storage_options_verified_profile():
    assert build_storage_options("secret-token") == {
        "azure_storage_account_name": "onelake",
        "azure_storage_token": "secret-token",
        "azure_use_fabric_endpoint": "true",
    }


def test_customers_uri_uses_settings_guids():
    svc = FabricDeltaWriteService(
        _settings(
            FABRIC_WORKSPACE_ID="23adfd69-ws",
            FABRIC_LAKEHOUSE_ID="4963fb44-lh",
        ),
        token_provider=lambda: "tok",
    )
    uri = svc.customers_uri()
    assert "23adfd69-ws@" in uri
    assert uri.endswith("/4963fb44-lh/Tables/dbo/customers_poc")


def test_acquire_storage_token_success():
    credential = MagicMock()
    token = MagicMock(token="storage-tok", expires_on=123)
    credential.get_token.return_value = token
    svc = FabricDeltaWriteService(_settings(), credential=credential)
    assert svc.acquire_storage_token() == "storage-tok"
    credential.get_token.assert_called_once_with(STORAGE_SCOPE)


def test_acquire_storage_token_failure():
    credential = MagicMock()
    credential.get_token.side_effect = RuntimeError("no mi")
    svc = FabricDeltaWriteService(_settings(), credential=credential)
    with pytest.raises(FabricDeltaWriteError, match="Failed to acquire"):
        svc.acquire_storage_token()


def test_default_storage_credential_ignores_environment_secret():
    with patch("services.auth.DefaultAzureCredential") as mock_cls:
        mock_cred = MagicMock()
        mock_cred.get_token.return_value = MagicMock(token="t", expires_on=1)
        mock_cls.return_value = mock_cred
        svc = FabricDeltaWriteService(
            _settings(AZURE_CLIENT_ID="cid", AZURE_CLIENT_SECRET="sec")
        )
        svc.acquire_storage_token()
        mock_cls.assert_called_once_with(
            exclude_interactive_browser_credential=True,
            exclude_environment_credential=True,
            managed_identity_client_id="cid",
        )


def test_storage_scope_can_be_overridden():
    credential = MagicMock()
    credential.get_token.return_value = MagicMock(token="storage-tok", expires_on=1)
    svc = FabricDeltaWriteService(
        _settings(ONELAKE_STORAGE_SCOPE="https://storage.azure.com/custom"),
        credential=credential,
    )
    assert svc.acquire_storage_token() == "storage-tok"
    credential.get_token.assert_called_once_with("https://storage.azure.com/custom")


def test_token_never_appears_in_logs(caplog):
    table = MagicMock()
    table.version.return_value = 1

    def factory(uri, options):
        assert options["azure_storage_token"] == "super-secret"
        return table

    svc = FabricDeltaWriteService(
        _settings(),
        token_provider=lambda: "super-secret",
        delta_table_factory=factory,
    )
    with caplog.at_level(logging.INFO):
        svc._open_table(svc.customers_uri(), purpose="test")
    joined = " ".join(record.message for record in caplog.records)
    assert "super-secret" not in joined
    assert "azure_storage_token" in joined
