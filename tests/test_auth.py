"""Unit tests for authentication helpers (no live Entra calls)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from azure.core.credentials import AccessToken

from config.settings import AuthMode, Settings, clear_settings_cache
from services.auth import (
    AuthError,
    FabricAuthenticator,
    TokenAudience,
    reset_authenticator,
)


@pytest.fixture(autouse=True)
def _reset():
    clear_settings_cache()
    reset_authenticator()
    yield
    reset_authenticator()
    clear_settings_cache()


def _settings(**kwargs) -> Settings:
    base = {
        "AZURE_TENANT_ID": "11111111-1111-1111-1111-111111111111",
        "AUTH_MODE": "interactive",
    }
    base.update(kwargs)
    return Settings(_env_file=None, **base)


def test_interactive_requires_tenant():
    s = Settings(_env_file=None, AUTH_MODE="interactive")
    auth = FabricAuthenticator(settings=s)
    with pytest.raises(AuthError, match="AZURE_TENANT_ID"):
        auth.get_credential()


def test_client_secret_requires_all_fields():
    s = _settings(AUTH_MODE="client_secret", AZURE_CLIENT_ID="cid")
    auth = FabricAuthenticator(settings=s)
    with pytest.raises(AuthError, match="CLIENT_SECRET"):
        auth.get_credential()


def test_sql_scope_is_database_audience():
    s = _settings(FABRIC_SQL_SCOPE="https://database.windows.net/.default")
    auth = FabricAuthenticator(settings=s)
    mock_cred = MagicMock()
    mock_cred.get_token.return_value = AccessToken("sql-token-value", 1_700_000_000)
    with patch.object(auth, "get_credential", return_value=mock_cred):
        sql = auth.get_fabric_sql_token()

    assert sql.token == "sql-token-value"
    mock_cred.get_token.assert_called_once_with(
        "https://database.windows.net/.default"
    )
    assert not hasattr(auth, "get_fabric_api_token")


def test_token_info_does_not_expose_secret_in_repr_fields():
    s = _settings()
    auth = FabricAuthenticator(settings=s)
    mock_cred = MagicMock()
    mock_cred.get_token.return_value = AccessToken("super-secret", 99)
    with patch.object(auth, "get_credential", return_value=mock_cred):
        info = auth.get_token_info(TokenAudience.FABRIC_SQL)
    assert info.expires_on == 99
    assert info.audience == TokenAudience.FABRIC_SQL
    assert not hasattr(info, "token")


def test_empty_token_raises():
    s = _settings()
    auth = FabricAuthenticator(settings=s)
    mock_cred = MagicMock()
    mock_cred.get_token.return_value = AccessToken("", 99)
    with patch.object(auth, "get_credential", return_value=mock_cred):
        with pytest.raises(AuthError, match="Empty token"):
            auth.get_access_token(TokenAudience.FABRIC_SQL)


def test_build_interactive_credential():
    s = _settings(AZURE_CLIENT_ID="app-id")
    auth = FabricAuthenticator(settings=s)
    with patch("services.auth.InteractiveBrowserCredential") as mock_cls:
        mock_cls.return_value = MagicMock()
        cred = auth.get_credential()
        mock_cls.assert_called_once()
        kwargs = mock_cls.call_args.kwargs
        assert kwargs["tenant_id"] == s.azure_tenant_id
        assert kwargs["client_id"] == "app-id"
        assert cred is mock_cls.return_value


def test_storage_credential_uses_client_secret_only_when_selected():
    from services.auth import build_storage_credential

    explicit = _settings(
        AUTH_MODE="client_secret",
        AZURE_CLIENT_ID="cid",
        AZURE_CLIENT_SECRET="sec",
    )
    with patch("services.auth.ClientSecretCredential") as secret_cls:
        secret_cls.return_value = MagicMock()
        build_storage_credential(explicit)
        secret_cls.assert_called_once()

    hosted = _settings(
        AUTH_MODE="default",
        AZURE_CLIENT_ID="cid",
        AZURE_CLIENT_SECRET="sec",
    )
    with patch("services.auth.DefaultAzureCredential") as default_cls:
        default_cls.return_value = MagicMock()
        build_storage_credential(hosted)
        kwargs = default_cls.call_args.kwargs
        assert kwargs["exclude_environment_credential"] is True
        assert kwargs["exclude_interactive_browser_credential"] is True
        assert kwargs["managed_identity_client_id"] == "cid"
        default_cls.reset_mock()

    system = _settings(AUTH_MODE="default", AZURE_CLIENT_SECRET="sec")
    with patch("services.auth.DefaultAzureCredential") as system_cls:
        system_cls.return_value = MagicMock()
        build_storage_credential(system)
        assert system_cls.call_args.kwargs["managed_identity_client_id"] is None


def test_default_credential_excludes_interactive_browser():
    """Hosted AUTH_MODE=default must not enable browser or environment secrets."""
    s = _settings(AUTH_MODE="default")
    auth = FabricAuthenticator(settings=s)
    with patch("services.auth.DefaultAzureCredential") as mock_cls:
        mock_cls.return_value = MagicMock()
        cred = auth.get_credential()
        mock_cls.assert_called_once()
        assert mock_cls.call_args.kwargs["exclude_interactive_browser_credential"] is True
        assert mock_cls.call_args.kwargs["exclude_environment_credential"] is True
        assert mock_cls.call_args.kwargs["managed_identity_client_id"] is None
        assert cred is mock_cls.return_value


def test_real_default_credential_accepts_identity_arguments():
    """The installed azure-identity build must accept this managed-identity shape."""
    from azure.identity import DefaultAzureCredential

    kwargs = {
        "exclude_interactive_browser_credential": True,
        "exclude_environment_credential": True,
        "managed_identity_client_id": None,
    }
    assert DefaultAzureCredential(**kwargs)
    kwargs["managed_identity_client_id"] = "00000000-0000-0000-0000-000000000000"
    assert DefaultAzureCredential(**kwargs)


def test_user_assigned_identity_uses_client_id_without_a_secret():
    s = _settings(AUTH_MODE="default", AZURE_CLIENT_ID="mi-client", AZURE_CLIENT_SECRET="sec")
    auth = FabricAuthenticator(settings=s)
    with patch("services.auth.DefaultAzureCredential") as mock_cls:
        mock_cls.return_value = MagicMock()
        auth.get_credential()
        assert mock_cls.call_args.kwargs["managed_identity_client_id"] == "mi-client"
        assert mock_cls.call_args.kwargs["exclude_environment_credential"] is True
