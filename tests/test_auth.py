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


def test_separate_scopes_for_sql_and_api():
    s = _settings(
        FABRIC_API_SCOPE="https://api.fabric.microsoft.com/.default",
        FABRIC_SQL_SCOPE="https://database.windows.net/.default",
    )
    auth = FabricAuthenticator(settings=s)
    mock_cred = MagicMock()
    mock_cred.get_token.side_effect = [
        AccessToken("sql-token-value", 1_700_000_000),
        AccessToken("api-token-value", 1_700_000_100),
    ]
    with patch.object(auth, "get_credential", return_value=mock_cred):
        sql = auth.get_fabric_sql_token()
        api = auth.get_fabric_api_token()

    assert sql.token == "sql-token-value"
    assert api.token == "api-token-value"
    scopes = [c.args[0] for c in mock_cred.get_token.call_args_list]
    assert scopes[0] == "https://database.windows.net/.default"
    assert scopes[1] == "https://api.fabric.microsoft.com/.default"


def test_token_info_does_not_expose_secret_in_repr_fields():
    s = _settings()
    auth = FabricAuthenticator(settings=s)
    mock_cred = MagicMock()
    mock_cred.get_token.return_value = AccessToken("super-secret", 99)
    with patch.object(auth, "get_credential", return_value=mock_cred):
        info = auth.get_token_info(TokenAudience.FABRIC_API)
    assert info.expires_on == 99
    assert info.audience == TokenAudience.FABRIC_API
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


def test_default_credential_excludes_interactive_browser():
    """ACA / headless: AUTH_MODE=default must not enable browser credential."""
    s = _settings(AUTH_MODE="default")
    auth = FabricAuthenticator(settings=s)
    with patch("services.auth.DefaultAzureCredential") as mock_cls:
        mock_cls.return_value = MagicMock()
        cred = auth.get_credential()
        mock_cls.assert_called_once()
        assert mock_cls.call_args.kwargs["exclude_interactive_browser_credential"] is True
        assert cred is mock_cls.return_value
