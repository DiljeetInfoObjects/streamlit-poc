"""Microsoft Entra ID authentication for Fabric SQL and OneLake.

SQL analytics uses ``https://database.windows.net/.default``. OneLake uses a
separate storage credential and ``https://storage.azure.com/.default``.
Token values are never logged.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from enum import Enum
from typing import Optional, Protocol

from azure.core.credentials import AccessToken, TokenCredential
from azure.identity import (
    ClientSecretCredential,
    DefaultAzureCredential,
    InteractiveBrowserCredential,
)

from config.settings import AuthMode, Settings, get_settings
from services.logging_config import get_logger

logger = get_logger(__name__)


class TokenAudience(str, Enum):
    """Logical audiences used by Customer Calling."""

    FABRIC_SQL = "fabric_sql"


class AuthError(Exception):
    """Raised when authentication cannot be completed."""


class CredentialProvider(Protocol):
    """Protocol for obtaining an Azure TokenCredential."""

    def get_credential(self) -> TokenCredential: ...


@dataclass(frozen=True)
class TokenInfo:
    """Metadata about an acquired token (never includes the secret value)."""

    audience: TokenAudience
    expires_on: int
    token_type: str = "Bearer"


def _default_credential(settings: Settings) -> DefaultAzureCredential:
    """Managed identity chain for App Service.

    ``managed_identity_client_id=None`` forces a system-assigned identity.
    azure-identity otherwise reads ``AZURE_CLIENT_ID`` from the environment
    and treats it as a user-assigned identity. A non-empty client id is
    passed only for ``AUTH_MODE=default``. Environment client secrets stay
    excluded so a leftover secret cannot override the identity.
    """
    client_id = settings.azure_client_id if settings.auth_mode == AuthMode.DEFAULT else None
    logger.info(
        "Using DefaultAzureCredential (managed identity / chained, user_assigned=%s)",
        bool(client_id),
    )
    return DefaultAzureCredential(
        exclude_interactive_browser_credential=True,
        exclude_environment_credential=True,
        managed_identity_client_id=client_id,
    )


def _build_credential(settings: Settings) -> TokenCredential:
    """Build the appropriate Azure credential from settings."""
    mode = settings.auth_mode
    tenant_id = settings.azure_tenant_id
    client_id = settings.azure_client_id

    if mode == AuthMode.INTERACTIVE:
        if not tenant_id:
            raise AuthError(
                "AZURE_TENANT_ID is required for interactive authentication."
            )
        kwargs: dict = {"tenant_id": tenant_id}
        if client_id:
            kwargs["client_id"] = client_id
        logger.info(
            "Using InteractiveBrowserCredential (tenant=%s, client_id=%s)",
            tenant_id,
            client_id or "(Azure CLI / default public client)",
        )
        return InteractiveBrowserCredential(**kwargs)

    if mode == AuthMode.CLIENT_SECRET:
        if not tenant_id or not client_id or not settings.azure_client_secret:
            raise AuthError(
                "AUTH_MODE=client_secret requires AZURE_TENANT_ID, "
                "AZURE_CLIENT_ID, and AZURE_CLIENT_SECRET."
            )
        logger.info(
            "Using ClientSecretCredential (tenant=%s, client_id=%s)",
            tenant_id,
            client_id,
        )
        return ClientSecretCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            client_secret=settings.azure_client_secret,
        )

    # AuthMode.DEFAULT — managed identity on App Service, Azure CLI locally.
    return _default_credential(settings)


def build_storage_credential(settings: Settings) -> TokenCredential:
    """Credential for OneLake. Client secret is used only when explicitly selected.

    Interactive mode does not open a browser for storage. Hosted default mode
    uses the same managed-identity chain as SQL and ignores AZURE_CLIENT_SECRET.
    """
    if settings.auth_mode == AuthMode.CLIENT_SECRET:
        return _build_credential(settings)
    return _default_credential(settings)


class FabricAuthenticator:
    """Acquire Entra tokens for the Fabric SQL analytics endpoint."""

    def __init__(self, settings: Optional[Settings] = None) -> None:
        self._settings = settings or get_settings()
        self._credential: Optional[TokenCredential] = None

    @property
    def settings(self) -> Settings:
        return self._settings

    def get_credential(self) -> TokenCredential:
        """Return (and cache) the configured TokenCredential."""
        if self._credential is None:
            self._credential = _build_credential(self._settings)
        return self._credential

    def _scope_for(self, audience: TokenAudience) -> str:
        if audience == TokenAudience.FABRIC_SQL:
            return self._settings.fabric_sql_scope
        raise AuthError(f"Unknown token audience: {audience}")

    def get_access_token(self, audience: TokenAudience) -> AccessToken:
        """Acquire an access token for the given audience.

        The token value itself is never logged.
        """
        scope = self._scope_for(audience)
        credential = self.get_credential()
        logger.info("Requesting Entra token for audience=%s scope=%s", audience.value, scope)
        started = time.perf_counter()
        try:
            token = credential.get_token(scope)
        except Exception as exc:  # noqa: BLE001 — surface as AuthError
            logger.error(
                "Failed to acquire token for audience=%s: %s",
                audience.value,
                type(exc).__name__,
            )
            raise AuthError(
                f"Failed to acquire token for {audience.value}: {exc}"
            ) from exc

        if not token or not token.token:
            raise AuthError(f"Empty token returned for audience={audience.value}")

        duration_ms = (time.perf_counter() - started) * 1000.0
        logger.info(
            "fabric_auth.token_duration_ms=%.1f audience=%s expires_on=%s",
            duration_ms,
            audience.value,
            token.expires_on,
        )
        return token

    def get_token_info(self, audience: TokenAudience) -> TokenInfo:
        """Acquire a token and return non-sensitive metadata only."""
        token = self.get_access_token(audience)
        return TokenInfo(audience=audience, expires_on=token.expires_on)

    def get_fabric_sql_token(self) -> AccessToken:
        """Token for Fabric Lakehouse SQL analytics endpoint (ODBC)."""
        return self.get_access_token(TokenAudience.FABRIC_SQL)

    def reset(self) -> None:
        """Drop cached credential (forces re-auth on next call)."""
        self._credential = None
        logger.info("Authenticator credential cache cleared")


# Module-level singleton used by Streamlit services
_authenticator: Optional[FabricAuthenticator] = None


def get_authenticator(settings: Optional[Settings] = None) -> FabricAuthenticator:
    """Return a process-wide FabricAuthenticator instance."""
    global _authenticator
    if _authenticator is None or (
        settings is not None and settings is not _authenticator.settings
    ):
        _authenticator = FabricAuthenticator(settings=settings)
    return _authenticator


def reset_authenticator() -> None:
    """Reset the module-level authenticator (tests / logout)."""
    global _authenticator
    if _authenticator is not None:
        _authenticator.reset()
    _authenticator = None
