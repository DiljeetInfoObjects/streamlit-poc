#!/usr/bin/env python3
"""Isolated interactive Entra auth smoke test (no Fabric SQL/REST calls).

Uses the existing ``services.auth.FabricAuthenticator`` and ``.env`` settings.
Never prints, logs, or saves access token values.
"""

from __future__ import annotations

import base64
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

# Ensure project root is on sys.path when run as a script
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config.settings import clear_settings_cache, get_settings  # noqa: E402
from services.auth import (  # noqa: E402
    AuthError,
    FabricAuthenticator,
    TokenAudience,
    reset_authenticator,
)
from services.logging_config import configure_logging, get_logger  # noqa: E402

logger = get_logger("scripts.test_interactive_auth")

# Patterns that often indicate missing delegated permission / consent
_CONSENT_HINTS = re.compile(
    r"(AADSTS65001|AADSTS65004|AADSTS65005|AADSTS70011|consent|scope|"
    r"permission|unauthorized_client|invalid_grant|interaction_required)",
    re.IGNORECASE,
)


@dataclass
class AudienceResult:
    label: str
    scope_requested: str
    success: bool
    token_audience: Optional[str] = None
    expires_on: Optional[int] = None
    error_type: Optional[str] = None
    error_sanitized: Optional[str] = None
    missing_scope_hint: Optional[str] = None


def _b64url_json(segment: str) -> dict[str, Any]:
    padding = "=" * (-len(segment) % 4)
    raw = base64.urlsafe_b64decode(segment + padding)
    return json.loads(raw.decode("utf-8"))


def _safe_jwt_audience(token_value: str) -> Optional[str]:
    """Decode JWT payload for ``aud`` only. Never returns the token."""
    try:
        parts = token_value.split(".")
        if len(parts) < 2:
            return None
        payload = _b64url_json(parts[1])
        aud = payload.get("aud")
        if isinstance(aud, list):
            return ", ".join(str(a) for a in aud)
        if aud is None:
            return None
        return str(aud)
    except Exception:  # noqa: BLE001
        return None
    finally:
        # Discourage accidental reuse of the secret in this frame
        del token_value


def _sanitize_error(exc: BaseException) -> tuple[str, Optional[str]]:
    """Return (sanitized_message, missing_scope_hint). Never include tokens."""
    text = str(exc)
    # Strip anything that looks like a JWT
    text = re.sub(
        r"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}",
        "[jwt-redacted]",
        text,
    )
    # Collapse whitespace
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > 400:
        text = text[:400] + "…"

    missing: Optional[str] = None
    # AADSTS650057: resource not listed on the app registration
    resource_match = re.search(
        r"Resource value from request:\s*(https://[^\s.]+(?:\.[^\s.]+)*/?)",
        text,
        re.IGNORECASE,
    )
    if resource_match:
        resource = resource_match.group(1).rstrip(".")
        missing = f"{resource.rstrip('/')}/.default"
    else:
        scope_match = re.search(
            r"(https://[^\s\"']+/(?:\.default)?|[^\s\"']+/\.default)",
            text,
        )
        if scope_match and _CONSENT_HINTS.search(text):
            missing = scope_match.group(1)
        elif _CONSENT_HINTS.search(text):
            missing = "(see error; scope not clearly parseable)"

    return text, missing


def _acquire(auth: FabricAuthenticator, logical: TokenAudience, label: str) -> AudienceResult:
    scope = auth._scope_for(logical)  # noqa: SLF001 — intentional for reporting
    try:
        access = auth.get_access_token(logical)
        aud = _safe_jwt_audience(access.token)
        expires = access.expires_on
        # Drop reference to token material ASAP
        del access
        return AudienceResult(
            label=label,
            scope_requested=scope,
            success=True,
            token_audience=aud,
            expires_on=expires,
        )
    except AuthError as exc:
        sanitized, missing = _sanitize_error(exc)
        return AudienceResult(
            label=label,
            scope_requested=scope,
            success=False,
            error_type=type(exc).__name__,
            error_sanitized=sanitized,
            missing_scope_hint=missing,
        )
    except Exception as exc:  # noqa: BLE001
        sanitized, missing = _sanitize_error(exc)
        return AudienceResult(
            label=label,
            scope_requested=scope,
            success=False,
            error_type=type(exc).__name__,
            error_sanitized=sanitized,
            missing_scope_hint=missing,
        )


def _print_result(result: AudienceResult) -> None:
    status = "PASS" if result.success else "FAIL"
    print(f"\n[{status}] {result.label}")
    print(f"  scope_requested : {result.scope_requested}")
    if result.success:
        print(f"  token_audience  : {result.token_audience or '(could not decode aud)'}")
        print(f"  expires_on      : {result.expires_on}")
    else:
        print(f"  error_type      : {result.error_type}")
        print(f"  error           : {result.error_sanitized}")
        if result.missing_scope_hint:
            print(f"  missing_scope?  : {result.missing_scope_hint}")


def main() -> int:
    configure_logging("INFO")
    clear_settings_cache()
    reset_authenticator()

    settings = get_settings()
    print("=== Isolated interactive auth test ===")
    print("(No Fabric API or SQL calls; tokens are never printed.)")
    print(f"AUTH_MODE          : {settings.auth_mode.value}")
    print(f"AZURE_TENANT_ID    : {'set' if settings.azure_tenant_id else 'MISSING'}")
    print(f"AZURE_CLIENT_ID    : {'set' if settings.azure_client_id else 'MISSING'}")
    print(f"FABRIC_SQL_SCOPE   : {settings.fabric_sql_scope}")
    print(f"FABRIC_API_SCOPE   : {settings.fabric_api_scope}")

    if settings.auth_mode.value != "interactive":
        print("FAIL: AUTH_MODE must be 'interactive' for this test.")
        return 1
    if not settings.azure_tenant_id or not settings.azure_client_id:
        print("FAIL: AZURE_TENANT_ID and AZURE_CLIENT_ID are required.")
        return 1

    auth = FabricAuthenticator(settings=settings)
    print("\nOpening interactive browser sign-in (organizational account)…")
    print("Complete sign-in in the browser window if prompted.")

    # Touch credential first so sign-in happens once, then acquire each audience
    try:
        auth.get_credential()
    except AuthError as exc:
        sanitized, missing = _sanitize_error(exc)
        print("\n[FAIL] Credential bootstrap")
        print(f"  error: {sanitized}")
        if missing:
            print(f"  missing_scope?: {missing}")
        return 1

    results: list[AudienceResult] = []

    # Acquire each audience independently so results can be reported separately.
    sql = _acquire(
        auth,
        TokenAudience.FABRIC_SQL,
        "SQL audience (https://database.windows.net/)",
    )
    _print_result(sql)
    results.append(sql)

    fabric = _acquire(
        auth,
        TokenAudience.FABRIC_API,
        "Fabric REST audience (https://api.fabric.microsoft.com/)",
    )
    _print_result(fabric)
    results.append(fabric)

    def _admin_consent_required(result: AudienceResult) -> bool:
        text = (result.error_sanitized or "").lower()
        return any(
            needle in text
            for needle in (
                "aadsts65001",
                "aadsts90094",
                "admin consent",
                "admin approval",
                "need admin",
                "approval required",
            )
        )

    print("\n=== SUMMARY ===")
    print(f"SQL token     : {'PASS' if sql.success else 'FAIL'}")
    print(f"Fabric token  : {'PASS' if fabric.success else 'FAIL'}")
    overall = sql.success and fabric.success
    print(f"Overall       : {'PASS' if overall else 'FAIL'}")

    if any(_admin_consent_required(r) for r in results):
        print(
            "\nADMIN CONSENT / APPROVAL REQUIRED detected. "
            "Stopping without attempting admin consent."
        )
        return 2

    return 0 if overall else 1


if __name__ == "__main__":
    raise SystemExit(main())
