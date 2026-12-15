#!/usr/bin/env python3
"""Temporary read-only OneLake Delta diagnostic (Phase 2).

Uses the same Settings / FabricDeltaWriteService path as the Streamlit app,
then calls validate_tables() only. Never creates, updates, merges, deletes,
or submits notebook jobs. Never prints tokens or secrets.

Local:
  python scripts/validate_onelake_delta.py

Azure App Service (inside the *app* container with Managed Identity — not Kudu):
  python /app/scripts/validate_onelake_delta.py
  # or, if the script is not in the image:
  python /tmp/validate_onelake_delta.py
"""

from __future__ import annotations

import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def _sanitize_error(exc: BaseException) -> str:
    """Exception summary without JWT-shaped substrings."""
    import re

    text = f"{type(exc).__name__}: {exc}".replace("\n", " ").strip()
    text = re.sub(r"\x1b\[[0-9;]*m", "", text)
    parts = text.split()
    redacted = []
    for part in parts:
        if part.count(".") >= 2 and len(part) > 40:
            redacted.append("<redacted>")
        else:
            redacted.append(part)
    return " ".join(redacted)[:800]


def main() -> int:
    print("=== OneLake Delta validate_tables (read-only) ===")
    print("No create/update/merge/delete/notebook operations will run.")

    try:
        from config.settings import get_settings
        from services.fabric_delta_write import (
            CREATE_KEYS_TABLE,
            FabricDeltaWriteError,
            FabricDeltaWriteService,
        )
    except ImportError as exc:
        print(f"FAIL: import error (is deltalake / app code present?): {_sanitize_error(exc)}")
        return 2

    try:
        settings = get_settings()
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: could not load settings: {_sanitize_error(exc)}")
        return 2

    # Non-secret diagnostics only (GUIDs / names — never tokens).
    print(f"DATA_BACKEND={settings.data_backend.value}")
    print(f"FABRIC_WRITE_MODE={settings.fabric_write_mode.value} (diagnostic ignores mode)")
    print(f"AUTH_MODE={settings.auth_mode.value}")
    print(f"FABRIC_WORKSPACE_ID set={bool(settings.fabric_workspace_id)}")
    print(f"FABRIC_LAKEHOUSE_ID set={bool(settings.fabric_lakehouse_id)}")
    print(f"FABRIC_SCHEMA={settings.fabric_schema!r}")
    print(f"employees_table={settings.fabric_employees_table!r}")
    print(f"create_keys_table={CREATE_KEYS_TABLE!r}")

    try:
        svc = FabricDeltaWriteService(settings=settings)
        employees_uri = svc.employees_uri()
        keys_uri = svc.create_keys_uri()
    except FabricDeltaWriteError as exc:
        print(f"FAIL: configuration / service init: {_sanitize_error(exc)}")
        return 1
    except Exception as exc:  # noqa: BLE001
        # Type + sanitized message only — no traceback (may contain sensitive URLs).
        print(f"FAIL: unexpected init error: {_sanitize_error(exc)}")
        return 2

    print(f"employees_uri={employees_uri}")
    print(f"create_keys_uri={keys_uri}")
    print("Calling FabricDeltaWriteService.validate_tables() ...")

    try:
        versions = svc.validate_tables()
    except FabricDeltaWriteError as exc:
        print(f"FAIL: validate_tables: {_sanitize_error(exc)}")
        return 1
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: unexpected validate_tables error: {_sanitize_error(exc)}")
        return 2

    emp_v = versions.get("employees_version")
    keys_v = versions.get("employee_create_keys_version")
    print(f"SUCCESS: employees_version={emp_v}")
    print(f"SUCCESS: employee_create_keys_version={keys_v}")
    print("OneLake auth + Delta table open OK (read-only).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
