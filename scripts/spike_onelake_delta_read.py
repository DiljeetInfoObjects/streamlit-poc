#!/usr/bin/env python3
"""Phase 1 spike: read-only OneLake Delta access via deltalake + MI / DefaultAzureCredential.

Uses existing app settings (FABRIC_WORKSPACE_ID, FABRIC_LAKEHOUSE_ID, FABRIC_SCHEMA)
to build GUID-based ABFS URIs. FABRIC_LAKEHOUSE_ID must be the Lakehouse
*artifact* GUID (OneLake root), not the SQL Analytics Endpoint GUID.
Acquires a *storage* token separately (https://storage.azure.com/.default)
without changing application auth scopes.

This script never writes (no INSERT/UPDATE/DELETE/MERGE).
It never prints access tokens or secrets.

Usage (local, after az login or equivalent):
  pip install -r requirements-onelake-spike.txt
  python scripts/spike_onelake_delta_read.py

On Azure App Service, run the same command in SSH/Kudu or a one-off console
with the app settings already present and AUTH using Managed Identity.
"""

from __future__ import annotations

import sys
import traceback
from pathlib import Path
from typing import Any, Optional

# Allow `python scripts/...` from repo root
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

STORAGE_SCOPE = "https://storage.azure.com/.default"
CREATE_KEYS_TABLE = "employee_create_keys"

# Candidate storage_options key sets (object_store naming varies).
# First successful open wins; failures are reported without tokens.
STORAGE_OPTION_CANDIDATES: list[tuple[str, dict[str, str]]] = [
    (
        "azure_storage_token + azure_use_fabric_endpoint",
        {
            "azure_storage_account_name": "onelake",
            "azure_storage_token": "__TOKEN__",
            "azure_use_fabric_endpoint": "true",
        },
    ),
    (
        "bearer_token + use_fabric_endpoint",
        {
            "bearer_token": "__TOKEN__",
            "use_fabric_endpoint": "true",
        },
    ),
    (
        "bearer_token + azure_use_fabric_endpoint",
        {
            "azure_storage_account_name": "onelake",
            "bearer_token": "__TOKEN__",
            "azure_use_fabric_endpoint": "true",
        },
    ),
    (
        "azure_storage_token + use_fabric_endpoint",
        {
            "azure_storage_account_name": "onelake",
            "azure_storage_token": "__TOKEN__",
            "use_fabric_endpoint": "true",
        },
    ),
]


def _sanitize_error(exc: BaseException) -> str:
    import re

    text = f"{type(exc).__name__}: {exc}".replace("\n", " ").strip()
    text = re.sub(r"\x1b\[[0-9;]*m", "", text)  # strip ANSI colors from kernel errors
    # Belt-and-suspenders: redact JWT-shaped substrings
    parts = text.split()
    redacted = []
    for part in parts:
        if part.count(".") >= 2 and len(part) > 40 and part.startswith("eyJ"):
            redacted.append("[REDACTED_TOKEN]")
        else:
            redacted.append(part)
    text = " ".join(redacted)
    if len(text) > 300:
        text = text[:300] + "..."
    return text


def _table_uri_candidates(
    *,
    workspace_id: str,
    lakehouse_id: str,
    schema: str,
    table: str,
    lakehouse_display_name: Optional[str] = None,
) -> list[tuple[str, str]]:
    """Build candidate ABFS URIs (GUID-first; display-name variants as fallback).

    Microsoft OneLake GUID form omits ``.Lakehouse``; name form uses
    ``<name>.Lakehouse``. Schema folders may or may not appear under ``Tables/``.
    """
    ws = workspace_id.strip().strip("/")
    lh = lakehouse_id.strip().strip("/")
    sch = schema.strip().strip("/")
    tbl = table.strip().strip("/")
    host = "onelake.dfs.fabric.microsoft.com"
    candidates: list[tuple[str, str]] = [
        (
            "guid + Tables/schema/table",
            f"abfss://{ws}@{host}/{lh}/Tables/{sch}/{tbl}",
        ),
        (
            "guid + Tables/table",
            f"abfss://{ws}@{host}/{lh}/Tables/{tbl}",
        ),
    ]
    if lakehouse_display_name:
        name = lakehouse_display_name.strip().strip("/")
        # Name-based item segment requires item type suffix per OneLake docs.
        candidates.extend(
            [
                (
                    "guid-workspace + name.Lakehouse + Tables/schema/table",
                    f"abfss://{ws}@{host}/{name}.Lakehouse/Tables/{sch}/{tbl}",
                ),
                (
                    "guid-workspace + name.Lakehouse + Tables/table",
                    f"abfss://{ws}@{host}/{name}.Lakehouse/Tables/{tbl}",
                ),
            ]
        )
    return candidates


def _materialize_options(template: dict[str, str], token: str) -> dict[str, str]:
    return {k: (token if v == "__TOKEN__" else v) for k, v in template.items()}


def _option_labels(options: dict[str, str]) -> str:
    """Safe summary of option keys (never values)."""
    return "{" + ", ".join(sorted(options.keys())) + "}"


def acquire_storage_token() -> str:
    from azure.identity import DefaultAzureCredential

    print("Auth: acquiring storage token via DefaultAzureCredential ...")
    credential = DefaultAzureCredential(exclude_interactive_browser_credential=False)
    # Local spike may use az login / VS Code / interactive chain.
    # On App Service, MI is used automatically.
    token = credential.get_token(STORAGE_SCOPE)
    if not token or not token.token:
        raise RuntimeError("Empty storage token returned")
    print(f"Auth: SUCCESS (scope={STORAGE_SCOPE}, expires_on={token.expires_on})")
    return token.token


def open_table_readonly(
    uri: str,
    token: str,
    *,
    preferred_profile: Optional[str] = None,
) -> tuple[Optional[Any], Optional[str], Optional[str]]:
    """Try storage_options candidates until DeltaTable opens.

    Returns (table, candidate_name, error_message).
    When ``preferred_profile`` is set, try that profile only (after discovery).
    """
    from deltalake import DeltaTable

    candidates = STORAGE_OPTION_CANDIDATES
    if preferred_profile:
        candidates = [c for c in STORAGE_OPTION_CANDIDATES if c[0] == preferred_profile]
        if not candidates:
            candidates = STORAGE_OPTION_CANDIDATES

    last_error: Optional[str] = None
    for name, template in candidates:
        options = _materialize_options(template, token)
        print(f"  Trying storage_options profile: {name} keys={_option_labels(options)}")
        try:
            table = DeltaTable(uri, storage_options=options)
            print(f"  Open: SUCCESS with profile '{name}'")
            return table, name, None
        except Exception as exc:  # noqa: BLE001 — spike diagnostics
            last_error = _sanitize_error(exc)
            print(f"  Open: FAIL with profile '{name}': {last_error}")
            # If the backend reached OneLake Fabric endpoints, keep this profile
            # for subsequent URI probes (options themselves are accepted).
            if "onelake." in last_error.lower() or "fabric.microsoft.com" in last_error.lower():
                return None, name, last_error
    return None, None, last_error or "All storage_options profiles failed"


def inspect_table(
    label: str,
    uri_candidates: list[tuple[str, str]],
    token: str,
    *,
    preferred_profile: Optional[str] = None,
) -> Optional[str]:
    """Inspect one logical table. Returns winning storage_options profile if any."""
    print("")
    print(f"=== Table: {label} ===")
    last_err: Optional[str] = None
    discovered_profile = preferred_profile
    for uri_label, uri in uri_candidates:
        print(f"URI candidate ({uri_label}): {uri}")
        table, profile, err = open_table_readonly(
            uri, token, preferred_profile=discovered_profile
        )
        if profile and not discovered_profile:
            discovered_profile = profile
        if table is None:
            last_err = err
            continue

        try:
            version = table.version()
        except Exception as exc:  # noqa: BLE001
            print(f"Delta version: FAIL ({_sanitize_error(exc)})")
        else:
            print(f"Delta version: {version}")

        try:
            row_count = table.to_pyarrow_table().num_rows
        except Exception as exc:  # noqa: BLE001
            try:
                files = table.files()
                print(
                    f"Row count: FAIL ({_sanitize_error(exc)}); "
                    f"data_files={len(files)}"
                )
            except Exception as exc2:  # noqa: BLE001
                print(f"Row count: FAIL ({_sanitize_error(exc2)})")
        else:
            print(f"Row count: {row_count}")

        print(
            f"Result: OK (uri='{uri_label}', storage_options profile='{profile}')"
        )
        return profile

    print(f"Result: OPEN_FAILED ({last_err or 'no URI candidates succeeded'})")
    return discovered_profile


def main() -> int:
    print("OneLake delta-rs read-only spike (Phase 1)")
    print("Writes are disabled; notebook write path is untouched.")
    print("")

    try:
        from config.settings import clear_settings_cache, get_settings

        clear_settings_cache()
        settings = get_settings()
    except Exception as exc:  # noqa: BLE001
        print(f"Config: FAIL ({_sanitize_error(exc)})")
        return 1

    workspace_id = settings.fabric_workspace_id
    lakehouse_id = settings.fabric_lakehouse_id
    schema = settings.fabric_schema or "dbo"
    employees_table = settings.fabric_employees_table or "employees"

    missing = [
        name
        for name, value in (
            ("FABRIC_WORKSPACE_ID", workspace_id),
            ("FABRIC_LAKEHOUSE_ID", lakehouse_id),
        )
        if not value
    ]
    if missing:
        print(f"Config: FAIL missing {', '.join(missing)}")
        return 1

    print(
        "Config: OK "
        f"(workspace_id set, lakehouse_id set, schema={schema!r}, "
        f"employees_table={employees_table!r})"
    )

    try:
        import deltalake

        print(f"deltalake package: {getattr(deltalake, '__version__', 'unknown')}")
    except ImportError as exc:
        print(
            f"deltalake: FAIL ({_sanitize_error(exc)}). "
            "Install with: pip install -r requirements-onelake-spike.txt"
        )
        return 1

    try:
        token = acquire_storage_token()
    except Exception as exc:  # noqa: BLE001
        print(f"Auth: FAIL ({_sanitize_error(exc)})")
        return 1

    display_name = settings.fabric_sql_database  # often Lakehouse display name
    employees_uris = _table_uri_candidates(
        workspace_id=workspace_id,
        lakehouse_id=lakehouse_id,
        schema=schema,
        table=employees_table,
        lakehouse_display_name=display_name,
    )
    keys_uris = _table_uri_candidates(
        workspace_id=workspace_id,
        lakehouse_id=lakehouse_id,
        schema=schema,
        table=CREATE_KEYS_TABLE,
        lakehouse_display_name=display_name,
    )

    try:
        profile = inspect_table("dbo.employees", employees_uris, token)
        inspect_table(
            "dbo.employee_create_keys",
            keys_uris,
            token,
            preferred_profile=profile,
        )
    finally:
        del token

    print("")
    print("Spike finished (read-only).")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001
        print(f"Unhandled FAIL ({_sanitize_error(exc)})")
        traceback.print_exc()
        raise SystemExit(1) from exc
