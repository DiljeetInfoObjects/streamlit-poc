"""Pure helpers for Employee Hub Streamlit UX (auth gate + directory load).

No repository or credential side effects — safe to unit-test.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

import pandas as pd

from config.settings import AuthMode, DataBackend, FabricWriteMode


@dataclass(frozen=True)
class DirectorySummary:
    """Lightweight metrics for the Employee Directory header."""

    total: int
    active: int
    departments: int


def fabric_backend_requires_app_auth(data_backend: DataBackend) -> bool:
    """True when the app must acquire Entra tokens for Fabric (not end-user SSO)."""
    return data_backend == DataBackend.FABRIC


def uses_interactive_browser_auth(auth_mode: AuthMode) -> bool:
    """Local laptop path — InteractiveBrowserCredential."""
    return auth_mode == AuthMode.INTERACTIVE


def uses_managed_identity_auth(auth_mode: AuthMode) -> bool:
    """Azure App Service / ACA path — DefaultAzureCredential (no browser)."""
    return auth_mode == AuthMode.DEFAULT


def fabric_api_token_warmup_required(write_mode: FabricWriteMode | str) -> bool:
    """True when app auth should also warm the Fabric REST API token.

    ``delta_rs`` writes do not use Notebook REST; skip API token warm-up.
    Notebook mode still needs FABRIC_API.
    """
    if isinstance(write_mode, FabricWriteMode):
        return write_mode != FabricWriteMode.DELTA_RS
    return str(write_mode).strip().lower() != FabricWriteMode.DELTA_RS.value


class ProcessOnceGate:
    """Process-scoped gate: ``try_enter`` succeeds at most once per instance."""

    def __init__(self) -> None:
        self._done = False

    @property
    def done(self) -> bool:
        return self._done

    def try_enter(self, *, enabled: bool) -> bool:
        """Return True once when enabled; mark done even if the work later fails."""
        if self._done or not enabled:
            return False
        self._done = True
        return True


# Imported-module singleton: survives Streamlit script reruns (unlike app.py
# module-level assignments, which re-execute on every rerun).
_SQL_WARMUP_PROCESS_GATE = ProcessOnceGate()


def sql_warmup_process_gate() -> ProcessOnceGate:
    """Return the process-wide SQL warm-up gate (imported-module singleton)."""
    return _SQL_WARMUP_PROCESS_GATE


def reset_sql_warmup_process_gate_for_tests() -> None:
    """Replace the process gate — tests only (simulates a fresh process)."""
    global _SQL_WARMUP_PROCESS_GATE
    _SQL_WARMUP_PROCESS_GATE = ProcessOnceGate()


def should_auto_warm_app_credentials(
    *,
    data_backend: DataBackend,
    auth_ready: bool,
    auth_retry_required: bool = False,
) -> bool:
    """Warm Fabric app credentials once when backend is Fabric and not yet ready.

    When ``auth_retry_required`` is set (mid-session AuthError), wait for the
    user to click Retry connection — do not auto-prompt a browser on Azure
    reruns. Local interactive warm-up still uses AUTH_MODE=interactive only
    after Retry clears the flag.

    Does not imply end-user authentication.
    """
    if data_backend != DataBackend.FABRIC:
        return False
    if auth_retry_required:
        return False
    return not bool(auth_ready)


def should_initial_load_directory(
    *,
    auth_ready: bool,
    employees_df: Any,
    directory_load_attempted: bool,
) -> bool:
    """Load the directory once after auth is ready, unless already attempted/loaded.

    ``employees_df is not None`` means a successful (or empty) load is cached.
    ``directory_load_attempted`` prevents retry storms after a failed load until
    the user explicitly refreshes.
    """
    if not auth_ready:
        return False
    if employees_df is not None:
        return False
    if directory_load_attempted:
        return False
    return True


def mark_directory_load_attempted(state: dict[str, Any]) -> None:
    state["directory_load_attempted"] = True


def clear_directory_load_gate(state: dict[str, Any]) -> None:
    """Allow a fresh load (Refresh / Retry directory — not a mutation retry)."""
    state["directory_load_attempted"] = False


def invalidate_directory_on_load_failure(
    state: dict[str, Any],
    error_message: str,
) -> None:
    """Clear stale rows and keep a persistent directory error (non-auth).

    Does not clear mutation_notice / last_job_id / last_idempotency_key.
    Does not change auth_ready.
    """
    state["employees_df"] = None
    state["directory_load_error"] = error_message
    mark_directory_load_attempted(state)


def apply_mid_session_auth_failure(
    state: dict[str, Any],
    *,
    error_message: str,
) -> None:
    """Reset app-auth + directory after AuthError during a read/refresh.

    Blocks auto warm-up until prepare_retry_connection. Preserves mutation
    correlation fields (last_job_id, last_idempotency_key, mutation_notice).
    """
    state["auth_ready"] = False
    state["auth_retry_required"] = True
    state["auth_error"] = error_message
    state["employees_df"] = None
    state["directory_load_error"] = None
    mark_directory_load_attempted(state)


def prepare_retry_connection(state: dict[str, Any]) -> None:
    """User opted to retry app authentication (not a mutation retry)."""
    state["auth_ready"] = False
    state["auth_retry_required"] = False
    state["auth_error"] = None
    state["employees_df"] = None
    state["directory_load_error"] = None
    clear_directory_load_gate(state)


def prepare_retry_directory_load(state: dict[str, Any]) -> None:
    """User opted to reload the directory only (not a mutation retry)."""
    state["employees_df"] = None
    state["directory_load_error"] = None
    clear_directory_load_gate(state)


def record_mutation_notice(
    state: dict[str, Any],
    *,
    operation: str,
    message: str,
    employee_id: Optional[int] = None,
    version: Optional[int] = None,
    job_id: Optional[str] = None,
    idempotency_key: Optional[str] = None,
) -> None:
    """Persist a successful mutation banner across a failed directory refresh."""
    state["mutation_notice"] = {
        "operation": operation,
        "message": message,
        "employee_id": employee_id,
        "version": version,
        "job_id": job_id,
        "idempotency_key": idempotency_key,
    }
    if job_id is not None:
        state["last_job_id"] = job_id
    if idempotency_key is not None:
        state["last_idempotency_key"] = idempotency_key


def clear_mutation_notice(state: dict[str, Any]) -> None:
    state["mutation_notice"] = None


def bump_directory_cache_generation(state: dict[str, Any]) -> int:
    """Invalidate Streamlit directory cache after a successful mutation."""
    next_gen = int(state.get("directory_cache_generation") or 0) + 1
    state["directory_cache_generation"] = next_gen
    return next_gen


def increment_directory_load_count(state: dict[str, Any]) -> int:
    """Count directory SQL loads in this Streamlit session (telemetry)."""
    count = int(state.get("directory_load_count") or 0) + 1
    state["directory_load_count"] = count
    return count


def directory_summary(df: Optional[pd.DataFrame]) -> DirectorySummary:
    if df is None or len(df) == 0:
        return DirectorySummary(total=0, active=0, departments=0)
    total = int(len(df))
    if "status" in df.columns:
        active = int((df["status"].astype(str) == "Active").sum())
    else:
        active = 0
    if "department" in df.columns:
        departments = int(df["department"].nunique())
    else:
        departments = 0
    return DirectorySummary(total=total, active=active, departments=departments)


def friendly_auth_error(exc: BaseException, *, auth_mode: AuthMode) -> str:
    """User-facing auth failure without secrets."""
    kind = type(exc).__name__
    if auth_mode == AuthMode.DEFAULT:
        return (
            "Could not connect to the employee directory using the application "
            f"identity ({kind}). Use Retry connection to try again, or contact "
            "the demo host."
        )
    if auth_mode == AuthMode.INTERACTIVE:
        return (
            "Could not complete Azure sign-in for local development "
            f"({kind}). Check AZURE_TENANT_ID and use Retry connection."
        )
    return (
        f"Could not authenticate the application to Azure ({kind}). "
        "Use Retry connection to try again."
    )


def friendly_directory_error(exc: BaseException) -> str:
    kind = type(exc).__name__
    return (
        f"Unable to load the employee directory ({kind}). "
        "The list may be out of date — use Retry to reload (this does not "
        "repeat create/update)."
    )


def auth_mode_caption(auth_mode: AuthMode, data_backend: DataBackend) -> Optional[str]:
    """Optional non-technical caption; None when nothing should be shown."""
    if data_backend != DataBackend.FABRIC:
        return None
    if auth_mode == AuthMode.DEFAULT:
        return None  # silent MI path for demos
    if auth_mode == AuthMode.INTERACTIVE:
        return "Local development: Azure browser sign-in may open once."
    return None
