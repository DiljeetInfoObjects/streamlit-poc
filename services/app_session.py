"""Process-scoped auth helpers for Customer Calling.

No repository or credential side effects.
"""

from __future__ import annotations

from config.settings import DataBackend


def fabric_backend_requires_app_auth(data_backend: DataBackend) -> bool:
    """True when the app must acquire Entra tokens for Fabric (not end-user SSO)."""
    return data_backend == DataBackend.FABRIC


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


# Imported-module singleton: survives Streamlit script reruns.
_SQL_WARMUP_PROCESS_GATE = ProcessOnceGate()


def sql_warmup_process_gate() -> ProcessOnceGate:
    """Return the process-wide SQL warm-up gate."""
    return _SQL_WARMUP_PROCESS_GATE


def reset_sql_warmup_process_gate_for_tests() -> None:
    """Replace the process gate. Tests only."""
    global _SQL_WARMUP_PROCESS_GATE
    _SQL_WARMUP_PROCESS_GATE = ProcessOnceGate()


def should_auto_warm_app_credentials(
    *,
    data_backend: DataBackend,
    auth_ready: bool,
    auth_retry_required: bool = False,
) -> bool:
    """Warm Fabric app credentials once when the backend is Fabric and not ready.

    When ``auth_retry_required`` is set, wait for Retry connection.
    """
    if data_backend != DataBackend.FABRIC:
        return False
    if auth_retry_required:
        return False
    return not bool(auth_ready)
