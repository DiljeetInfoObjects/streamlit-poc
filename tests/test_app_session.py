"""Process-scoped auth and SQL warm-up gates."""

from __future__ import annotations

from config.settings import DataBackend
from services.app_session import (
    ProcessOnceGate,
    fabric_backend_requires_app_auth,
    reset_sql_warmup_process_gate_for_tests,
    should_auto_warm_app_credentials,
    sql_warmup_process_gate,
)


def test_fabric_requires_app_auth_not_local():
    assert fabric_backend_requires_app_auth(DataBackend.FABRIC) is True
    assert fabric_backend_requires_app_auth(DataBackend.LOCAL) is False


def test_process_once_gate_runs_once_even_when_work_fails():
    gate = ProcessOnceGate()
    assert gate.try_enter(enabled=False) is False
    assert gate.done is False
    assert gate.try_enter(enabled=True) is True
    assert gate.done is True
    assert gate.try_enter(enabled=True) is False
    assert gate.try_enter(enabled=False) is False


def test_sql_warmup_process_gate_once_per_process_and_fresh_after_reset():
    reset_sql_warmup_process_gate_for_tests()
    gate = sql_warmup_process_gate()
    assert gate.try_enter(enabled=True) is True
    assert sql_warmup_process_gate().try_enter(enabled=True) is False
    assert sql_warmup_process_gate() is gate
    reset_sql_warmup_process_gate_for_tests()
    fresh = sql_warmup_process_gate()
    assert fresh is not gate
    assert fresh.try_enter(enabled=True) is True
    reset_sql_warmup_process_gate_for_tests()


def test_should_auto_warm_once():
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC, auth_ready=False
        )
        is True
    )
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC, auth_ready=True
        )
        is False
    )
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.LOCAL, auth_ready=False
        )
        is False
    )


def test_auto_warm_blocked_while_auth_retry_required():
    assert (
        should_auto_warm_app_credentials(
            data_backend=DataBackend.FABRIC,
            auth_ready=False,
            auth_retry_required=True,
        )
        is False
    )
