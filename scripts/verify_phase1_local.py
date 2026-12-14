#!/usr/bin/env python3
"""Local-mode Phase 1 runtime checks (no Azure / Fabric calls)."""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from config.settings import DataBackend, Settings, clear_settings_cache
from services.employee_service import EmployeeService
from services.repositories.base import (
    ConcurrencyConflictError,
    DuplicateEmployeeError,
)
from services.repositories.factory import create_employee_repository


def main() -> int:
    clear_settings_cache()
    with tempfile.TemporaryDirectory() as tmp:
        settings = Settings(
            _env_file=None,
            DATA_BACKEND="local",
            SQLITE_DB_PATH=str(Path(tmp) / "verify.db"),
        )
        assert settings.data_backend == DataBackend.LOCAL
        repo = create_employee_repository(settings)
        assert repo.backend_name == "LOCAL"
        service = EmployeeService(repo)

        # Read
        listed = service.list_employees()
        assert len(listed.value) >= 20

        # Create
        created = service.create_employee(
            employee_id=7001,
            name="Verify User",
            department="Engineering",
            salary=1000,
            status="Active",
            idempotency_key="verify-7001",
        )
        assert created.value.version == 1

        # Idempotent retry
        again = service.create_employee(
            employee_id=7001,
            name="Verify User",
            department="Engineering",
            salary=1000,
            status="Active",
            idempotency_key="verify-7001",
        )
        assert again.value.employee_id == 7001

        # Different key, same id
        try:
            service.create_employee(
                employee_id=7001,
                name="Other",
                department="Sales",
                salary=1,
                status="Active",
                idempotency_key="verify-7001-other",
            )
            print("FAIL: expected DuplicateEmployeeError")
            return 1
        except DuplicateEmployeeError:
            pass

        # OCC: first wins, second conflicts
        u1 = service.update_employee(
            employee_id=7001, expected_version=1, name="First Writer"
        )
        assert u1.value.version == 2
        try:
            service.update_employee(
                employee_id=7001, expected_version=1, name="Stale Writer"
            )
            print("FAIL: expected ConcurrencyConflictError")
            return 1
        except ConcurrencyConflictError as exc:
            assert exc.actual_version == 2

        print("PASS: local Phase 1 runtime checks")
        print("  - create/read/update OK")
        print("  - idempotent same-key OK")
        print("  - duplicate different-key OK")
        print("  - stale version conflict OK")
        print("  - DATA_BACKEND=local (no Fabric repository)")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
