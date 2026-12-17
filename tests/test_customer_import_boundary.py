"""Customer Calling must import without Employee Hub or notebook modules."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

REMOVED = (
    "app.py",
    "services/employee_hub_ui.py",
    "services/employee_service.py",
    "services/employee_models.py",
    "services/employee_directory_ui.py",
    "services/fabric_write.py",
    "services/repositories/base.py",
    "services/repositories/fabric_repository.py",
    "services/repositories/sqlite_repository.py",
    "notebooks/upsert_employees.py",
)


def test_employee_hub_files_are_gone():
    present = [name for name in REMOVED if (ROOT / name).exists()]
    assert present == []


def test_customer_app_does_not_import_employee_hub():
    script = """
import sys
import customer_app
forbidden = [
    "app",
    "services.employee_hub_ui",
    "services.employee_service",
    "services.employee_models",
    "services.employee_directory_ui",
    "services.fabric_write",
    "services.repositories.base",
    "services.repositories.fabric_repository",
    "services.repositories.sqlite_repository",
]
loaded = [name for name in forbidden if name in sys.modules]
if loaded:
    raise SystemExit("imported " + ", ".join(loaded))
"""
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout
