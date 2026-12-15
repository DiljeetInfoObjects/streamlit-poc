"""Backend factory — selects repository from DATA_BACKEND.

Never falls back from Fabric to SQLite on failure.
"""

from __future__ import annotations

from typing import Optional

from config.settings import DataBackend, Settings, get_settings
from services.logging_config import get_logger
from services.repositories.base import BackendConfigurationError, EmployeeRepository
from services.repositories.fabric_repository import FabricEmployeeRepository
from services.repositories.sqlite_repository import SqliteEmployeeRepository
from services.repositories.fabric_customer_repository import FabricCustomerRepository
from services.repositories.sqlite_customer_repository import SqliteCustomerRepository

logger = get_logger(__name__)


def create_employee_repository(
    settings: Optional[Settings] = None,
) -> EmployeeRepository:
    """Build the configured EmployeeRepository.

    Raises BackendConfigurationError for unknown backends or incomplete Fabric config.
    Does not silently switch backends.
    """
    cfg = settings or get_settings()
    backend = cfg.data_backend

    if backend == DataBackend.LOCAL:
        logger.info("Creating LOCAL SQLite repository path=%s", cfg.sqlite_db_path)
        return SqliteEmployeeRepository(cfg.sqlite_db_path)

    if backend == DataBackend.FABRIC:
        logger.info("Creating FABRIC repository (no SQLite fallback)")
        try:
            return FabricEmployeeRepository(cfg)
        except BackendConfigurationError:
            raise
        except Exception as exc:  # noqa: BLE001
            # Surface clearly — never substitute local backend
            raise BackendConfigurationError(
                f"Failed to initialize Fabric backend: {exc}"
            ) from exc

    raise BackendConfigurationError(
        f"Unknown DATA_BACKEND={backend!r}. Expected 'local' or 'fabric'."
    )


def create_customer_repository(
    settings: Optional[Settings] = None,
) -> SqliteCustomerRepository | FabricCustomerRepository:
    """Build the customer repository for the configured backend.

    Fabric customer writes always use delta-rs. They do not use the notebook
    writer and do not fall back to SQLite.
    """
    cfg = settings or get_settings()
    backend = cfg.data_backend

    if backend == DataBackend.LOCAL:
        logger.info("Creating LOCAL customer repository path=%s", cfg.sqlite_db_path)
        return SqliteCustomerRepository(cfg.sqlite_db_path)

    if backend == DataBackend.FABRIC:
        logger.info("Creating FABRIC customer repository (no SQLite fallback)")
        try:
            return FabricCustomerRepository(cfg)
        except BackendConfigurationError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise BackendConfigurationError(
                f"Failed to initialize Fabric customer backend: {exc}"
            ) from exc

    raise BackendConfigurationError(
        f"Unknown DATA_BACKEND={backend!r}. Expected 'local' or 'fabric'."
    )
