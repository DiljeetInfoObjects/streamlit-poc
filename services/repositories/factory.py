"""Backend factory — selects the customer repository from DATA_BACKEND.

Never falls back from Fabric to SQLite on failure.
"""

from __future__ import annotations

from typing import Optional

from config.settings import DataBackend, Settings, get_settings
from services.logging_config import get_logger
from services.repositories.errors import BackendConfigurationError

logger = get_logger(__name__)


def create_customer_repository(
    settings: Optional[Settings] = None,
) -> SqliteCustomerRepository | FabricCustomerRepository:
    """Build the customer repository for the configured backend.

    Fabric writes use delta-rs against OneLake. They do not fall back to SQLite.
    """
    from services.repositories.fabric_customer_repository import (
        FabricCustomerRepository,
    )
    from services.repositories.sqlite_customer_repository import (
        SqliteCustomerRepository,
    )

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
