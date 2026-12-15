"""Application configuration loaded from environment variables."""

from __future__ import annotations

from enum import Enum
from functools import lru_cache
from typing import Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AuthMode(str, Enum):
    """Supported authentication strategies."""

    INTERACTIVE = "interactive"
    DEFAULT = "default"
    CLIENT_SECRET = "client_secret"


class DataBackend(str, Enum):
    """Selectable employee data backends."""

    LOCAL = "local"
    FABRIC = "fabric"


class FabricWriteMode(str, Enum):
    """Fabric write path selection (feature flag).

    ``notebook`` (default): RunNotebook jobs via FabricWriteService.
    ``delta_rs``: direct OneLake writes via FabricDeltaWriteService (experimental).
    """

    NOTEBOOK = "notebook"
    DELTA_RS = "delta_rs"


_ALLOWED_FABRIC_WRITE_MODES = frozenset(m.value for m in FabricWriteMode)


class Settings(BaseSettings):
    """Central settings for the Fabric + Streamlit POC.

    Values are read from environment variables and optional ``.env`` files.
    No workspace, lakehouse, tenant, or secret values are hardcoded.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # --- Backend selection ---
    data_backend: DataBackend = Field(default=DataBackend.LOCAL, alias="DATA_BACKEND")
    sqlite_db_path: str = Field(default="data/employees.db", alias="SQLITE_DB_PATH")

    # --- Entra / Azure ---
    azure_tenant_id: Optional[str] = Field(default=None, alias="AZURE_TENANT_ID")
    azure_client_id: Optional[str] = Field(default=None, alias="AZURE_CLIENT_ID")
    azure_client_secret: Optional[str] = Field(default=None, alias="AZURE_CLIENT_SECRET")
    auth_mode: AuthMode = Field(default=AuthMode.INTERACTIVE, alias="AUTH_MODE")

    # --- Token audiences (separate for SQL vs REST) ---
    fabric_api_scope: str = Field(
        default="https://api.fabric.microsoft.com/.default",
        alias="FABRIC_API_SCOPE",
    )
    fabric_sql_scope: str = Field(
        default="https://database.windows.net/.default",
        alias="FABRIC_SQL_SCOPE",
    )

    # --- Fabric resources ---
    fabric_workspace_id: Optional[str] = Field(default=None, alias="FABRIC_WORKSPACE_ID")
    # Lakehouse artifact GUID (OneLake), not the SQL Analytics Endpoint GUID.
    fabric_lakehouse_id: Optional[str] = Field(default=None, alias="FABRIC_LAKEHOUSE_ID")
    # SQL Analytics Endpoint host / database name (reads); distinct from lakehouse_id.
    fabric_sql_server: Optional[str] = Field(default=None, alias="FABRIC_SQL_SERVER")
    fabric_sql_database: Optional[str] = Field(default=None, alias="FABRIC_SQL_DATABASE")
    fabric_schema: str = Field(default="dbo", alias="FABRIC_SCHEMA")
    fabric_employees_table: str = Field(default="employees", alias="FABRIC_EMPLOYEES_TABLE")
    fabric_customers_table: str = Field(
        default="customers_poc", alias="FABRIC_CUSTOMERS_TABLE"
    )
    fabric_notebook_id: Optional[str] = Field(default=None, alias="FABRIC_NOTEBOOK_ID")

    # Write path feature flag — default keeps production notebook behavior.
    fabric_write_mode: FabricWriteMode = Field(
        default=FabricWriteMode.NOTEBOOK, alias="FABRIC_WRITE_MODE"
    )

    fabric_job_poll_interval_seconds: int = Field(
        default=5, alias="FABRIC_JOB_POLL_INTERVAL_SECONDS", ge=1
    )
    fabric_job_poll_timeout_seconds: int = Field(
        default=300, alias="FABRIC_JOB_POLL_TIMEOUT_SECONDS", ge=10
    )

    # ODBC / SQL analytics read tuning (POC). Values are seconds / booleans — not secrets.
    fabric_sql_odbc_pooling: bool = Field(
        default=True, alias="FABRIC_SQL_ODBC_POOLING"
    )
    fabric_sql_login_timeout_seconds: int = Field(
        default=30, alias="FABRIC_SQL_LOGIN_TIMEOUT_SECONDS", ge=1, le=300
    )
    fabric_sql_connection_timeout_seconds: int = Field(
        default=30, alias="FABRIC_SQL_CONNECTION_TIMEOUT_SECONDS", ge=1, le=300
    )
    # Optional one-shot SELECT 1 after auth (process-scoped). Default off.
    fabric_sql_warmup_enabled: bool = Field(
        default=False, alias="FABRIC_SQL_WARMUP_ENABLED"
    )

    # --- App ---
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    streamlit_server_port: int = Field(default=8501, alias="STREAMLIT_SERVER_PORT")
    streamlit_server_address: str = Field(default="0.0.0.0", alias="STREAMLIT_SERVER_ADDRESS")
    # Employee directory st.cache_data TTL (seconds). Conservative default for demos.
    directory_cache_ttl_seconds: int = Field(
        default=60, alias="DIRECTORY_CACHE_TTL_SECONDS", ge=1, le=3600
    )

    @field_validator("auth_mode", "data_backend", mode="before")
    @classmethod
    def normalize_enums(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("fabric_write_mode", mode="before")
    @classmethod
    def normalize_fabric_write_mode(cls, value: object) -> object:
        if isinstance(value, FabricWriteMode):
            return value
        if isinstance(value, str):
            cleaned = value.strip().lower()
            if cleaned not in _ALLOWED_FABRIC_WRITE_MODES:
                raise ValueError(
                    f"Unsupported FABRIC_WRITE_MODE={value!r}. "
                    f"Allowed values: {', '.join(sorted(_ALLOWED_FABRIC_WRITE_MODES))} "
                    f"(default: notebook)."
                )
            return cleaned
        return value

    @property
    def employees_qualified_name(self) -> str:
        """Return schema-qualified table name for SQL (quoted identifiers)."""
        return _qualified_table(self.fabric_schema, self.fabric_employees_table)

    @property
    def customers_qualified_name(self) -> str:
        """Return schema-qualified customer table name for SQL."""
        return _qualified_table(self.fabric_schema, self.fabric_customers_table)

    def require_sql_config(self) -> None:
        """Raise if SQL read configuration is incomplete."""
        missing = [
            name
            for name, value in (
                ("FABRIC_SQL_SERVER", self.fabric_sql_server),
                ("FABRIC_SQL_DATABASE", self.fabric_sql_database),
                ("AZURE_TENANT_ID", self.azure_tenant_id),
            )
            if not value
        ]
        if missing:
            raise ValueError(
                "Missing required SQL configuration: " + ", ".join(missing)
            )

    def require_write_config(self) -> None:
        """Raise if Fabric write configuration is incomplete for the active mode."""
        if self.fabric_write_mode == FabricWriteMode.DELTA_RS:
            required = (
                ("FABRIC_WORKSPACE_ID", self.fabric_workspace_id),
                ("FABRIC_LAKEHOUSE_ID", self.fabric_lakehouse_id),
                ("AZURE_TENANT_ID", self.azure_tenant_id),
            )
        else:
            required = (
                ("FABRIC_WORKSPACE_ID", self.fabric_workspace_id),
                ("FABRIC_NOTEBOOK_ID", self.fabric_notebook_id),
                ("AZURE_TENANT_ID", self.azure_tenant_id),
            )
        missing = [name for name, value in required if not value]
        if missing:
            raise ValueError(
                "Missing required write configuration: " + ", ".join(missing)
            )


def _qualified_table(schema: str, table: str) -> str:
    """Quote a schema and table for T-SQL, escaping closing brackets."""
    safe_schema = schema.replace("]", "]]")
    safe_table = table.replace("]", "]]")
    return f"[{safe_schema}].[{safe_table}]"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()


def clear_settings_cache() -> None:
    """Clear the settings cache (useful in tests)."""
    get_settings.cache_clear()
