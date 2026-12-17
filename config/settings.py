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
    """Customer data backends. Fabric does not fall back to SQLite."""

    LOCAL = "local"
    FABRIC = "fabric"


SQL_SCOPE = "https://database.windows.net/.default"
STORAGE_SCOPE = "https://storage.azure.com/.default"


class Settings(BaseSettings):
    """Settings for Customer Calling.

    Values are read from environment variables and optional ``.env`` files.
    No workspace, lakehouse, tenant, or secret values are hardcoded.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    data_backend: DataBackend = Field(default=DataBackend.LOCAL, alias="DATA_BACKEND")
    sqlite_db_path: str = Field(default="data/customers.db", alias="SQLITE_DB_PATH")

    azure_tenant_id: Optional[str] = Field(default=None, alias="AZURE_TENANT_ID")
    azure_client_id: Optional[str] = Field(default=None, alias="AZURE_CLIENT_ID")
    azure_client_secret: Optional[str] = Field(default=None, alias="AZURE_CLIENT_SECRET")
    auth_mode: AuthMode = Field(default=AuthMode.INTERACTIVE, alias="AUTH_MODE")

    fabric_sql_scope: str = Field(default=SQL_SCOPE, alias="FABRIC_SQL_SCOPE")
    onelake_storage_scope: str = Field(
        default=STORAGE_SCOPE, alias="ONELAKE_STORAGE_SCOPE"
    )

    fabric_workspace_id: Optional[str] = Field(default=None, alias="FABRIC_WORKSPACE_ID")
    # Lakehouse artifact GUID (OneLake), not the SQL Analytics Endpoint GUID.
    fabric_lakehouse_id: Optional[str] = Field(default=None, alias="FABRIC_LAKEHOUSE_ID")
    fabric_sql_server: Optional[str] = Field(default=None, alias="FABRIC_SQL_SERVER")
    fabric_sql_database: Optional[str] = Field(default=None, alias="FABRIC_SQL_DATABASE")
    fabric_schema: str = Field(default="dbo", alias="FABRIC_SCHEMA")
    fabric_customers_table: str = Field(
        default="customers_poc", alias="FABRIC_CUSTOMERS_TABLE"
    )

    fabric_sql_odbc_pooling: bool = Field(
        default=True, alias="FABRIC_SQL_ODBC_POOLING"
    )
    fabric_sql_login_timeout_seconds: int = Field(
        default=30, alias="FABRIC_SQL_LOGIN_TIMEOUT_SECONDS", ge=1, le=300
    )
    fabric_sql_connection_timeout_seconds: int = Field(
        default=30, alias="FABRIC_SQL_CONNECTION_TIMEOUT_SECONDS", ge=1, le=300
    )
    fabric_sql_warmup_enabled: bool = Field(
        default=False, alias="FABRIC_SQL_WARMUP_ENABLED"
    )

    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    streamlit_server_port: int = Field(default=8501, alias="STREAMLIT_SERVER_PORT")
    streamlit_server_address: str = Field(
        default="0.0.0.0", alias="STREAMLIT_SERVER_ADDRESS"
    )
    customer_page_cache_ttl_seconds: int = Field(
        default=60, alias="CUSTOMER_PAGE_CACHE_TTL_SECONDS", ge=1, le=3600
    )

    @field_validator("auth_mode", "data_backend", mode="before")
    @classmethod
    def normalize_enums(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator(
        "azure_tenant_id",
        "azure_client_id",
        "azure_client_secret",
        "fabric_workspace_id",
        "fabric_lakehouse_id",
        "fabric_sql_server",
        "fabric_sql_database",
        mode="before",
    )
    @classmethod
    def blank_optional_to_none(cls, value: object) -> object:
        if isinstance(value, str):
            cleaned = value.strip()
            return cleaned or None
        return value

    @field_validator("fabric_sql_scope", mode="before")
    @classmethod
    def default_sql_scope(cls, value: object) -> object:
        if not isinstance(value, str) or not value.strip():
            return SQL_SCOPE
        return value.strip()

    @field_validator("onelake_storage_scope", mode="before")
    @classmethod
    def default_storage_scope(cls, value: object) -> object:
        if not isinstance(value, str) or not value.strip():
            return STORAGE_SCOPE
        return value.strip()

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
            )
            if not value
        ]
        if missing:
            raise ValueError(
                "Missing required SQL configuration: " + ", ".join(missing)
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
