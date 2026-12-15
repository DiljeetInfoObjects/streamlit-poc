"""Employee validation models shared by UI and write services."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional
from uuid import uuid4

from pydantic import BaseModel, Field, field_validator


class EmployeeStatus(str, Enum):
    ACTIVE = "Active"
    INACTIVE = "Inactive"
    ON_LEAVE = "On Leave"


ALLOWED_DEPARTMENTS = frozenset(
    {"Engineering", "Sales", "HR", "Finance", "Operations", "Marketing"}
)


class EmployeeRecord(BaseModel):
    """Normalized employee row returned by all repositories."""

    employee_id: int
    name: str
    department: str
    salary: int
    status: str
    version: int = 1
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    # Our committed row version when a later writer has already moved the row.
    # Transient. Excluded from serialization so it is never written to Delta,
    # SQLite, or SQL.
    committed_version: Optional[int] = Field(default=None, exclude=True)

    model_config = {"extra": "ignore"}


class EmployeeCreate(BaseModel):
    """Validated payload for creating an employee."""

    employee_id: int = Field(..., gt=0, description="Business key; must be positive")
    name: str = Field(..., min_length=1, max_length=200)
    department: str = Field(..., min_length=1, max_length=100)
    salary: int = Field(..., ge=0, le=10_000_000)
    status: EmployeeStatus = EmployeeStatus.ACTIVE

    @field_validator("name", "department")
    @classmethod
    def strip_and_reject_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("must not be blank")
        return cleaned

    @field_validator("department")
    @classmethod
    def validate_department(cls, value: str) -> str:
        if value not in ALLOWED_DEPARTMENTS:
            raise ValueError(
                f"department must be one of: {', '.join(sorted(ALLOWED_DEPARTMENTS))}"
            )
        return value

    def to_notebook_params(self, *, idempotency_key: str) -> dict[str, Any]:
        """Serialize as typed notebook parameters (no SQL string concatenation)."""
        if not idempotency_key or not str(idempotency_key).strip():
            raise ValueError("idempotency_key is required for Fabric creates")
        now = datetime.now(timezone.utc).isoformat()
        return {
            "operation": "insert",
            "employee_id": self.employee_id,
            "name": self.name,
            "department": self.department,
            "salary": self.salary,
            "status": self.status.value,
            # Delta row version starts at 1 inside the notebook (not a REST param)
            "idempotency_key": str(idempotency_key).strip(),
            "created_at": now,
            "updated_at": now,
        }


class EmployeeUpdate(BaseModel):
    """Validated payload for updating an existing employee (OCC)."""

    employee_id: int = Field(..., gt=0)
    expected_version: int = Field(..., ge=1, description="OCC token; must match stored version")
    name: Optional[str] = Field(default=None, min_length=1, max_length=200)
    department: Optional[str] = Field(default=None, min_length=1, max_length=100)
    salary: Optional[int] = Field(default=None, ge=0, le=10_000_000)
    status: Optional[EmployeeStatus] = None

    @field_validator("name", "department")
    @classmethod
    def strip_optional(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("must not be blank")
        return cleaned

    @field_validator("department")
    @classmethod
    def validate_department(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        if value not in ALLOWED_DEPARTMENTS:
            raise ValueError(
                f"department must be one of: {', '.join(sorted(ALLOWED_DEPARTMENTS))}"
            )
        return value

    def has_updates(self) -> bool:
        return any(
            getattr(self, field) is not None
            for field in ("name", "department", "salary", "status")
        )

    def to_notebook_params(self) -> dict[str, Any]:
        """Serialize as typed notebook parameters for Delta MERGE with OCC.

        Partial UPDATE: omit ``name`` / ``department`` / ``status`` when unset
        (None) so Fabric keeps Parameters-cell defaults and the notebook retains
        existing Delta values. Always send ``salary`` + ``salary_provided``.
        """
        if not self.has_updates():
            raise ValueError("At least one field to update is required")
        params: dict[str, Any] = {
            "operation": "merge",
            "employee_id": self.employee_id,
            "expected_version": self.expected_version,
            "salary": self.salary if self.salary is not None else 0,
            "salary_provided": self.salary is not None,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        if self.name is not None:
            params["name"] = self.name
        if self.department is not None:
            params["department"] = self.department
        if self.status is not None:
            params["status"] = self.status.value
        return params


def new_idempotency_key() -> str:
    """Generate a unique idempotency key for a logical create request."""
    return str(uuid4())
