"""Customer directory models. Visible fields only.

Hidden table columns (phone, email, address, annual_revenue, created_at)
are not part of this model and must not be added here.
"""

from __future__ import annotations

import math
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


DEFAULT_CUSTOMER_PAGE_SIZE = 100
CALLED_FILTERS = ("All", "Called", "Not Called")
CUSTOMER_VISIBLE_FIELDS = (
    "customer_id",
    "customer_name",
    "city",
    "segment",
    "called",
)


def normalize_called(value: Any) -> Optional[bool]:
    """Map SQL bit / Delta bool / None onto ``bool | None``.

    ``True == 1`` in Python, so callers must use this before comparing.
    """
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"1", "true", "t", "yes"}:
            return True
        if text in {"0", "false", "f", "no"}:
            return False
        if text in {"", "none", "null"}:
            return None
    text = str(value).strip().lower()
    if text in {"<na>", "nat", "none", "null"}:
        return None
    raise ValueError(f"Unsupported called value: {value!r}")


def called_equal(left: Optional[bool], right: Optional[bool]) -> bool:
    return normalize_called(left) is normalize_called(right)


class CustomerRecord(BaseModel):
    """One visible customer row. Extra keys, including hidden columns, are dropped."""

    model_config = ConfigDict(extra="ignore")

    customer_id: str = Field(..., min_length=1)
    customer_name: str = ""
    city: str = ""
    segment: str = ""
    called: Optional[bool] = None

    @field_validator("customer_id")
    @classmethod
    def strip_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("customer_id must not be blank")
        return cleaned

    @field_validator("customer_name", "city", "segment", mode="before")
    @classmethod
    def none_to_empty(cls, value: Any) -> str:
        if value is None:
            return ""
        return str(value)

    @field_validator("called", mode="before")
    @classmethod
    def coerce_called(cls, value: Any) -> Optional[bool]:
        return normalize_called(value)


class CustomerPage(BaseModel):
    """One server-side page plus the unpaged total for the same filter."""

    model_config = ConfigDict(extra="ignore")

    rows: list[CustomerRecord]
    total: int = Field(..., ge=0)
    page_index: int = Field(..., ge=0)
    page_size: int = Field(..., ge=1)
