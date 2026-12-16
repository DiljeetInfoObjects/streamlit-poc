"""Customer directory models. Visible fields only.

Hidden table columns (phone, email, address, annual_revenue, created_at)
are not part of this model and must not be added here.
"""

from __future__ import annotations

import math
from typing import Any, Mapping, Optional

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


def prepared_called_writes(
    updates: list[Mapping[str, Any]],
) -> list[tuple[str, Optional[bool], bool]]:
    """Called changes for one write. Unchanged rows are omitted.

    ``expected_called`` is the value the row must still have. A repeated
    ``customer_id`` is rejected before any write.
    """
    prepared: list[tuple[str, Optional[bool], bool]] = []
    seen: set[str] = set()
    for item in updates:
        customer_id = str(item.get("customer_id") or "").strip()
        if not customer_id:
            raise ValueError("customer_id is required")
        if customer_id in seen:
            raise ValueError("customer_id is duplicated in the called update")
        seen.add(customer_id)
        called = item.get("called")
        if not isinstance(called, bool):
            raise ValueError("called must be a boolean")
        expected = normalize_called(item.get("expected_called"))
        if called_equal(expected, called):
            continue
        prepared.append((customer_id, expected, called))
    return prepared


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
