"""Wall-clock result wrapper shared by directory services."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional


@dataclass
class TimedResult:
    """Wrapper that includes wall-clock duration for UI display."""

    value: Any
    duration_seconds: float
    job_id: Optional[str] = None
    idempotency_key: Optional[str] = None
