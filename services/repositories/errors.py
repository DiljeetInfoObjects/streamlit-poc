"""Repository errors for Customer Calling.

This module does not import customer models.
"""

from __future__ import annotations


class RepositoryError(Exception):
    """Base error for repository operations."""


class WriteStateUnknownError(RepositoryError):
    """Raised when a write outcome cannot be confirmed.

    Callers must reconcile using ``job_id`` and must not submit the write again.
    """

    def __init__(self, message: str, *, job_id: str) -> None:
        self.job_id = job_id
        super().__init__(message)


class BackendConfigurationError(RepositoryError):
    """Raised when backend configuration is missing or invalid."""
