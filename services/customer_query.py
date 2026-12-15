"""Shared customer filter SQL used by SQLite and Fabric reads.

The select list is the five visible columns. Hidden columns are never named.
"""

from __future__ import annotations

from typing import Any, Optional

from services.customer_models import CALLED_FILTERS

CUSTOMER_VISIBLE_COLUMNS = (
    "customer_id",
    "customer_name",
    "city",
    "segment",
    "called",
)

_HIDDEN_COLUMNS = (
    "phone",
    "email",
    "address",
    "annual_revenue",
    "created_at",
)


def build_customer_where(
    *,
    search: Optional[str],
    called_filter: str,
) -> tuple[str, list[Any]]:
    """Return an AND-suffix (possibly empty) and bound parameters.

    ``Not Called`` matches ``called = 0`` and ``called IS NULL``.
    """
    if called_filter not in CALLED_FILTERS:
        raise ValueError(
            f"called_filter must be one of: {', '.join(CALLED_FILTERS)}"
        )
    clauses: list[str] = []
    params: list[Any] = []
    if search and search.strip():
        pattern = f"%{search.strip()}%"
        clauses.append("(customer_name LIKE ? OR customer_id LIKE ?)")
        params.extend([pattern, pattern])
    if called_filter == "Called":
        clauses.append("called = 1")
    elif called_filter == "Not Called":
        clauses.append("(called = 0 OR called IS NULL)")
    if not clauses:
        return "", params
    return " AND " + " AND ".join(clauses), params


def customer_page_sql(
    table: str,
    *,
    search: Optional[str],
    called_filter: str,
    dialect: str,
) -> tuple[str, str, list[Any]]:
    """Return count SQL, page SQL, and the filter parameters.

    Pagination placeholders are left at the end of the page SQL.
    T-SQL binds OFFSET then FETCH. SQLite binds LIMIT then OFFSET.
    """
    if dialect not in {"tsql", "sqlite"}:
        raise ValueError(f"Unsupported SQL dialect: {dialect}")
    where, params = build_customer_where(search=search, called_filter=called_filter)
    columns = ", ".join(CUSTOMER_VISIBLE_COLUMNS)
    count_sql = f"SELECT COUNT(*) AS total FROM {table} WHERE 1=1{where}"
    if dialect == "tsql":
        page_sql = (
            f"SELECT {columns} FROM {table} WHERE 1=1{where} "
            "ORDER BY customer_id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        )
    else:
        page_sql = (
            f"SELECT {columns} FROM {table} WHERE 1=1{where} "
            "ORDER BY customer_id LIMIT ? OFFSET ?"
        )
    for hidden in _HIDDEN_COLUMNS:
        if hidden in count_sql or hidden in page_sql:
            raise RuntimeError(f"customer SQL must not reference {hidden}")
    return count_sql, page_sql, params
