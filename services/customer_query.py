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


def _search_clause(dialect: str) -> str:
    """Case-insensitive substring match.

    Fabric's SQL endpoint compares ``LIKE`` with a case-sensitive collation,
    so ``ada`` does not match ``Ada``. The wildcards stay in SQL. A bound
    ``%term%`` pattern is not treated as a wildcard there and matches nothing.
    """
    if dialect == "tsql":
        return (
            "(CHARINDEX(LOWER(?), LOWER(customer_name)) > 0 "
            "OR CHARINDEX(LOWER(?), LOWER(customer_id)) > 0)"
        )
    return (
        "(INSTR(LOWER(customer_name), LOWER(?)) > 0 "
        "OR INSTR(LOWER(customer_id), LOWER(?)) > 0)"
    )


def build_customer_where(
    *,
    search: Optional[str],
    called_filter: str,
    dialect: str,
) -> tuple[str, list[Any]]:
    """Return an AND-suffix (possibly empty) and bound parameters.

    ``Not Called`` matches ``called = 0`` and ``called IS NULL``.
    """
    if called_filter not in CALLED_FILTERS:
        raise ValueError(
            f"called_filter must be one of: {', '.join(CALLED_FILTERS)}"
        )
    if dialect not in {"tsql", "sqlite"}:
        raise ValueError(f"Unsupported SQL dialect: {dialect}")
    clauses: list[str] = []
    params: list[Any] = []
    if search and search.strip():
        term = search.strip()
        clauses.append(_search_clause(dialect))
        params.extend([term, term])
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
    where, params = build_customer_where(
        search=search, called_filter=called_filter, dialect=dialect
    )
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
