"""SQLite customer pages, filters, and called-only updates."""

from __future__ import annotations

import pytest

from config.settings import Settings
from services.customer_errors import (
    CustomerConcurrencyConflictError,
    CustomerNotFoundError,
)
from services.customer_models import CUSTOMER_VISIBLE_FIELDS
from services.customer_query import customer_page_sql
from services.customer_service import CustomerService
from services.repositories.factory import create_customer_repository
from services.repositories.sqlite_customer_repository import SqliteCustomerRepository


def _repo(tmp_path) -> SqliteCustomerRepository:
    return SqliteCustomerRepository(tmp_path / "customers.db")


def _insert(repo: SqliteCustomerRepository, rows: list[tuple]) -> None:
    with repo._connect() as conn:
        conn.executemany(
            """
            INSERT INTO customers_poc (
                customer_id, customer_name, city, segment, called,
                phone, email, address, annual_revenue, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )


def _seed(repo: SqliteCustomerRepository) -> None:
    _insert(
        repo,
        [
            ("C100003", "Cara", "Dallas", "B", 1, "p3", "e3", "a3", "3.00", "t3"),
            ("C100001", "Ada", "Austin", "A", 0, "p1", "e1", "a1", "1.00", "t1"),
            ("C100002", "Bea", "Boston", "A", None, "p2", "e2", "a2", "2.00", "t2"),
            ("C100004", "Ada North", "Austin", "C", 0, "p4", "e4", "a4", "4.00", "t4"),
            ("C100005", "Evan", "El Paso", "A", 1, "p5", "e5", "a5", "5.00", "t5"),
        ],
    )


def test_search_filter_pagination_and_nulls(tmp_path):
    repo = _repo(tmp_path)
    _seed(repo)

    all_page = repo.get_page(
        search=None, called_filter="All", page_index=0, page_size=2
    )
    assert all_page.total == 5
    assert [row.customer_id for row in all_page.rows] == ["C100001", "C100002"]
    assert set(all_page.rows[0].model_dump()) == set(CUSTOMER_VISIBLE_FIELDS)

    second = repo.get_page(
        search=None, called_filter="All", page_index=1, page_size=2
    )
    assert [row.customer_id for row in second.rows] == ["C100003", "C100004"]
    last = repo.get_page(
        search=None, called_filter="All", page_index=2, page_size=2
    )
    assert [row.customer_id for row in last.rows] == ["C100005"]

    called = repo.get_page(
        search=None, called_filter="Called", page_index=0, page_size=100
    )
    assert called.total == 2
    assert [row.customer_id for row in called.rows] == ["C100003", "C100005"]

    not_called = repo.get_page(
        search=None, called_filter="Not Called", page_index=0, page_size=100
    )
    assert not_called.total == 3
    assert [row.customer_id for row in not_called.rows] == [
        "C100001",
        "C100002",
        "C100004",
    ]
    null_row = next(row for row in not_called.rows if row.customer_id == "C100002")
    assert null_row.called is None

    by_name = repo.get_page(
        search="ada", called_filter="All", page_index=0, page_size=100
    )
    assert by_name.total == 2
    assert [row.customer_id for row in by_name.rows] == ["C100001", "C100004"]

    by_id = repo.get_page(
        search="C100003", called_filter="All", page_index=0, page_size=100
    )
    assert [row.customer_id for row in by_id.rows] == ["C100003"]

    filtered_search = repo.get_page(
        search="ada", called_filter="Not Called", page_index=0, page_size=100
    )
    assert filtered_search.total == 2


def test_called_by_ids_is_empty_without_a_query(tmp_path):
    repo = _repo(tmp_path)
    _seed(repo)
    assert repo.called_by_ids([]) == {}
    found = repo.called_by_ids(["C100002", "missing", "C100001"])
    assert found == {"C100002": None, "C100001": False}


def test_update_called_changes_only_called_and_conflicts(tmp_path):
    repo = _repo(tmp_path)
    _seed(repo)
    updated = repo.update_called(
        "C100002", expected_called=None, called=True
    )
    assert updated.called is True
    assert updated.customer_name == "Bea"

    with repo._connect() as conn:
        hidden = conn.execute(
            """
            SELECT phone, email, address, annual_revenue, created_at, called
            FROM customers_poc WHERE customer_id = ?
            """,
            ("C100002",),
        ).fetchone()
    assert hidden["called"] == 1
    assert hidden["phone"] == "p2"
    assert hidden["email"] == "e2"
    assert hidden["address"] == "a2"
    assert hidden["annual_revenue"] == "2.00"
    assert hidden["created_at"] == "t2"

    same = repo.update_called("C100002", expected_called=True, called=True)
    assert same.called is True

    try:
        repo.update_called("C100002", expected_called=False, called=False)
        raise AssertionError("stale expected called should conflict")
    except CustomerConcurrencyConflictError as exc:
        assert exc.actual_called is True

    try:
        repo.update_called("missing", expected_called=False, called=True)
        raise AssertionError("missing customer should be not found")
    except CustomerNotFoundError as exc:
        assert exc.customer_id == "missing"


def test_update_called_many_saves_matches_and_leaves_conflicts(tmp_path):
    repo = _repo(tmp_path)
    _seed(repo)
    result = repo.update_called_many(
        [
            {"customer_id": "C100001", "expected_called": False, "called": True},
            {"customer_id": "C100002", "expected_called": None, "called": True},
            {"customer_id": "C100003", "expected_called": None, "called": False},
        ]
    )
    assert {row.customer_id: row.called for row in result.saved} == {
        "C100001": True,
        "C100002": True,
    }
    assert len(result.errors) == 1
    assert result.errors[0].customer_id == "C100003"
    assert result.errors[0].actual_called is True
    with repo._connect() as conn:
        rows = {
            row["customer_id"]: row
            for row in conn.execute(
                """
                SELECT customer_id, called, phone, email, address, annual_revenue
                FROM customers_poc
                WHERE customer_id IN ('C100001', 'C100002', 'C100003')
                """
            ).fetchall()
        }
    assert rows["C100001"]["called"] == 1
    assert rows["C100001"]["phone"] == "p1"
    assert rows["C100002"]["called"] == 1
    assert rows["C100002"]["email"] == "e2"
    assert rows["C100003"]["called"] == 1
    assert rows["C100003"]["address"] == "a3"


def test_sql_selects_visible_columns_only():
    count_sql, page_sql, params = customer_page_sql(
        "[dbo].[customers_poc]",
        search="Ada",
        called_filter="Not Called",
        dialect="tsql",
    )
    assert "OFFSET ? ROWS FETCH NEXT ? ROWS ONLY" in page_sql
    assert "CHARINDEX(LOWER(?), LOWER(customer_name))" in page_sql
    assert "phone" not in page_sql
    assert "created_at" not in page_sql
    assert params == ["Ada", "Ada"]
    assert "called = 0 OR called IS NULL" in count_sql

    _, sqlite_page, _ = customer_page_sql(
        "customers_poc",
        search=None,
        called_filter="Called",
        dialect="sqlite",
    )
    assert "LIMIT ? OFFSET ?" in sqlite_page
    assert "called = 1" in sqlite_page


def test_local_factory_uses_sqlite(tmp_path):
    settings = Settings(
        _env_file=None,
        DATA_BACKEND="local",
        SQLITE_DB_PATH=str(tmp_path / "local.db"),
    )
    repo = create_customer_repository(settings)
    assert isinstance(repo, SqliteCustomerRepository)
    service = CustomerService(repo)
    page = service.list_customers(page_size=100).value
    assert page.total == 0
    assert page.rows == []


def test_fabric_init_failure_does_not_return_sqlite(monkeypatch, tmp_path):
    from services.repositories.errors import BackendConfigurationError

    settings = Settings(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="tenant",
        FABRIC_SQL_SERVER="sql.example",
        FABRIC_SQL_DATABASE="lakehouse",
        FABRIC_WORKSPACE_ID="ws",
        FABRIC_LAKEHOUSE_ID="lh",
        SQLITE_DB_PATH=str(tmp_path / "should-not-open.db"),
    )

    def explode(*args, **kwargs):
        raise RuntimeError("fabric down")

    monkeypatch.setattr(
        "services.repositories.fabric_customer_repository.FabricCustomerRepository",
        explode,
    )
    with pytest.raises(BackendConfigurationError, match="fabric down"):
        create_customer_repository(settings)
    assert not (tmp_path / "should-not-open.db").exists()


def test_fabric_repository_starts_without_tenant_or_secret():
    from services.repositories.fabric_customer_repository import (
        FabricCustomerRepository,
    )

    settings = Settings(
        _env_file=None,
        DATA_BACKEND="fabric",
        AUTH_MODE="default",
        FABRIC_WORKSPACE_ID="ws",
        FABRIC_LAKEHOUSE_ID="lh",
        FABRIC_SQL_SERVER="sql.example",
        FABRIC_SQL_DATABASE="lakehouse",
    )
    repo = FabricCustomerRepository(settings)
    assert repo.backend_name == "FABRIC"
    assert settings.azure_tenant_id is None
    assert settings.azure_client_secret is None


def test_missing_sql_config_does_not_ask_for_tenant():
    from services.repositories.errors import BackendConfigurationError
    from services.repositories.fabric_customer_repository import (
        FabricCustomerRepository,
    )

    settings = Settings(_env_file=None, DATA_BACKEND="fabric", AUTH_MODE="default")
    with pytest.raises(BackendConfigurationError, match="FABRIC_SQL_SERVER") as caught:
        FabricCustomerRepository(settings)
    text = str(caught.value)
    assert "FABRIC_SQL_DATABASE" in text
    assert "AZURE_TENANT_ID" not in text
    assert "AZURE_CLIENT_SECRET" not in text


def test_fabric_customer_repository_reports_missing_settings():
    from services.repositories.errors import BackendConfigurationError
    from services.repositories.fabric_customer_repository import (
        FabricCustomerRepository,
    )

    settings = Settings(
        _env_file=None,
        DATA_BACKEND="fabric",
        AZURE_TENANT_ID="tenant",
        FABRIC_SQL_SERVER="sql.example",
        FABRIC_SQL_DATABASE="lakehouse",
        FABRIC_WORKSPACE_ID="ws",
    )
    with pytest.raises(BackendConfigurationError, match="FABRIC_LAKEHOUSE_ID"):
        FabricCustomerRepository(settings)
