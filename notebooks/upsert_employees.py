# Databricks / Fabric Spark notebook source (Python)
# -----------------------------------------------------------------------------
# Import this into a Microsoft Fabric notebook named e.g. "upsert_employees".
# Attach the POC lakehouse as the notebook default lakehouse.
#
# Parameters are injected by Fabric RunOnDemand executionParameters.
# Table/schema names are allow-listed — never trust raw identifier strings.
#
# OCC: integer ``version``; updates require ``expected_version``.
# Create idempotency: ``idempotency_key`` recorded in dbo.employee_create_keys.
#
# Delta Lake race note:
#   Delta does NOT enforce primary-key uniqueness. Concurrent MERGEs with
#   different idempotency keys for the same employee_id can still race.
#   Same-key replays are made idempotent via employee_create_keys.
#   OCC MERGE conditions reduce lost updates but are not a distributed lock.
# -----------------------------------------------------------------------------

from datetime import datetime
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Parameters (overridden by Fabric RunNotebook executionParameters).
# Parameters cell in Fabric must declare these with matching types.
# For partial UPDATE, name/department/status are optional (default "").
# OCC uses expected_version only — do NOT declare a notebook parameter named
# ``version`` (Delta table still has a version column).
# ---------------------------------------------------------------------------
operation = "insert"  # insert | merge
employee_id = 0
name = ""  # optional on merge ("" = keep)
department = ""  # optional on merge ("" = keep); required on insert via validate_params
salary = 0
salary_provided = False  # True only when salary should change on merge
status = ""  # optional on merge ("" = keep); insert validates allow-list
expected_version = 0  # required >= 1 on merge (OCC)
idempotency_key = ""
created_at = ""
updated_at = ""
target_table = "employees"
target_schema = "dbo"
lakehouse_id = ""
workspace_id = ""

ALLOWED_OPERATIONS = {"insert", "merge"}
ALLOWED_STATUSES = {"Active", "Inactive", "On Leave"}
ALLOWED_DEPARTMENTS = {
    "Engineering",
    "Sales",
    "HR",
    "Finance",
    "Operations",
    "Marketing",
}
ALLOWED_TABLES = {"employees"}
ALLOWED_SCHEMAS = {"dbo"}

EMPLOYEE_SCHEMA = StructType(
    [
        StructField("employee_id", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("department", StringType(), False),
        StructField("salary", IntegerType(), False),
        StructField("status", StringType(), False),
        StructField("version", IntegerType(), False),
        StructField("created_at", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ]
)

IDEMPOTENCY_SCHEMA = StructType(
    [
        StructField("idempotency_key", StringType(), False),
        StructField("employee_id", IntegerType(), False),
        StructField("operation", StringType(), False),
        StructField("status", StringType(), False),
        StructField("created_at", TimestampType(), False),
    ]
)

RESULT: dict[str, Any] = {
    "success": False,
    "operation": None,
    "employee_id": None,
    "version": None,
    "error_code": None,
    "message": "",
}


class NotebookBusinessError(ValueError):
    """Raised with ERROR_CODE=... so the Fabric job failureReason is parseable."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(f"ERROR_CODE={code} {message}")


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _safe_internal_message(exc: BaseException) -> str:
    """Build a short INTERNAL_ERROR detail (no huge Spark/Java dumps)."""
    exc_type = type(exc).__name__
    text = str(exc).strip().replace("\n", " ")
    if len(text) > 200:
        text = text[:200] + "..."
    if not text:
        return exc_type
    return f"{exc_type}: {text}"


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y"}
    return bool(value)


def _parse_ts(value: str) -> datetime:
    if not value:
        return datetime.utcnow()
    cleaned = value.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(cleaned)
    except ValueError:
        return datetime.utcnow()


def validate_params() -> None:
    _require(operation in ALLOWED_OPERATIONS, f"Invalid operation: {operation}")
    _require(isinstance(employee_id, int) and employee_id > 0, "employee_id must be > 0")
    _require(target_table in ALLOWED_TABLES, f"Invalid target_table: {target_table}")
    _require(target_schema in ALLOWED_SCHEMAS, f"Invalid target_schema: {target_schema}")

    if operation == "insert":
        # CREATE remains strict: name, department, status, salary, idempotency_key
        _require(bool(str(name).strip()), "name is required for insert")
        _require(department in ALLOWED_DEPARTMENTS, f"Invalid department: {department}")
        _require(isinstance(salary, int) and salary >= 0, "salary must be >= 0")
        _require(status in ALLOWED_STATUSES, f"Invalid status: {status}")
        _require(bool(str(idempotency_key).strip()), "idempotency_key is required")
        return

    # MERGE / partial UPDATE: blank optional fields mean "keep existing"
    _require(
        isinstance(expected_version, int) and expected_version >= 1,
        "expected_version must be >= 1 for merge",
    )
    if str(name).strip():
        _require(len(str(name).strip()) <= 200, "name too long")
    if str(department).strip():
        _require(department in ALLOWED_DEPARTMENTS, f"Invalid department: {department}")
    if str(status).strip():
        _require(status in ALLOWED_STATUSES, f"Invalid status: {status}")
    if _as_bool(salary_provided):
        _require(isinstance(salary, int) and salary >= 0, "salary must be >= 0")
    has_change = bool(
        str(name).strip()
        or str(department).strip()
        or str(status).strip()
        or _as_bool(salary_provided)
    )
    _require(has_change, "merge requires at least one field to update")


def qualified_table() -> str:
    return f"{target_schema}.{target_table}"


def idempotency_table() -> str:
    return f"{target_schema}.employee_create_keys"


def ensure_table(spark: SparkSession) -> None:
    table = qualified_table()
    if not spark.catalog.tableExists(table):
        (
            spark.createDataFrame([], EMPLOYEE_SCHEMA)
            .write.format("delta")
            .mode("overwrite")
            .saveAsTable(table)
        )
    else:
        # Best-effort add version for older tables (may no-op / fail if unsupported)
        try:
            cols = {c.name for c in spark.table(table).schema}
            if "version" not in cols:
                spark.sql(
                    f"ALTER TABLE {table} ADD COLUMNS (version INT NOT NULL DEFAULT 1)"
                )
        except Exception:
            pass

    keys = idempotency_table()
    if not spark.catalog.tableExists(keys):
        (
            spark.createDataFrame([], IDEMPOTENCY_SCHEMA)
            .write.format("delta")
            .mode("overwrite")
            .saveAsTable(keys)
        )


def seed_sample_data(spark: SparkSession) -> None:
    """Idempotent seed of five sample employees (MERGE on employee_id)."""
    from delta.tables import DeltaTable

    ensure_table(spark)
    table = qualified_table()
    now = datetime.utcnow()
    rows = [
        (1001, "Ava Chen", "Engineering", 120000, "Active", 1, now, now),
        (1002, "Ben Ortiz", "Sales", 95000, "Active", 1, now, now),
        (1003, "Chloe Patel", "HR", 88000, "On Leave", 1, now, now),
        (1004, "Diego Rossi", "Finance", 110000, "Active", 1, now, now),
        (1005, "Elena Berg", "Operations", 91000, "Inactive", 1, now, now),
    ]
    source = spark.createDataFrame(rows, EMPLOYEE_SCHEMA)
    delta_table = DeltaTable.forName(spark, table)
    (
        delta_table.alias("t")
        .merge(source.alias("s"), "t.employee_id = s.employee_id")
        .whenNotMatchedInsertAll()
        .execute()
    )


def run_insert(spark: SparkSession) -> dict[str, Any]:
    from delta.tables import DeltaTable

    ensure_table(spark)
    table = qualified_table()
    keys_table = idempotency_table()
    key = str(idempotency_key).strip()
    now = datetime.utcnow()

    # Idempotent replay: same key already completed
    prior = (
        spark.table(keys_table)
        .filter(F.col("idempotency_key") == key)
        .collect()
    )
    if prior:
        row = prior[0]
        if int(row["employee_id"]) != int(employee_id):
            raise NotebookBusinessError(
                "DUPLICATE",
                f"idempotency_key bound to employee_id={row['employee_id']}",
            )
        return {
            "success": True,
            "operation": "insert",
            "employee_id": int(employee_id),
            "version": 1,
            "error_code": None,
            "message": f"Idempotent replay for key={key}",
            "idempotent_replay": True,
        }

    existing = spark.table(table).filter(F.col("employee_id") == int(employee_id)).count()
    if existing:
        raise NotebookBusinessError(
            "DUPLICATE", f"employee_id {employee_id} already exists"
        )

    # Claim idempotency key (best-effort under Delta; see race note above)
    key_source = spark.createDataFrame(
        [(key, int(employee_id), "insert", "completed", now)],
        IDEMPOTENCY_SCHEMA,
    )
    key_delta = DeltaTable.forName(spark, keys_table)
    (
        key_delta.alias("t")
        .merge(key_source.alias("s"), "t.idempotency_key = s.idempotency_key")
        .whenNotMatchedInsertAll()
        .execute()
    )
    # If another job claimed the key first, treat as replay
    claimed = (
        spark.table(keys_table)
        .filter(F.col("idempotency_key") == key)
        .collect()
    )
    if claimed and int(claimed[0]["employee_id"]) != int(employee_id):
        raise NotebookBusinessError(
            "DUPLICATE",
            f"idempotency_key bound to employee_id={claimed[0]['employee_id']}",
        )
    if claimed and spark.table(table).filter(F.col("employee_id") == int(employee_id)).count():
        return {
            "success": True,
            "operation": "insert",
            "employee_id": int(employee_id),
            "version": 1,
            "error_code": None,
            "message": f"Idempotent replay after key claim for key={key}",
            "idempotent_replay": True,
        }

    created = _parse_ts(created_at)
    updated = _parse_ts(updated_at)
    source = spark.createDataFrame(
        [
            (
                int(employee_id),
                str(name).strip(),
                str(department),
                int(salary),
                str(status),
                1,
                created,
                updated,
            )
        ],
        EMPLOYEE_SCHEMA,
    )
    delta_table = DeltaTable.forName(spark, table)
    (
        delta_table.alias("t")
        .merge(source.alias("s"), "t.employee_id = s.employee_id")
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Confirm insert landed (concurrent racer may have inserted first)
    landed = spark.table(table).filter(F.col("employee_id") == int(employee_id)).count()
    if not landed:
        raise NotebookBusinessError(
            "DUPLICATE",
            f"insert did not land for employee_id={employee_id} (concurrent race?)",
        )

    return {
        "success": True,
        "operation": "insert",
        "employee_id": int(employee_id),
        "version": 1,
        "error_code": None,
        "message": f"Inserted employee_id={employee_id}",
    }


def run_merge(spark: SparkSession) -> dict[str, Any]:
    from delta.tables import DeltaTable

    ensure_table(spark)
    table = qualified_table()
    delta_table = DeltaTable.forName(spark, table)

    existing_df = spark.table(table).filter(F.col("employee_id") == int(employee_id))
    if existing_df.count() == 0:
        raise NotebookBusinessError(
            "NOT_FOUND", f"employee_id {employee_id} not found for merge"
        )

    current = existing_df.collect()[0]
    # Support tables missing version (treat as 1)
    try:
        actual_version = int(current["version"])
    except Exception:
        actual_version = 1

    if actual_version != int(expected_version):
        raise NotebookBusinessError(
            "CONFLICT",
            f"expected_version={expected_version} actual_version={actual_version}",
        )

    # Partial UPDATE: omitted / blank name|department|status keep current Delta
    # values (Fabric Parameters defaults are ""). Salary only when salary_provided.
    # OCC: expected_version must match before merge.
    new_name = current["name"]
    if str(name).strip():
        new_name = str(name).strip()
    new_dept = current["department"]
    if department in ALLOWED_DEPARTMENTS:
        new_dept = department
    new_salary = current["salary"]
    if _as_bool(salary_provided):
        new_salary = int(salary)
    new_status = current["status"]
    if status in ALLOWED_STATUSES:
        new_status = status
    new_updated = _parse_ts(updated_at)
    new_version = actual_version + 1

    source = spark.createDataFrame(
        [
            (
                int(employee_id),
                new_name,
                new_dept,
                int(new_salary),
                new_status,
                new_version,
                current["created_at"],
                new_updated,
            )
        ],
        EMPLOYEE_SCHEMA,
    )

    (
        delta_table.alias("t")
        .merge(
            source.alias("s"),
            "t.employee_id = s.employee_id AND t.version = "
            + str(int(expected_version)),
        )
        .whenMatchedUpdateAll()
        .execute()
    )

    # Verify OCC write landed
    after = (
        spark.table(table)
        .filter(F.col("employee_id") == int(employee_id))
        .collect()
    )
    if not after:
        raise NotebookBusinessError("NOT_FOUND", f"employee_id {employee_id} missing after merge")
    try:
        after_version = int(after[0]["version"])
    except Exception:
        after_version = -1
    if after_version != new_version:
        raise NotebookBusinessError(
            "CONFLICT",
            f"OCC merge did not apply; expected new version={new_version} "
            f"actual={after_version}",
        )

    return {
        "success": True,
        "operation": "merge",
        "employee_id": int(employee_id),
        "version": new_version,
        "error_code": None,
        "message": f"Merged employee_id={employee_id} version={new_version}",
    }


def main() -> dict[str, Any]:
    spark = SparkSession.builder.getOrCreate()
    validate_params()
    if operation == "insert":
        return run_insert(spark)
    return run_merge(spark)


try:
    RESULT = main()
    print(RESULT)
except NotebookBusinessError as exc:
    RESULT = {
        "success": False,
        "operation": operation,
        "employee_id": employee_id,
        "version": None,
        "error_code": exc.code,
        "message": str(exc),
    }
    print(RESULT)
    raise
except Exception as exc:  # noqa: BLE001
    # Unexpected failures: structured INTERNAL_ERROR for failureReason parsing.
    # DUPLICATE / CONFLICT / NOT_FOUND remain NotebookBusinessError above.
    wrapped = NotebookBusinessError("INTERNAL_ERROR", _safe_internal_message(exc))
    RESULT = {
        "success": False,
        "operation": operation,
        "employee_id": employee_id,
        "version": None,
        "error_code": "INTERNAL_ERROR",
        "message": str(wrapped),
    }
    print(RESULT)
    raise wrapped from exc
