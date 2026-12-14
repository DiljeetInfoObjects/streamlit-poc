# Fabric Notebook Deployment Guide

Guide for publishing and operating the write notebook used by this POC.
Canonical source in the repo: [`notebooks/upsert_employees.py`](../notebooks/upsert_employees.py).

Consumers in the app:

- [`services/fabric_write.py`](../services/fabric_write.py) — RunNotebook job submit + poll
- [`services/repositories/fabric_repository.py`](../services/repositories/fabric_repository.py) — maps job outcomes to repository errors
- [`services/employee_models.py`](../services/employee_models.py) — parameter payload shapes
- [`config/settings.py`](../config/settings.py) / [`.env.example`](../.env.example) — IDs and table names

**Status:** This guide is derived from the current implementation. Notebook execution against a live Fabric workspace has **not** been verified in this project phase.

Do not change application code while following this guide unless you are intentionally updating the contract.

---

## 1. Create the Fabric notebook manually

1. Open your Microsoft Fabric workspace (same workspace you will put in `FABRIC_WORKSPACE_ID`).
2. **New item → Notebook**.
3. Name it something stable, e.g. `upsert_employees` (display name is independent of the item GUID).
4. Open the notebook. Prefer a **single Python cell** that holds the full contents of `notebooks/upsert_employees.py` (parameters as top-level assignments, then helpers, then `main()`).
5. Copy the entire file from the repo into that cell (or import via Fabric’s “Upload / paste” workflow if you use one).
6. Save the notebook.
7. Copy the notebook **item GUID** from the URL or item settings into `.env` as `FABRIC_NOTEBOOK_ID`.
8. Copy the workspace GUID into `FABRIC_WORKSPACE_ID`.

Optional: keep a second short cell for one-off seeding (see §4) so you do not accidentally seed on every RunOnDemand job. The production write path should run only the upsert cell.

---

## 2. Exact notebook parameter definitions and types

Fabric RunOnDemand injects values into **top-level Python variables** with the same names as the keys in `executionData.parameters`. The app serializes types via `_notebook_params_payload` in `fabric_write.py`:

| Python type | Fabric parameter `type` | Wire `value` |
|-------------|-------------------------|--------------|
| `bool` | `bool` | `"true"` / `"false"` |
| `int` | `int` | decimal string |
| `float` | `float` | decimal string |
| everything else | `string` | `str(value)` |

### 2.1 Parameter catalog (must match app + notebook)

Declare these as notebook parameters (Fabric UI: **Base parameters** / parameter cell) **or** as top-level assignments that RunOnDemand overwrites. Names and types must match exactly.

| Name | Type | Default in source | Create (`insert`) | Update (`merge`) | Notes |
|------|------|-------------------|-------------------|------------------|-------|
| `operation` | string | `"insert"` | `"insert"` | `"merge"` | Allow-listed |
| `employee_id` | int | `0` | required `> 0` | required `> 0` | Business key |
| `name` | string | `""` | required | optional — omit or `""` = keep | **Not required** in Parameters cell; max 200 on merge if set |
| `department` | string | `""` | required allow-list | optional — omit or `""` = keep | **Not required** in Parameters cell (required only for insert via notebook validation) |
| `salary` | int | `0` | required `≥ 0` | used only if `salary_provided` | |
| `salary_provided` | bool | `False` | unused | `true` when salary changes | App sends bool |
| `status` | string | `""` | required allow-list on insert | optional — omit or `""` = keep | **Not required** in Parameters cell; insert still validates allow-list |
| `expected_version` | int | `0` | unused | required `≥ 1` | OCC token (Delta `version` column is not a notebook parameter) |
| `idempotency_key` | string | `""` | **required** | not sent | Create idempotency |
| `created_at` | string | `""` | ISO-8601 | unused | Empty → `utcnow` |
| `updated_at` | string | `""` | ISO-8601 | ISO-8601 | Empty → `utcnow` |
| `target_table` | string | `"employees"` | from settings | from settings | Must be `employees` |
| `target_schema` | string | `"dbo"` | from settings | from settings | Must be `dbo` |
| `lakehouse_id` | string | `""` | if configured | if configured | Informational / context |
| `workspace_id` | string | `""` | if configured | if configured | Informational / context |

### 2.2 Allow-lists (notebook enforces)

```python
ALLOWED_OPERATIONS = {"insert", "merge"}
ALLOWED_STATUSES = {"Active", "Inactive", "On Leave"}
ALLOWED_DEPARTMENTS = {
    "Engineering", "Sales", "HR", "Finance", "Operations", "Marketing",
}
ALLOWED_TABLES = {"employees"}
ALLOWED_SCHEMAS = {"dbo"}
```

### 2.3 App payload mapping

**Create** (`EmployeeCreate.to_notebook_params` + context):

```text
operation, employee_id, name, department, salary, status,
idempotency_key, created_at, updated_at,
target_table, target_schema [, lakehouse_id, workspace_id]
```
(Delta row `version` starts at 1 inside the notebook — not a REST/Parameters input.)

**Update** (`EmployeeUpdate.to_notebook_params` + context):

```text
operation=merge, employee_id, expected_version,
salary, salary_provided, updated_at,
[+ name and/or department and/or status only when set],
target_table, target_schema [, lakehouse_id, workspace_id]
```

Partial UPDATE omits unset `name` / `department` / `status` so Fabric keeps
Parameters-cell defaults (`""`) and the notebook retains existing Delta values.

### 2.4 REST shape (what Streamlit will send)

```http
POST https://api.fabric.microsoft.com/v1/workspaces/{FABRIC_WORKSPACE_ID}/items/{FABRIC_NOTEBOOK_ID}/jobs/instances?jobType=RunNotebook
Authorization: Bearer <Fabric API token>
Content-Type: application/json
```

```json
{
  "executionData": {
    "parameters": {
      "operation": { "value": "insert", "type": "string" },
      "employee_id": { "value": "9001", "type": "int" },
      "name": { "value": "Test User", "type": "string" },
      "department": { "value": "Engineering", "type": "string" },
      "salary": { "value": "100000", "type": "int" },
      "status": { "value": "Active", "type": "string" },
      "idempotency_key": { "value": "manual-test-key-1", "type": "string" },
      "created_at": { "value": "2026-01-01T00:00:00+00:00", "type": "string" },
      "updated_at": { "value": "2026-01-01T00:00:00+00:00", "type": "string" },
      "target_table": { "value": "employees", "type": "string" },
      "target_schema": { "value": "dbo", "type": "string" },
      "lakehouse_id": { "value": "<FABRIC_LAKEHOUSE_ID>", "type": "string" },
      "workspace_id": { "value": "<FABRIC_WORKSPACE_ID>", "type": "string" }
    },
    "configuration": {
      "useStarterPool": true
    }
  }
}
```

`configuration.useStarterPool` is added by the app only when `FABRIC_LAKEHOUSE_ID` is set.

---

## 3. Attach the Lakehouse as the default Lakehouse

1. In the notebook, open **Add lakehouse** / **Lakehouse explorer** (wording varies by Fabric UI version).
2. Select the POC Lakehouse (the one whose SQL analytics endpoint you will put in `FABRIC_SQL_SERVER` / `FABRIC_SQL_DATABASE`).
3. Set it as the **default lakehouse** for the notebook so unqualified / schema-qualified Spark table names resolve to that Lakehouse catalog.
4. Confirm you can see (or will create) schemas under that Lakehouse.
5. Copy the Lakehouse **artifact** GUID into `FABRIC_LAKEHOUSE_ID` (recommended). This is the Lakehouse item ID in the workspace — **not** the SQL Analytics Endpoint GUID. SQL reads keep using `FABRIC_SQL_SERVER` / `FABRIC_SQL_DATABASE`; those settings stay separate.

Without a default lakehouse, `saveAsTable("dbo.employees")` and `DeltaTable.forName` may fail or write to an unexpected catalog.

---

## 4. Exact Delta table creation and initialization

### 4.1 Target tables

| Table | Purpose |
|-------|---------|
| `dbo.employees` | Employee rows + OCC `version` |
| `dbo.employee_create_keys` | Create idempotency ledger |

### 4.2 Schemas (must match notebook `EMPLOYEE_SCHEMA` / `IDEMPOTENCY_SCHEMA`)

**`dbo.employees`**

| Column | Spark type | Notes |
|--------|------------|-------|
| `employee_id` | Integer, not null | Business key (no Delta PK enforcement) |
| `name` | String, not null | |
| `department` | String, not null | Allow-listed values |
| `salary` | Integer, not null | |
| `status` | String, not null | Allow-listed values |
| `version` | Integer, not null | Starts at 1; increments on merge |
| `created_at` | Timestamp, not null | |
| `updated_at` | Timestamp, not null | |

**`dbo.employee_create_keys`**

| Column | Spark type | Notes |
|--------|------------|-------|
| `idempotency_key` | String, not null | Logical create key |
| `employee_id` | Integer, not null | Bound employee |
| `operation` | String, not null | e.g. `insert` |
| `status` | String, not null | e.g. `completed` |
| `created_at` | Timestamp, not null | |

### 4.3 Automatic creation (included in upsert notebook)

`ensure_table(spark)` runs on every insert/merge:

- Creates empty Delta `dbo.employees` if missing.
- Best-effort: if table exists without `version`, runs  
  `ALTER TABLE dbo.employees ADD COLUMNS (version INT NOT NULL DEFAULT 1)`.
- Creates empty Delta `dbo.employee_create_keys` if missing.

You can rely on the first successful insert/merge to initialize tables, or create them explicitly first.

### 4.4 Explicit initialization cell (optional, run once in the notebook UI)

Paste into a **separate** notebook cell and run manually (do not leave this as the only cell for RunOnDemand):

```python
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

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

employees = "dbo.employees"
keys = "dbo.employee_create_keys"

if not spark.catalog.tableExists(employees):
    (
        spark.createDataFrame([], EMPLOYEE_SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(employees)
    )
else:
    cols = {c.name for c in spark.table(employees).schema}
    if "version" not in cols:
        spark.sql(
            f"ALTER TABLE {employees} ADD COLUMNS (version INT NOT NULL DEFAULT 1)"
        )

if not spark.catalog.tableExists(keys):
    (
        spark.createDataFrame([], IDEMPOTENCY_SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(keys)
    )

# Idempotent seed (same rows as seed_sample_data in upsert_employees.py)
now = datetime.utcnow()
rows = [
    (1001, "Ava Chen", "Engineering", 120000, "Active", 1, now, now),
    (1002, "Ben Ortiz", "Sales", 95000, "Active", 1, now, now),
    (1003, "Chloe Patel", "HR", 88000, "On Leave", 1, now, now),
    (1004, "Diego Rossi", "Finance", 110000, "Active", 1, now, now),
    (1005, "Elena Berg", "Operations", 91000, "Inactive", 1, now, now),
]
source = spark.createDataFrame(rows, EMPLOYEE_SCHEMA)
delta_table = DeltaTable.forName(spark, employees)
(
    delta_table.alias("t")
    .merge(source.alias("s"), "t.employee_id = s.employee_id")
    .whenNotMatchedInsertAll()
    .execute()
)

display(spark.table(employees).orderBy("employee_id"))
display(spark.table(keys))
```

Alternatively, with the full upsert notebook loaded, call:

```python
spark = SparkSession.builder.getOrCreate()
seed_sample_data(spark)
```

### 4.5 Pre-existing table without `version`

1. Prefer letting `ensure_table` ALTER the column.
2. If ALTER fails (capacity / dialect limits), add `version` manually in the Lakehouse SQL/Spark UI as `INT NOT NULL` defaulting to `1`, then backfill if needed.
3. Merge path treats a missing `version` field as `actual_version = 1` when reading the current row.

---

## 5. Configure insert and merge operations

### 5.1 Dispatch

The notebook entrypoint is:

```python
def main() -> dict[str, Any]:
    spark = SparkSession.builder.getOrCreate()
    validate_params()
    if operation == "insert":
        return run_insert(spark)
    return run_merge(spark)
```

Set parameter `operation` to `"insert"` or `"merge"`. Invalid values fail validation before writes.

### 5.2 Insert behavior (`run_insert`)

1. `ensure_table`.
2. If `idempotency_key` already exists in `dbo.employee_create_keys`:
   - Same `employee_id` → success with `idempotent_replay: true` (no second insert).
   - Different `employee_id` → `ERROR_CODE=DUPLICATE`.
3. If `employee_id` already exists in `dbo.employees` → `ERROR_CODE=DUPLICATE`.
4. Claim key via Delta MERGE into `employee_create_keys`.
5. MERGE insert into `employees` (`whenNotMatchedInsertAll`) with `version = 1`.
6. Confirm the row landed; otherwise `DUPLICATE` (possible concurrent race).

### 5.3 Merge behavior (`run_merge`)

1. `ensure_table`.
2. Missing `employee_id` → `ERROR_CODE=NOT_FOUND`.
3. Compare stored `version` to `expected_version` → mismatch raises `ERROR_CODE=CONFLICT`.
4. Apply field updates (blank / unset fields keep current values; salary only if `salary_provided`).
5. MERGE with condition  
   `t.employee_id = s.employee_id AND t.version = <expected_version>`  
   and set `version = actual + 1`.
6. Re-read; if new version did not land → `ERROR_CODE=CONFLICT`.

### 5.4 Manual UI test parameters

**Insert**

| Parameter | Example |
|-----------|---------|
| `operation` | `insert` |
| `employee_id` | `9001` |
| `name` | `Notebook Probe` |
| `department` | `Engineering` |
| `salary` | `100000` |
| `status` | `Active` |
| `idempotency_key` | `manual-insert-9001` |
| `target_table` | `employees` |
| `target_schema` | `dbo` |

**Merge** (after insert; use current version from the table)

| Parameter | Example |
|-----------|---------|
| `operation` | `merge` |
| `employee_id` | `9001` |
| `expected_version` | `1` |
| `name` | `Notebook Probe Updated` |
| `department` | `` (empty keep) |
| `salary` | `0` |
| `salary_provided` | `false` |
| `status` | `` |
| `updated_at` | (ISO or empty) |
| `target_table` | `employees` |
| `target_schema` | `dbo` |

---

## 6. Structured errors: DUPLICATE, CONFLICT, NOT_FOUND, INTERNAL_ERROR

### 6.1 Contract the Python app parses

`fabric_write.parse_notebook_error_code` looks for:

```text
ERROR_CODE=<CODE>
```

inside the job’s `failureReason` text (regex `ERROR_CODE=([A-Z_]+)`).

`NotebookBusinessError` formats messages as:

```text
ERROR_CODE={code} {message}
```

and **re-raises** after printing `RESULT`, so the Fabric job status becomes **Failed** and `failureReason` should include that string.

### 6.2 Codes used by the current notebook

| Code | When raised | App mapping (`fabric_repository`) |
|------|-------------|-----------------------------------|
| `DUPLICATE` | Existing employee, key rebound, or insert race | `DuplicateEmployeeError` |
| `CONFLICT` | OCC version mismatch or merge did not apply | `ConcurrencyConflictError` (update path refreshes `actual_version` when possible) |
| `NOT_FOUND` | Merge target missing | `EmployeeNotFoundError` |
| `INTERNAL_ERROR` | Unexpected exception (wrapped) | Generic `RepositoryError` — UI gets job id only; detail logged server-side |

### 6.3 How to raise business errors (canonical pattern)

```python
class NotebookBusinessError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(f"ERROR_CODE={code} {message}")


# Examples already in upsert_employees.py:
raise NotebookBusinessError("DUPLICATE", f"employee_id {employee_id} already exists")
raise NotebookBusinessError(
    "CONFLICT",
    f"expected_version={expected_version} actual_version={actual_version}",
)
raise NotebookBusinessError("NOT_FOUND", f"employee_id {employee_id} not found for merge")
```

Top-level handler (already in source):

```python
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
    raise  # required so the Fabric job fails and failureReason is populated
```

### 6.4 INTERNAL_ERROR (implemented in `notebooks/upsert_employees.py`)

Unexpected exceptions are wrapped as `NotebookBusinessError("INTERNAL_ERROR", …)` so `failureReason` contains `ERROR_CODE=INTERNAL_ERROR`. Detail is truncated via `_safe_internal_message` (exception type + ≤200 chars, newlines collapsed).

```python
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
```

`FabricEmployeeRepository` maps `INTERNAL_ERROR` to:

```text
Notebook write failed due to an internal error (job_id=<id>)
```

Streamlit shows that message only. Full `failureReason` is logged at error level in the app process, not returned on the exception string.

After editing the repo file, **re-paste the notebook cell** into Fabric so the deployed item stays in sync (§8).

### 6.5 Success RESULT shape

```python
{
    "success": True,
    "operation": "insert" | "merge",
    "employee_id": <int>,
    "version": <int>,
    "error_code": None,
    "message": "<human readable>",
    # insert replay may also set:
    # "idempotent_replay": True,
}
```

The app does **not** parse this dict from the REST status API today; it confirms success via job status `Completed`, then re-reads the row through the SQL analytics endpoint.

---

## 7. Verify notebook execution independently (before Streamlit)

Do these in the Fabric portal with Streamlit still on `DATA_BACKEND=local` (or stopped).

### 7.1 Lakehouse / SQL readiness

1. Default lakehouse attached (§3).
2. Initialize / seed tables (§4).
3. In Lakehouse **SQL analytics endpoint**, run:

```sql
SELECT employee_id, name, department, salary, status, version, created_at, updated_at
FROM dbo.employees
ORDER BY employee_id;

SELECT * FROM dbo.employee_create_keys;
```

Confirm `version` exists. Note the SQL server hostname and database name for later `.env` use.

### 7.2 Interactive notebook runs

1. Set insert parameters (§5.4) and **Run** the upsert cell.
2. Expect printed `RESULT` with `"success": True` and a new Delta row.
3. Re-run **same** `idempotency_key` → success with idempotent replay message; still one employee row.
4. Re-run **same** `employee_id` with a **different** key → cell fails; message contains `ERROR_CODE=DUPLICATE`.
5. Run merge with correct `expected_version` → version increments.
6. Run merge with stale `expected_version` → `ERROR_CODE=CONFLICT`.
7. Run merge for unknown `employee_id` → `ERROR_CODE=NOT_FOUND`.

### 7.3 Optional: RunOnDemand from the item API (outside Streamlit)

Using a Fabric API token (Azure CLI / Postman / `scripts/test_interactive_auth.py` for token acquisition only):

1. `POST` job as in §2.4.
2. Read `Location` / body for `jobInstanceId`.
3. `GET .../jobs/instances/{jobId}` until `Completed` or `Failed`.
4. On failure, confirm `failureReason` contains `ERROR_CODE=...`.

This path exercises the same contract `FabricWriteService` uses. Do not point Streamlit at Fabric until these checks pass.

### 7.4 What “pass” means before connecting Streamlit

| Check | Pass criteria |
|-------|----------------|
| Insert | Row in `dbo.employees` with `version=1` |
| Idempotent key | Replay succeeds; no second row |
| Duplicate id | Job/cell fails with `ERROR_CODE=DUPLICATE` |
| Merge OCC | Version increments by 1 |
| Stale merge | `ERROR_CODE=CONFLICT` |
| Missing merge | `ERROR_CODE=NOT_FOUND` |
| SQL read | Analytics endpoint returns the same rows (allow brief lag) |

---

## 8. Publish changes and keep local source synchronized

### 8.1 Source of truth

Treat **`notebooks/upsert_employees.py` in git** as the contract source of truth for this POC. The Fabric notebook item is a **deployed copy**.

### 8.2 Deploy / update procedure

1. Edit `notebooks/upsert_employees.py` in the repo (or sync edits back immediately after portal changes).
2. Open the Fabric notebook item.
3. Replace the upsert cell contents with the full file.
4. Confirm parameter defaults still match §2 (Fabric UI parameter definitions can drift from cell assignments).
5. Save the notebook.
6. Re-run §7 smoke tests (insert + conflict at minimum).
7. Commit the repo file so git and Fabric stay aligned.

### 8.3 Sync checklist after any change

- [ ] Parameter names/types unchanged **or** app models + `fabric_write` + tests updated in the same change
- [ ] `ERROR_CODE=` strings still match repository mapping
- [ ] `ALLOWED_*` sets still match `employee_models.ALLOWED_DEPARTMENTS` / `EmployeeStatus`
- [ ] Table/schema allow-lists still match `FABRIC_SCHEMA` / `FABRIC_EMPLOYEES_TABLE`
- [ ] Seed / init cells (if separate) still match `EMPLOYEE_SCHEMA`
- [ ] Manual RunOnDemand or UI run completed successfully after publish

### 8.4 Avoid drift

| Practice | Reason |
|----------|--------|
| Never “quick fix” only in the Fabric UI without copying back to git | Streamlit and CI will disagree with production |
| Prefer whole-file replace over partial portal edits | Reduces missing helper / handler drift |
| Version-note in PR when notebook contract changes | Call out env / parameter / error-code impact |
| Keep seed logic out of the RunOnDemand cell if possible | Prevents accidental reseeding from the app |

### 8.5 Collect IDs for `.env` after publish

```env
DATA_BACKEND=fabric
FABRIC_WORKSPACE_ID=<workspace guid>
FABRIC_NOTEBOOK_ID=<notebook item guid>
FABRIC_LAKEHOUSE_ID=<lakehouse artifact guid>
FABRIC_SQL_SERVER=<….datawarehouse.fabric.microsoft.com>
FABRIC_SQL_DATABASE=<lakehouse display name>
FABRIC_SCHEMA=dbo
FABRIC_EMPLOYEES_TABLE=employees
```

`FABRIC_LAKEHOUSE_ID` must be the Lakehouse item GUID (OneLake path root). Do **not** paste the SQL Analytics Endpoint GUID there — that endpoint is configured only via `FABRIC_SQL_SERVER` / `FABRIC_SQL_DATABASE`.

Write path feature flag: `FABRIC_WRITE_MODE=notebook` (**default**, production) uses this notebook job flow. `FABRIC_WRITE_MODE=delta_rs` is experimental direct OneLake writing and does **not** submit notebook jobs; keep `notebook` unless intentionally testing delta-rs. Delta-rs creates are not cross-table atomic and must not be mixed with concurrent notebook writers.

Only switch Streamlit to `DATA_BACKEND=fabric` after §7 passes.

---

## Appendix A — Job lifecycle expected by the app

| API / poll outcome | `WriteExecutionState` | Caller action |
|--------------------|----------------------|---------------|
| `Completed` | `success` | SQL re-read employee |
| `Failed` (+ `ERROR_CODE`) | `failed` | Map DUPLICATE / CONFLICT / NOT_FOUND |
| `Failed` (no code) | `failed` | `RepositoryError` |
| Poll timeout / non-terminal | `unknown` | Keep `job_id` + `idempotency_key`; reconcile; **do not** resubmit create |

Reconcile = `GET` job status only (`FabricWriteService.reconcile_job`).

---

## Appendix B — Known Delta limitations (do not expect the notebook to fix)

- Delta does **not** enforce primary-key uniqueness across concurrent jobs.
- Concurrent creates with **different** idempotency keys for the same `employee_id` can still race.
- SQL analytics endpoint may lag briefly after a successful notebook job.
- `ALTER … version` is best-effort and may no-op on some tables.

---

## Appendix C — File reference

| Path | Role |
|------|------|
| `notebooks/upsert_employees.py` | Deployable PySpark notebook source |
| `services/fabric_write.py` | REST submit/poll + parameter typing + `ERROR_CODE` parse |
| `services/repositories/fabric_repository.py` | Outcome → domain errors; create reconcile |
| `services/employee_models.py` | Create/update parameter builders |
| `config/settings.py` | Required Fabric env vars |
| `.env.example` | Exact variable names |
