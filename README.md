# Microsoft Fabric + Streamlit CRUD POC

Streamlit employee CRUD with **pluggable backends**:

| `DATA_BACKEND` | Behavior |
|----------------|----------|
| `local` (default) | Persistent SQLite — works offline, no Fabric required |
| `fabric` | Entra auth → Lakehouse SQL analytics **read** + Notebook REST **write** |

Switching backends is a **configuration change only**. The UI talks to `EmployeeService`, never to backend-specific clients directly. Fabric failures **never** silently fall back to SQLite.

## Architecture

```
Streamlit (app.py)
└── EmployeeService
    └── EmployeeRepository (interface)
        ├── SqliteEmployeeRepository     DATA_BACKEND=local
        └── FabricEmployeeRepository     DATA_BACKEND=fabric
              ├── fabric_read.py   (SQL analytics / ODBC + Entra SQL token)
              └── fabric_write.py  (Notebook jobs REST + Entra Fabric token)
```

| Concern | Mechanism |
|--------|-----------|
| Local data | SQLite file (`SQLITE_DB_PATH`, default `data/employees.db`) |
| Fabric read | `pyodbc` + ODBC Driver 18 + Entra token (`https://database.windows.net`) |
| Fabric write | Notebook `RunNotebook` job + status poll (`https://api.fabric.microsoft.com`) |
| Auth (Fabric) | `InteractiveBrowserCredential` (local) / `DefaultAzureCredential` (ACA) |
| Secrets | `.env` only — never committed |

SQL analytics endpoint is **read-only**. Writes never go through `pyodbc`.

## Project layout

```
app.py
config/settings.py
services/
  auth.py
  employee_models.py
  employee_service.py
  fabric_read.py
  fabric_write.py
  repositories/
    base.py
    sqlite_repository.py
    fabric_repository.py
    factory.py
notebooks/upsert_employees.py
data/                  # local SQLite (gitignored *.db)
tests/
Dockerfile
.env.example
```

## Data model

| Column | Type | Notes |
|--------|------|--------|
| `employee_id` | int | Unique business key |
| `name` | string | |
| `department` | string | Allow-listed |
| `salary` | int | |
| `status` | string | Active / Inactive / On Leave |
| `created_at` | timestamp | |
| `updated_at` | timestamp | |

Local SQLite auto-seeds **20** employees (1001–1020) on first start.

---

## Local setup (SQLite)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # or ensure DATA_BACKEND=local
streamlit run app.py
```

No Entra sign-in and no Fabric resources are required for `DATA_BACKEND=local`.

## Backend switching

```env
DATA_BACKEND=local
SQLITE_DB_PATH=data/employees.db
```

```env
DATA_BACKEND=fabric
# plus Fabric + Entra variables below
```

Unknown `DATA_BACKEND` values fail at startup. Incomplete Fabric config raises a clear error — **no SQLite fallback**.

## Fabric configuration requirements

Required when `DATA_BACKEND=fabric`:

```env
AZURE_TENANT_ID=
AZURE_CLIENT_ID=
AUTH_MODE=interactive
FABRIC_SQL_SERVER=          # SQL Analytics Endpoint host (*.datawarehouse.fabric.microsoft.com)
FABRIC_SQL_DATABASE=        # usually Lakehouse display name
FABRIC_WORKSPACE_ID=
FABRIC_NOTEBOOK_ID=
FABRIC_LAKEHOUSE_ID=        # Lakehouse *artifact* GUID (not the SQL Analytics Endpoint GUID)
FABRIC_WRITE_MODE=notebook  # notebook (default) | delta_rs (experimental)
FABRIC_SCHEMA=dbo
FABRIC_EMPLOYEES_TABLE=employees
```

`FABRIC_WRITE_MODE` selects the Fabric write path. **`notebook` is the default and remains the production path** (RunNotebook submit + poll). `delta_rs` routes creates/updates through direct OneLake Delta (`FabricDeltaWriteService`) while SQL Analytics reads stay unchanged. There is no automatic fallback from delta-rs to notebook or SQLite.

`delta_rs` limitations: create claims `employee_create_keys` and inserts `employees` in **two separate** Delta commits (not cross-table atomic); Delta does not enforce `employee_id` uniqueness; do not run notebook and delta_rs writers against the same tables at the same time.

`FABRIC_LAKEHOUSE_ID` is the Lakehouse item GUID used for OneLake paths and optional notebook job context.  
`FABRIC_SQL_SERVER` / `FABRIC_SQL_DATABASE` target the separate SQL Analytics Endpoint for ODBC reads — do not put that endpoint’s GUID in `FABRIC_LAKEHOUSE_ID`.

Also required on the host for SQL reads: **Microsoft ODBC Driver 18**.

### Manual Fabric portal checklist

1. Fabric trial/capacity workspace  
2. Lakehouse + `dbo.employees` Delta table  
3. Seed data (notebook `seed_sample_data` or equivalent)  
4. Publish `upsert_employees` notebook (from `notebooks/upsert_employees.py`) with default lakehouse  
5. Collect workspace / **Lakehouse artifact** / notebook IDs, plus SQL server hostname and database name (SQL endpoint ≠ Lakehouse GUID)  

See earlier milestone docs for Entra app `Fabric-Streamlit-POC` (public client, delegated SQL + Notebook scopes). Do not commit secrets.

Auth scopes remain separate:

- SQL → `https://database.windows.net/.default`
- Fabric REST → `https://api.fabric.microsoft.com/.default`

Isolated auth smoke test (no Fabric data calls):

```bash
python scripts/test_interactive_auth.py
```

## Testing

```bash
source .venv/bin/activate
pytest
```

Coverage includes:

- SQLite CRUD, duplicates, missing rows, invalid input  
- Transaction rollback / concurrent updates  
- Repository protocol + factory selection  
- Fabric adapter with **mocks** (no live Fabric calls)  
- Notebook poll success/failure handling  
- Existing auth / settings / write-service unit tests  

## Docker / Azure Container Apps

```bash
docker build -t fabric-employees-poc .
docker run --rm -p 8501:8501 --env-file .env \
  -e DATA_BACKEND=local \
  fabric-employees-poc
```

For Fabric in ACA, prefer `AUTH_MODE=default` + managed identity; set `DATA_BACKEND=fabric` and Fabric env vars. Health check: `http://127.0.0.1:8501/_stcore/health`.

## Optimistic concurrency and idempotency

- Every employee row has an integer ``version`` (starts at 1; increments on each successful update).
- Updates require ``expected_version``; mismatches raise ``ConcurrencyConflictError`` (no silent overwrite).
- Fabric creates require an ``idempotency_key``; retries with the same key must not create duplicates.
- Notebook poll **timeouts** are ``UNKNOWN`` (not confirmed failure). Reconcile with the original ``job_id`` — do not submit a second create.

### SQLite schema migration

Existing local DBs created before OCC are migrated automatically: ``ALTER TABLE employees ADD COLUMN version INTEGER NOT NULL DEFAULT 1``, plus ``create_idempotency`` table. New DBs include ``version`` from ``CREATE TABLE``.

### Fabric / Delta Lake caveats

Delta Lake does **not** enforce primary-key uniqueness. Concurrent MERGEs with **different** idempotency keys for the same ``employee_id`` can still race. Same-key replays are handled via ``dbo.employee_create_keys``. OCC MERGE reduces lost updates but is not a distributed lock. Lakehouse tables need a ``version`` column (seed/notebook ``ensure_table`` / ``ALTER`` best-effort).

## Known limitations

- Fabric SQL endpoint eventual consistency: after a successful notebook job, the row may briefly be invisible to SQL read.  
- Local and Fabric databases are **not** synced.  
- Interactive browser auth is for local Fabric use; containers should use managed identity.  
- ODBC Driver 18 is required only for Fabric SQL reads.  
- No automatic admin consent or permission changes from the app.
- Concurrent Fabric creates are not fully transactional across jobs (see Delta caveats above).

## Security notes

- Never commit `.env` or tokens.  
- UI never displays access tokens.  
- Notebook parameters are typed; table/schema names are allow-listed in the Spark notebook.  
- SQLite uses parameterized SQL and `BEGIN IMMEDIATE` for write serialization.
