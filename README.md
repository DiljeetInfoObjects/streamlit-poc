# Customer Calling

Streamlit directory for marking customers contacted. Search, filters, and paging stay on the server. Only the `called` column is written.

```
customer_app.py
└── CustomerService
    └── Customer repository
        ├── SQLite          DATA_BACKEND=local
        └── Fabric
              ├── SQL Analytics (ODBC)   reads
              └── delta-rs OneLake MERGE writes (`called` only)
```

Fabric does not fall back to SQLite.

## Local run

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
streamlit run customer_app.py
```

With `DATA_BACKEND=local` (the default), the app uses `data/customers.db` and does not call Azure. `AUTH_MODE` defaults to `interactive`.

## Azure App Service

The step-by-step deployment is in [Customer Calling – Production Deployment Guide](docs/PRODUCTION_DEPLOYMENT.md).

The container already sets `DATA_BACKEND=fabric` and `AUTH_MODE=default`. Set these application settings. Do not set a client secret for managed identity.

| Name | Example |
|---|---|
| `DATA_BACKEND` | `fabric` |
| `AUTH_MODE` | `default` |
| `FABRIC_WORKSPACE_ID` | Lakehouse workspace GUID |
| `FABRIC_LAKEHOUSE_ID` | Lakehouse item GUID (OneLake path, not the SQL endpoint GUID) |
| `FABRIC_SQL_SERVER` | `<host>.datawarehouse.fabric.microsoft.com` |
| `FABRIC_SQL_DATABASE` | Lakehouse SQL database name |

System-assigned managed identity needs nothing else. For a user-assigned identity, also set `AZURE_CLIENT_ID` to that identity's client id. Leave `AZURE_CLIENT_SECRET` unset. `AUTH_MODE=default` ignores a client secret so it cannot override the identity.

SQL reads take a token for `https://database.windows.net/.default`. OneLake writes take a separate token for `https://storage.azure.com/.default`.

## Optional settings

Every value below can be overridden with an environment variable. Unset values use the default.

| Variable | Default | Used for |
|---|---|---|
| `SQLITE_DB_PATH` | `data/customers.db` | Local SQLite file |
| `AZURE_TENANT_ID` | empty | Interactive browser login and `AUTH_MODE=client_secret` only |
| `AZURE_CLIENT_ID` | empty | User-assigned managed identity when `AUTH_MODE=default`; public client id when `AUTH_MODE=interactive` |
| `AZURE_CLIENT_SECRET` | empty | `AUTH_MODE=client_secret` only |
| `FABRIC_SQL_SCOPE` | `https://database.windows.net/.default` | SQL Analytics token |
| `ONELAKE_STORAGE_SCOPE` | `https://storage.azure.com/.default` | OneLake token |
| `FABRIC_SCHEMA` | `dbo` | SQL name and OneLake table path |
| `FABRIC_CUSTOMERS_TABLE` | `customers_poc` | SQL name and OneLake table path |
| `FABRIC_SQL_ODBC_POOLING` | `true` | ODBC connection pooling |
| `FABRIC_SQL_LOGIN_TIMEOUT_SECONDS` | `30` | ODBC login timeout |
| `FABRIC_SQL_CONNECTION_TIMEOUT_SECONDS` | `30` | ODBC connection timeout |
| `FABRIC_SQL_WARMUP_ENABLED` | `false` | One `SELECT 1` after auth, once per process |
| `LOG_LEVEL` | `INFO` | Application log level |
| `STREAMLIT_SERVER_PORT` | `8501` | Port Streamlit reads from the environment |
| `STREAMLIT_SERVER_ADDRESS` | `0.0.0.0` | Bind address Streamlit reads from the environment |
| `CUSTOMER_PAGE_CACHE_TTL_SECONDS` | `60` | Cached customer page lifetime |

`AUTH_MODE=client_secret` needs `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET`. `AUTH_MODE=interactive` needs `AZURE_TENANT_ID`.

## Tests

```bash
python -m pytest
```

## Container

```bash
docker build --platform linux/amd64 -t customer-calling:local .
```

The image listens on port 8501 and exposes `/_stcore/health`. It does not copy `.env`.
