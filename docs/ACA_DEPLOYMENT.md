# Azure Container Apps deployment — Fabric Employee POC

This guide covers deploying the existing Streamlit + Microsoft Fabric POC to
**Azure Container Apps** using the pre-created ACR
`acrfabricemployeepoc.azurecr.io`.

It does **not** change application business logic. Local development continues
to use `AUTH_MODE=interactive` (browser sign-in). Containers should use
`AUTH_MODE=default` with a **system-assigned managed identity**.

---

## Prerequisites (already provisioned)

| Resource | Value |
|----------|--------|
| Subscription | WK PoC |
| Resource group | `WK-POC-RG` |
| Azure Container Registry | `acrfabricemployeepoc` |
| ACR login server | `acrfabricemployeepoc.azurecr.io` |
| ACR region | East US |
| ACR SKU | Basic |

You also need:

- A Fabric workspace, Lakehouse, SQL analytics endpoint, and notebook already
  used by the local POC (see `docs/FABRIC_NOTEBOOK_DEPLOYMENT.md`).
- Permission to create a Container App and assign managed identity roles.

---

## Architecture reminder

```
Browser → Azure Container Apps (Streamlit :8501)
            └── EmployeeService → FabricEmployeeRepository
                  ├── fabric_read  (ODBC + Entra SQL token)
                  └── fabric_write (Fabric REST RunNotebook + Entra API token)
```

- Image includes **Microsoft ODBC Driver 18** and **unixODBC**.
- Secrets and Fabric IDs are supplied as Container App **environment / secrets**,
  never baked into the image (`.dockerignore` excludes `.env`).
- Streamlit keeps session state in-process → use **max replicas = 1**.

---

## 1. Build and push the image

Run from the repository root (after `az login`). **Do not** embed `.env` in the build.

```bash
az acr login --name acrfabricemployeepoc

docker build --platform linux/amd64 \
  -t acrfabricemployeepoc.azurecr.io/fabric-employee-poc:v1 \
  .

docker push acrfabricemployeepoc.azurecr.io/fabric-employee-poc:v1
```

Local smoke test (SQLite only, no Fabric):

```bash
docker run --rm -p 8501:8501 \
  -e DATA_BACKEND=local \
  -e AUTH_MODE=default \
  acrfabricemployeepoc.azurecr.io/fabric-employee-poc:v1
```

Open `http://localhost:8501`. Health endpoint: `http://localhost:8501/_stcore/health`.

---

## 2. Create the Container App (Azure Portal)

1. Portal → **Container Apps** → **Create**.
2. Subscription: **WK PoC**; Resource group: **WK-POC-RG**.
3. Region: prefer **East US** (same as ACR).
4. Create or select a Container Apps **Environment**.
5. **Container** tab:
   - Image source: **Azure Container Registry**
   - Registry: `acrfabricemployeepoc`
   - Image: `fabric-employee-poc`
   - Tag: `v1`
6. **Ingress**:
   - Enabled: **Yes**
   - Ingress traffic: **Accepting traffic from anywhere** (external)
   - Target port: **8501**
   - Transport: **HTTP**
7. **CPU and memory** (demo): **0.5 vCPU**, **1.0 Gi** (or 0.25 / 0.5 Gi to reduce cost).
8. **Scale**:
   - Min replicas: **0**
   - Max replicas: **1**
9. Review + create.

### Health / readiness probes

After creation (or during advanced create), configure HTTP probes:

| Setting | Value |
|---------|--------|
| Path | `/_stcore/health` |
| Port | `8501` |
| Liveness period | ~30s |
| Timeout | ~5s |
| Failure threshold | 3 |
| Initial delay (readiness) | **30–60s** (cold start + ODBC) |

The Dockerfile also defines a container `HEALTHCHECK` against the same path;
Container Apps uses **its own** probes for routing.

### System-assigned managed identity

1. Container App → **Identity**.
2. **System assigned** → **On** → Save.
3. Copy the **Object (principal) ID** — needed for ACR pull and Fabric access.

### ACR pull permission

Grant the app identity pull rights on the registry (Portal or CLI):

- Role: **AcrPull**
- Scope: registry `acrfabricemployeepoc`

Without this, the environment cannot pull `fabric-employee-poc:v1` unless you
use ACR admin credentials for a short demo (not recommended long-term).

---

## 3. Environment variables

Set these under Container App → **Containers** → **Environment variables**.
Prefer **Secret** references for anything sensitive.

### Application / Fabric (configuration)

| Name | Secret? | Notes |
|------|---------|--------|
| `DATA_BACKEND` | No | `fabric` for the live POC |
| `AUTH_MODE` | No | `default` (managed identity). Image also defaults this. |
| `AZURE_TENANT_ID` | No* | Entra tenant GUID |
| `FABRIC_WORKSPACE_ID` | No* | Workspace GUID |
| `FABRIC_LAKEHOUSE_ID` | No* | Lakehouse **artifact** GUID (OneLake root). Not the SQL Analytics Endpoint GUID. |
| `FABRIC_SQL_SERVER` | No* | SQL Analytics Endpoint host (`*.datawarehouse.fabric.microsoft.com`) |
| `FABRIC_SQL_DATABASE` | No* | Lakehouse / SQL database name (display name) |
| `FABRIC_SCHEMA` | No | Default `dbo` |
| `FABRIC_EMPLOYEES_TABLE` | No | Default `employees` |
| `FABRIC_NOTEBOOK_ID` | No* | Notebook item GUID |
| `FABRIC_WRITE_MODE` | No | `notebook` (default, production) or experimental `delta_rs`. Do not enable `delta_rs` in production without review. |
| `FABRIC_API_SCOPE` | No | Default `https://api.fabric.microsoft.com/.default` |
| `FABRIC_SQL_SCOPE` | No | Default `https://database.windows.net/.default` |
| `FABRIC_JOB_POLL_INTERVAL_SECONDS` | No | Optional (default `5`) |
| `FABRIC_JOB_POLL_TIMEOUT_SECONDS` | No | Optional (default `300`) |
| `LOG_LEVEL` | No | e.g. `INFO` |

\*Not cryptographic secrets, but treat as **internal** identifiers; avoid
publishing them in public docs or client-side code.

### Secrets / optional auth

| Name | Secret? | Notes |
|------|---------|--------|
| `AZURE_CLIENT_SECRET` | **Yes** | Only if using `AUTH_MODE=client_secret` (prefer MI instead) |
| `AZURE_CLIENT_ID` | No* | **User-assigned** MI client ID only. Leave empty for **system-assigned** MI. |

### Local SQLite in ACA (not recommended)

| Name | Notes |
|------|--------|
| `DATA_BACKEND=local` | Works for UI smoke tests |
| `SQLITE_DB_PATH` | Default `data/employees.db` — **ephemeral** without a volume; lost on restart / scale-to-zero |

---

## 4. Authentication modes

| Mode | Where | Behavior |
|------|--------|----------|
| `interactive` | Local laptop | `InteractiveBrowserCredential` — browser sign-in may open **once** on first load (local only) |
| `default` | ACA / Docker / App Service | `DefaultAzureCredential` with **interactive browser excluded** — Managed Identity (and other non-interactive chain members). No Sign in button. |
| `client_secret` | Optional automation | Service principal + secret (store secret in ACA Secrets) |

### Automatic application authentication (Employee Hub)

With `AUTH_MODE=default`, the Employee Hub **automatically** warms Fabric SQL and
API tokens via Managed Identity / `DefaultAzureCredential` when the page loads.
There is **no** sidebar Sign in / Sign out flow.

**Managed Identity authenticates the application to Fabric, not the human
visitor.** Anyone who can open the application URL can use employee create /
read / update under the **application’s** Fabric permissions.

Before sharing beyond a controlled demo audience, restrict access with
**private network** controls (e.g. VNet / private endpoint / IP restrictions)
and/or **Microsoft Entra authentication on App Service** (Easy Auth). Do not
treat a successful MI connection as end-user login.

Local development still uses `AUTH_MODE=interactive` when browser sign-in is
required; do **not** set `AUTH_MODE=interactive` on Container Apps or App Service.

---

## 5. Managed identity and Fabric permissions

**Important:** Azure RBAC roles (e.g. AcrPull) do **not** automatically grant
Microsoft Fabric workspace, Lakehouse SQL, or notebook execution access.

### Azure checklist

- [ ] System-assigned MI **On**
- [ ] MI has **AcrPull** on `acrfabricemployeepoc`
- [ ] Container App env vars set (`DATA_BACKEND=fabric`, `AUTH_MODE=default`, Fabric IDs)

### Fabric / Entra checklist

- [ ] Fabric admin: **service principals** allowed to call Fabric APIs (tenant setting)
- [ ] In the **Fabric workspace**, add the Container App’s managed identity
      (enterprise application / service principal matching the MI) as
      **Contributor** (or equivalent role that can use the Lakehouse and
      **run notebooks**)
- [ ] Confirm SQL analytics read works for that identity
- [ ] Confirm **RunNotebook** on `FABRIC_NOTEBOOK_ID` succeeds
- [ ] Notebook Parameters cell matches the app contract:
  - OCC via `expected_version`
  - Partial update: optional `name` / `department` / `status`
  - Do **not** require a legacy notebook parameter named `version`
      (Delta table `version` column remains)

Azure portal “Access control (IAM)” on the resource group alone is **not**
sufficient for Fabric item access.

---

## 6. Post-deploy verification

1. Open the Container App **Application URL** (ensure network / Entra access is restricted for demos).
2. Confirm the Employee Hub loads employees automatically (no Sign in click; MI warms app credentials).
3. Optional **Refresh** reloads the directory; filters still apply on Refresh.
4. **Edit** → **Save changes** on a non-critical row (write path + OCC).
5. Confirm conflict behavior still surfaces on stale `expected_version`.
6. Hit `https://<app-fqdn>/_stcore/health` → expect HTTP 200.

---

## 7. Risks and cost notes

| Topic | Guidance |
|-------|----------|
| Replicas | Keep **max = 1**; Streamlit session/edit state is not shared |
| Scale to zero | Saves ACA compute; first request is slower (cold start + token + optional notebook) |
| Notebook duration | UI waits while the job polls; timeout from `FABRIC_JOB_POLL_TIMEOUT_SECONDS` |
| ARM images | Current Dockerfile ODBC install targets **amd64** |
| Cost | ACR Basic + ACA Consumption (idle at min 0) are usually small; **Fabric capacity** is typically the larger ongoing cost |

---

## 8. Local development (unchanged)

```bash
cp .env.example .env   # configure locally; never commit secrets
# DATA_BACKEND=local  → no Entra required
# DATA_BACKEND=fabric + AUTH_MODE=interactive → browser sign-in
streamlit run app.py
```

Do **not** set `AUTH_MODE=interactive` on Container Apps.

---

## Related docs

- `docs/FABRIC_NOTEBOOK_DEPLOYMENT.md` — notebook parameters, OCC, lakehouse tables
- `.env.example` — full variable list
- `Dockerfile` — ODBC 18 + Streamlit bind `0.0.0.0:8501`
