# Customer Calling – Production Deployment Guide

## 1. Create Azure Resources

In Azure Portal:

1. Create a **Resource Group (ARG)**.
2. Create an **Azure Container Registry (ACR)**.
3. Create a **Linux App Service Plan**.
4. Create a **Linux Web App** configured for a custom container.

## 2. Build and Push Docker Image

Build the application image for Linux AMD64:

```bash
docker build --platform linux/amd64 -t customer-calling:v1 .
```

Push the image to ACR:

```bash
az acr login --name <ACR_NAME>

docker tag customer-calling:v1 <ACR_LOGIN_SERVER>/customer-calling:v1

docker push <ACR_LOGIN_SERVER>/customer-calling:v1
```

## 3. Configure App Service

1. Configure App Service to use the image from ACR.
2. Enable **System-assigned Managed Identity**.
3. Grant the managed identity the `AcrPull` role on ACR.
4. Set the container port to `8501`.

## 4. Configure Fabric Access

Share the App Service managed identity's **Principal/Object ID** with the Fabric administrator.

The Fabric administrator must:

- Add the managed identity to the Fabric workspace with the required access (Contributor, if approved).
- Grant SQL Analytics Endpoint read access.
- Grant OneLake Delta table read/write access.

## 5. Configure App Service Environment Variables

Add these six application settings:

| Variable | Value |
|---|---|
| `DATA_BACKEND` | `fabric` |
| `AUTH_MODE` | `default` |
| `FABRIC_WORKSPACE_ID` | Workspace GUID |
| `FABRIC_LAKEHOUSE_ID` | Lakehouse GUID |
| `FABRIC_SQL_SERVER` | SQL Analytics hostname |
| `FABRIC_SQL_DATABASE` | SQL database name |

No tenant ID or client secret is required for system-assigned managed identity.

## 6. Restart and Validate

1. Save App Service settings and restart the application.
2. Open the public HTTPS App Service URL.
3. Verify application health:

```bash
curl https://<APP_NAME>.azurewebsites.net/_stcore/health
```

4. Verify customer records can be fetched.
5. Verify customer updates are saved and reflected in the Delta table.

## 7. Production Endpoint

Application URL:

`https://<APP_NAME>.azurewebsites.net`
