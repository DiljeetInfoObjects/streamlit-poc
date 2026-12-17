# Customer Calling image.
# SQL reads use ODBC Driver 18. Called updates use deltalake 1.7.0.
#
# Build (linux/amd64 for Azure App Service):
#   docker build --platform linux/amd64 -t customer-calling:local .

FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    STREAMLIT_SERVER_ADDRESS=0.0.0.0 \
    STREAMLIT_SERVER_PORT=8501 \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false \
    AUTH_MODE=default \
    DATA_BACKEND=fabric

WORKDIR /app

# System deps + Microsoft ODBC Driver 18
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
        gnupg \
        apt-transport-https \
        ca-certificates \
        unixodbc \
        unixodbc-dev \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
        | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
        > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY config ./config
COPY customer_app.py .
COPY services/app_session.py services/auth.py services/logging_config.py services/timed_result.py services/fabric_read.py services/fabric_delta_write.py services/customer_service.py services/customer_models.py services/customer_query.py services/customer_errors.py services/customer_directory_ui.py ./services/
COPY services/repositories/__init__.py services/repositories/errors.py services/repositories/factory.py services/repositories/fabric_customer_repository.py services/repositories/sqlite_customer_repository.py ./services/repositories/

EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=5s --start-period=40s --retries=3 \
    CMD curl -f http://127.0.0.1:8501/_stcore/health || exit 1

CMD ["streamlit", "run", "customer_app.py", "--server.address=0.0.0.0", "--server.port=8501"]
