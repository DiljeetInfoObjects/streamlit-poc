#!/bin/sh
# TEMPORARY fail-closed OneLake diagnostic wrapper for the delta-rs-exp image.
# Runs FabricDeltaWriteService.validate_tables() (read-only) before Streamlit.
# On failure/timeout: exit non-zero and do NOT start Streamlit.
# Do not use for production traffic. Revert Dockerfile.delta-rs-exp CMD after use.
set -eu

cd /app

# Bound stalled OneLake/auth calls. Override with VALIDATE_TIMEOUT_SECS if needed.
# Exit 124 = timeout(1).
VALIDATE_TIMEOUT_SECS="${VALIDATE_TIMEOUT_SECS:-120}"

echo "=== Temporary OneLake validate_tables (read-only, fail-closed) ==="
echo "Timeout=${VALIDATE_TIMEOUT_SECS}s. Streamlit starts only on success."
echo "No create/update/merge/delete/notebook operations will run."

if ! command -v timeout >/dev/null 2>&1; then
  echo "=== validate_tables: ERROR — timeout command unavailable; Streamlit NOT started ==="
  exit 1
fi

set +e
timeout "$VALIDATE_TIMEOUT_SECS" python /app/scripts/validate_onelake_delta.py
validate_rc=$?
set -e

if [ "$validate_rc" -eq 0 ]; then
  echo "=== validate_tables: SUCCESS — starting Streamlit on 0.0.0.0:8501 ==="
  exec streamlit run app.py --server.address=0.0.0.0 --server.port=8501
fi

if [ "$validate_rc" -eq 124 ]; then
  echo "=== validate_tables: TIMEOUT after ${VALIDATE_TIMEOUT_SECS}s — Streamlit NOT started ==="
  exit 124
fi

echo "=== validate_tables: FAILURE (exit=${validate_rc}) — Streamlit NOT started ==="
exit "$validate_rc"
