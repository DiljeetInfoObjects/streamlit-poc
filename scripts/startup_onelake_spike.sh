#!/bin/sh
# Temporary OneLake delta-rs smoke-test wrapper for the onelake-spike image.
# Runs the read-only diagnostic once (bounded), then always starts Streamlit.
set -eu

cd /app

# Bound stalled OneLake/auth calls so Streamlit is not delayed indefinitely.
# Override with SPIKE_TIMEOUT_SECS if needed. Exit 124 = timeout(1).
SPIKE_TIMEOUT_SECS="${SPIKE_TIMEOUT_SECS:-120}"

echo "=== OneLake delta-rs smoke test (read-only) starting (timeout=${SPIKE_TIMEOUT_SECS}s) ==="
set +e
timeout "$SPIKE_TIMEOUT_SECS" python /app/scripts/spike_onelake_delta_read.py
spike_rc=$?
set -e

if [ "$spike_rc" -eq 0 ]; then
  echo "=== OneLake delta-rs smoke test: SUCCESS (exit=${spike_rc}) ==="
elif [ "$spike_rc" -eq 124 ]; then
  echo "=== OneLake delta-rs smoke test: TIMEOUT after ${SPIKE_TIMEOUT_SECS}s (exit=${spike_rc}) ==="
else
  echo "=== OneLake delta-rs smoke test: FAILURE (exit=${spike_rc}) ==="
fi

echo "=== Starting Streamlit on 0.0.0.0:8501 ==="
exec streamlit run app.py --server.address=0.0.0.0 --server.port=8501
