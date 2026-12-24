#!/bin/sh
set -e

export VSTUDY_SESSION_IN_DB="${VSTUDY_SESSION_IN_DB:-true}"
export VSTUDY_GATEWAY_URL="${VSTUDY_GATEWAY_URL:-http://127.0.0.1:8787}"
export WINGMAN_SYNC_URL="${WINGMAN_SYNC_URL:-http://127.0.0.1:${PORT:-8080}/api/v1/vstudy/sync}"
export WINGMAN_API_KEY="${WINGMAN_API_KEY:-${GLOBAL_API_KEY}}"
export HOST="127.0.0.1"

# Start VStudy Python Gateway in background with auto-restart and captured logs
(
  cd /app/vstudy
  export PORT="8787"
  while true; do
    echo "[$(date -u)] Starting VStudy Gateway on 127.0.0.1:8787..." >> /tmp/vstudy.log
    python -m uvicorn vstudy_gateway.server:app --host 127.0.0.1 --port 8787 --log-level info --no-access-log >> /tmp/vstudy.log 2>&1 || true
    echo "[$(date -u)] VStudy Gateway exited; restarting in 3s..." >> /tmp/vstudy.log
    sleep 3
  done
) &

# Start WingMan Go server in foreground (serves Render PORT)
cd /app/api
exec ./server
