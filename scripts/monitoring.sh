#!/bin/sh
# Starts Prometheus and Grafana next to the local database. The service is not touched; they
# measure whichever copy answers on port 9090. Stop them with: sh scripts/monitoring.sh stop
set -eu
cd "$(dirname "$0")/.."
tools="prometheus grafana blackbox postgres-exporter node-exporter"
if [ "${1:-}" = stop ]; then
  # shellcheck disable=SC2086
  exec docker compose --profile monitoring stop $tools
fi
docker compose up -d --wait postgres
docker compose exec -T postgres psql -q -v ON_ERROR_STOP=1 -U market_admin -d market < db/monitoring-account.sql
# shellcheck disable=SC2086
docker compose --profile monitoring up -d --wait $tools
echo "Dashboard: http://127.0.0.1:3001    Alerts: http://127.0.0.1:9091/alerts"
