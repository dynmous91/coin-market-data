#!/bin/sh
# Runs the service as its production container on this machine, and returns to the previous
# version if the new one does not become ready.
#
#   sh scripts/deploy.sh                         build this folder and run it
#   IMAGE=ghcr.io/owner/name:v1 sh scripts/deploy.sh   run an image that was already built
#   sh scripts/deploy.sh rollback                return to the version before
set -eu
cd "$(dirname "$0")/.."
kept=market-data:previous

# The old image must not run `migrate`: it does not know newer migrations. They only ever add, so
# the old version still works with the new schema.
restore() {
  IMAGE=$kept docker compose --profile app up -d --wait --no-deps --no-build service
}

if [ "${1:-}" = rollback ]; then
  docker image inspect "$kept" >/dev/null 2>&1 || { echo "There is no previous version." >&2; exit 1; }
  restore
  echo "The previous version is running."
  exit 0
fi

if [ -n "${IMAGE:-}" ]; then
  docker image inspect "$IMAGE" >/dev/null 2>&1 || docker pull "$IMAGE"
else
  docker compose --profile app build service
fi
# Before anything stops, so that a failed migration leaves the running version alone.
docker compose up -d --wait postgres
docker compose --profile app run --rm --no-deps migrate

running=$(docker compose --profile app ps -q service)
if [ -n "$running" ]; then
  docker tag "$(docker inspect -f '{{.Image}}' "$running")" "$kept"
else
  # A copy from scripts/dev.sh uses the same ports. Nothing is lost: it stores its prices first.
  sh scripts/stop.sh
fi

if docker compose --profile app up -d --wait --no-build service; then
  echo "Running: http://127.0.0.1:8080    Status: http://127.0.0.1:9090/ops/status"
  exit 0
fi
echo "The new version did not become ready. Its last lines:" >&2
docker compose --profile app logs --tail 20 service >&2
if [ -n "$running" ]; then
  restore && echo "The previous version is running again." >&2
else
  docker compose --profile app stop service
  echo "There was no container to return to. Start the service with: sh scripts/dev.sh" >&2
fi
exit 1
