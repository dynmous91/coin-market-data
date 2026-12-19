#!/bin/sh
# Starts the local database and runs the service against the real exchanges. Replaces a copy that
# is already running, after the new one is built, so that recording pauses only briefly.
set -eu
cd "$(dirname "$0")/.."
[ -f .env ] || cp .env.example .env
docker compose up -d --wait
set -a
. ./.env
set +a
cd service
cargo build --release
./target/release/market-data migrate
sh ../scripts/stop.sh
exec ./target/release/market-data serve
