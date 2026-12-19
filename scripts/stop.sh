#!/bin/sh
# Stops a running copy of the service, so that its ports are free. Does nothing if none runs.
# Other programs are never stopped; a port they hold is reported as an error.
set -eu
cd "$(dirname "$0")/../service"
config=${CONFIG_FILE:-config/default.toml}
ports=$(sed -nE 's/^(public|private)_addr *= *".*:([0-9]+)".*/\2/p' "$config")
[ -n "$ports" ] || { echo "No ports found in $config" >&2; exit 1; }

holders() {
  for port in $ports; do lsof -t -nP -iTCP:"$port" -sTCP:LISTEN || true; done | sort -u
}

pids=$(holders)
[ -n "$pids" ] || exit 0
for pid in $pids; do
  name=$(ps -o comm= -p "$pid" || true)
  case $name in
    '' | market-data | */market-data) ;;
    *)
      echo "Port $(echo $ports | sed 's/ / or /') is used by another program: $name (process $pid)." >&2
      echo "Stop it, or change the ports in $config." >&2
      exit 1
      ;;
  esac
done

echo "Stopping the running copy (process $(echo $pids))..."
# A normal stop stores the last prices. The service allows itself 8 s for that.
kill $pids 2>/dev/null || true
waited=0
while [ -n "$(holders)" ] || kill -0 $pids 2>/dev/null; do
  if [ "$waited" -ge 15 ]; then
    echo "It did not stop in 15 s; ending it. Unsaved prices are refilled after the start." >&2
    kill -9 $pids 2>/dev/null || true
    sleep 1
    break
  fi
  sleep 1
  waited=$((waited + 1))
done
