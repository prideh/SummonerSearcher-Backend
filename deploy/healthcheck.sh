#!/usr/bin/env bash
# Health check for this service, against the container's real HTTP port.
#
# By hand, on the server (checks the live container of this service):
#   /opt/summoner-searcher/deploy/backend/healthcheck.sh
# Or against a specific container:
#   /opt/summoner-searcher/deploy/backend/healthcheck.sh <container-name>
#
# Each probe is a plain HTTP GET from inside the container to 127.0.0.1:$HEALTH_PORT, with a
# hard per-request timeout, and must answer 2xx. No external dependency (Riot) is involved.
#
# release.sh sources this file for its functions. This file is identical in the backend and
# frontend repos; per-service settings live in service.conf.
set -euo pipefail

HC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=service.conf
source "$HC_DIR/service.conf"

# Server layout: $DEPLOY_ROOT holds the compose file and an optional, NON-secret deploy.env
# (e.g. COMPOSE_FILE / COMPOSE_PROJECT_NAME). Application secrets stay in the env_file the
# compose file already references and are never read here.
DEPLOY_ROOT="${DEPLOY_ROOT:-$(cd "$HC_DIR/../.." && pwd)}"

load_deploy_env() {
  cd "$DEPLOY_ROOT"
  if [ -f "$DEPLOY_ROOT/deploy.env" ]; then
    set -a
    # shellcheck disable=SC1091
    source "$DEPLOY_ROOT/deploy.env"
    set +a
  fi
}

live_container() {
  local id
  id="$(docker compose ps -q "$SERVICE")"
  [ -n "$id" ] || { echo "no running container for compose service '$SERVICE'" >&2; return 1; }
  printf '%s\n' "$id"
}

# One pass over all probe paths. Returns non-zero on the first failing probe.
check_once() {
  local container="$1" path
  for path in $HEALTH_PATHS; do
    # busybox wget (present in both alpine-based images) exits non-zero on connect errors,
    # timeouts and HTTP status >= 400. `timeout` is the hard upper bound around docker exec.
    if ! timeout "$((PROBE_TIMEOUT_SECONDS + 3))" \
        docker exec "$container" wget -q -O /dev/null -T "$PROBE_TIMEOUT_SECONDS" \
        "http://127.0.0.1:${HEALTH_PORT}${path}" 2>/dev/null; then
      echo "  probe failed: GET :${HEALTH_PORT}${path} in ${container}" >&2
      return 1
    fi
  done
}

# Polls until all probes pass, the container dies, or the deadline passes.
wait_until_healthy() {
  local container="$1" deadline=$((SECONDS + $2)) running
  while :; do
    running="$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null || echo false)"
    if [ "$running" != "true" ]; then
      echo "  container ${container} is not running" >&2
      return 1
    fi
    if check_once "$container" 2>/dev/null; then
      echo "  ${container}: healthy"
      return 0
    fi
    if [ "$SECONDS" -ge "$deadline" ]; then
      check_once "$container" || true   # print which probe failed
      return 1
    fi
    sleep 3
  done
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  load_deploy_env
  target="${1:-$(live_container)}"
  if check_once "$target"; then
    echo "OK: ${SERVICE} healthy (${HEALTH_PATHS} on :${HEALTH_PORT})"
  else
    echo "FAIL: ${SERVICE} unhealthy" >&2
    exit 1
  fi
fi
