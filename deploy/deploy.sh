#!/usr/bin/env bash
# One-command deploy of THIS repo's service to the production server.
# Used verbatim by .github/workflows/deploy.yml; a human can run the same thing:
#
#   DEPLOY_SSH=summoner-prod ./deploy/deploy.sh            # deploys HEAD
#   DEPLOY_SSH=summoner-prod ./deploy/deploy.sh <commit>   # deploys a specific commit
#
# DEPLOY_SSH         ssh destination (host alias from ~/.ssh/config, or user@host)
# DEPLOY_REMOTE_DIR  directory on the server holding the compose file (default below)
#
# Steps: ship committed sources of <commit> as a tar stream -> docker build ON THE SERVER ->
# [install compose file if COMPOSE_SOURCE is set] -> release.sh (candidate + health check + promote/rollback) ->
# [start sidecars]. Only committed files are shipped, so local uncommitted changes and untracked files (e.g. .env)
# can never reach the server.
# A failed build stops here and changes nothing on the server.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
# shellcheck source=service.conf
source deploy/service.conf

: "${DEPLOY_SSH:?set DEPLOY_SSH to the ssh destination of the production server}"
REMOTE_DIR="${DEPLOY_REMOTE_DIR:-/opt/summoner-searcher}"

SHA="$(git rev-parse --verify "${1:-HEAD}^{commit}")"
TAG="${SHA:0:12}"
q() { printf '%q' "$1"; }
REMOTE_SCRIPTS="$REMOTE_DIR/deploy/$SERVICE"

echo "[deploy:$SERVICE] $SHA -> $DEPLOY_SSH:$REMOTE_DIR"

# 1. Install the deploy scripts of this exact commit on the server (so the health check a
#    human runs by hand is always the one the pipeline used).
ssh "$DEPLOY_SSH" "mkdir -p $(q "$REMOTE_SCRIPTS")"
git archive --format=tar "$SHA" deploy/release.sh deploy/healthcheck.sh deploy/service.conf \
  | ssh "$DEPLOY_SSH" "tar -x -C $(q "$REMOTE_SCRIPTS") --strip-components=1 && chmod +x $(q "$REMOTE_SCRIPTS")/release.sh $(q "$REMOTE_SCRIPTS")/healthcheck.sh"

# 2. Build the image on the server from the committed tree.
git archive --format=tar "$SHA" \
  | ssh "$DEPLOY_SSH" "docker build \
      --label org.opencontainers.image.title=$(q "$IMAGE_REPO") \
      --label org.opencontainers.image.revision=$(q "$SHA") \
      -t $(q "$IMAGE_REPO:$TAG") -"

# 2b. If this repo owns the server's compose file, install it: upload next to the live file, validate it with
#     `docker compose config` (interpolated with the server's own environment), then atomically rename it over the
#     live file. A file that fails validation is removed and the deploy stops before anything changes.
if [ -n "${COMPOSE_SOURCE:-}" ]; then
  COMPOSE_LIVE="$REMOTE_DIR/${COMPOSE_TARGET:?COMPOSE_TARGET must be set with COMPOSE_SOURCE}"
  COMPOSE_NEXT="$COMPOSE_LIVE.next"
  git show "$SHA:$COMPOSE_SOURCE" | ssh "$DEPLOY_SSH" "cat > $(q "$COMPOSE_NEXT")"
  ssh "$DEPLOY_SSH" "cd $(q "$REMOTE_DIR") \
    && { docker compose -f $(q "$COMPOSE_NEXT") config -q || { rm -f $(q "$COMPOSE_NEXT"); exit 1; }; } \
    && mv -f $(q "$COMPOSE_NEXT") $(q "$COMPOSE_LIVE")"
  echo "[deploy:$SERVICE] installed $COMPOSE_SOURCE as $COMPOSE_LIVE"
fi

# 3. Candidate -> health check -> promote (or leave the live release untouched).
ssh "$DEPLOY_SSH" "DEPLOY_ROOT=$(q "$REMOTE_DIR") $(q "$REMOTE_SCRIPTS")/release.sh $(q "$TAG")"

# 4. Sidecars defined by the installed compose file (e.g. autoheal). `up -d` is a no-op when they already run with
#    the current definition; other services (Postgres, Redis, frontend) are never touched here.
if [ -n "${COMPOSE_SOURCE:-}" ] && [ -n "${COMPOSE_SIDECARS:-}" ]; then
  # shellcheck disable=SC2086 # COMPOSE_SIDECARS is a space-separated list of service names
  ssh "$DEPLOY_SSH" "cd $(q "$REMOTE_DIR") && docker compose up -d --no-deps $COMPOSE_SIDECARS"
fi
