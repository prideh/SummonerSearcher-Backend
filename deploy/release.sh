#!/usr/bin/env bash
# Runs ON THE SERVER. Promotes an already-built image to the live compose service,
# but only after a candidate container built from it has passed the health check.
#
#   release.sh <image-tag>
#
# Guarantees:
#   * The live container keeps running while the candidate boots and is checked.
#   * If the candidate fails, nothing live changes: <repo>:current still points at
#     the previous image and the running container is untouched.
#   * If the promoted container unexpectedly fails its check, <repo>:previous is
#     re-tagged as :current and the service is recreated from it (automatic rollback).
#
# Requirements on the server's compose file for this service (see deploy/README.md):
#   image: <IMAGE_REPO>:${<IMAGE_TAG_VAR>:-current}     (no `build:` key)
#
# This file is identical in the backend and frontend repos; per-service settings
# live in service.conf next to it.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=service.conf
source "$SCRIPT_DIR/service.conf"
# shellcheck source=healthcheck.sh
source "$SCRIPT_DIR/healthcheck.sh"

TAG="${1:?usage: release.sh <image-tag>}"
NEW_IMAGE="$IMAGE_REPO:$TAG"
CANDIDATE="${SERVICE}-candidate"

log() { printf '[release:%s] %s\n' "$SERVICE" "$*"; }
die() { printf '[release:%s] ERROR: %s\n' "$SERVICE" "$*" >&2; exit 1; }

load_deploy_env   # from healthcheck.sh: cd to DEPLOY_ROOT, load non-secret deploy.env

# One deploy at a time per server (backend and frontend share memory and the network).
exec 9>"$DEPLOY_ROOT/.deploy.lock"
flock -w 1800 9 || die "another deploy is still running"

docker image inspect "$NEW_IMAGE" >/dev/null 2>&1 || die "image $NEW_IMAGE does not exist (build it first)"

# Refuse to run against a compose file that is not wired for image promotion, instead of
# silently deploying the wrong thing. (`config --images <svc>` also prints the images of the
# service's depends_on, hence the filter on this service's image repository.)
service_image() {
  docker compose config --images "$SERVICE" | { grep -E "^${IMAGE_REPO}:" || true; }
}
configured_image="$(unset "$IMAGE_TAG_VAR"; service_image)"
[ "$configured_image" = "$IMAGE_REPO:current" ] \
  || die "compose service '$SERVICE' resolves to image '${configured_image:-<none>}', expected '$IMAGE_REPO:current'. Set image: $IMAGE_REPO:\${$IMAGE_TAG_VAR:-current} in the compose file."
candidate_image="$(export "$IMAGE_TAG_VAR=$TAG"; service_image)"
[ "$candidate_image" = "$NEW_IMAGE" ] \
  || die "compose service '$SERVICE' ignores \$$IMAGE_TAG_VAR (resolved to '${candidate_image:-<none>}')."

remove_candidate() { docker rm -f "$CANDIDATE" >/dev/null 2>&1 || true; }
trap remove_candidate EXIT
remove_candidate

# --- 1. Candidate: same compose config (env_file, networks, limits), new image. -----------
# `compose run` without --use-aliases does NOT join the service's network alias, and without
# --service-ports publishes nothing, so the candidate receives no live traffic.
log "starting candidate $CANDIDATE from $NEW_IMAGE"
env "$IMAGE_TAG_VAR=$TAG" docker compose run -d --no-deps --name "$CANDIDATE" "$SERVICE" >/dev/null
[ "$(docker inspect -f '{{.Config.Image}}' "$CANDIDATE")" = "$NEW_IMAGE" ] \
  || die "candidate is not running $NEW_IMAGE"

if ! wait_until_healthy "$CANDIDATE" "$BOOT_TIMEOUT_SECONDS"; then
  log "candidate failed the health check; live release left untouched. Last candidate logs:"
  docker logs --tail 200 "$CANDIDATE" 2>&1 || true
  die "deploy of $NEW_IMAGE aborted"
fi
log "candidate healthy; removing it before promotion"
remove_candidate

# --- 2. Promote: retag and recreate only this service. ----------------------------------
# `previous` = the image the live container is actually running right now (also covers the
# very first cut-over, before any :current tag existed).
if running_id="$(live_container 2>/dev/null)"; then
  docker tag "$(docker inspect -f '{{.Image}}' "$running_id")" "$IMAGE_REPO:previous"
fi
docker tag "$NEW_IMAGE" "$IMAGE_REPO:current"

recreate_live() {
  env -u "$IMAGE_TAG_VAR" docker compose up -d --no-deps "$SERVICE" || return 1
  local id
  id="$(live_container)" || return 1
  wait_until_healthy "$id" "$BOOT_TIMEOUT_SECONDS" && return 0
  docker logs --tail 200 "$id" 2>&1 || true
  return 1
}

log "recreating live service '$SERVICE' on $NEW_IMAGE"
if ! recreate_live; then
  docker image inspect "$IMAGE_REPO:previous" >/dev/null 2>&1 \
    || die "promoted container unhealthy and no previous image to roll back to"
  log "promoted container failed the health check; rolling back to $IMAGE_REPO:previous"
  docker tag "$IMAGE_REPO:previous" "$IMAGE_REPO:current"
  recreate_live || die "ROLLBACK ALSO UNHEALTHY. Investigate immediately."
  die "deploy of $NEW_IMAGE rolled back to previous image"
fi

# --- 3. Retention: keep current, previous and the newest $KEEP_IMAGES sha tags. -----------
# `docker image ls` lists newest first. Retention problems must never fail a good deploy.
mapfile -t old_tags < <(
  docker image ls "$IMAGE_REPO" --format '{{.Tag}}' \
    | { grep -Ev '^(current|previous|<none>)$' || true; } \
    | tail -n +"$((KEEP_IMAGES + 1))"
)
for old_tag in "${old_tags[@]}"; do
  [ "$old_tag" = "$TAG" ] && continue
  docker rmi "$IMAGE_REPO:$old_tag" >/dev/null 2>&1 || log "note: could not remove $IMAGE_REPO:$old_tag"
done
docker image prune -f --filter "label=org.opencontainers.image.title=$IMAGE_REPO" >/dev/null 2>&1 || true

log "deployed $NEW_IMAGE"
