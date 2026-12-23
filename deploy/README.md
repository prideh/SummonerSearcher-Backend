# Production deploy (Hetzner)

One command, from CI or from a laptop:

```bash
DEPLOY_SSH=summoner-prod ./deploy/deploy.sh            # deploy HEAD
DEPLOY_SSH=summoner-prod ./deploy/deploy.sh <commit>   # deploy a specific commit
```

`.github/workflows/deploy.yml` runs exactly this after **CI has passed on a push to `master`**.

## What happens

```mermaid
flowchart TD
  A["git archive of commit (committed files only)"] -->|ssh| B["docker build on server -> IMAGE:sha"]
  B -->|build fails| X1["stop: nothing changed"]
  B --> B2["backend only: validate deploy/compose.prod.yml, install as DEPLOY_ROOT/docker-compose.yml"]
  B2 --> C["candidate = docker compose run SERVICE with IMAGE:sha (same env_file, network, limits; no alias, no ports)"]
  C --> D{"health check passes within BOOT_TIMEOUT?"}
  D -->|no| X2["print candidate logs, remove candidate; live container and :current untouched"]
  D -->|yes| E["remove candidate; tag running image :previous; tag IMAGE:sha :current"]
  E --> F["docker compose up -d --no-deps SERVICE"]
  F --> G{"health check on new live container"}
  G -->|yes| H["done; prune old sha tags; backend only: docker compose up -d --no-deps autoheal"]
  G -->|no| R["retag :previous as :current, recreate, verify"]
```

| File | Runs on | Purpose |
|---|---|---|
| `deploy.sh` | CI / laptop | Ships sources + scripts over SSH, builds on server, installs the compose file (backend), calls `release.sh` |
| `release.sh` | server | Candidate → health check → promote / auto-rollback, retention |
| `healthcheck.sh` | server | The single health check, also for manual use |
| `service.conf` | server | Per-service settings (service name, image name, port, probe paths, timeouts, compose ownership) |
| `compose.prod.yml` | server | **Backend repo only.** Source of truth for `/opt/summoner-searcher/docker-compose.yml` (whole stack) |

`release.sh` and `healthcheck.sh` are identical in the backend and frontend repos.

## Health check

Plain HTTP GET from inside the container to its real port, hard 5 s timeout per probe, 2xx required:

| Service | Probes |
|---|---|
| backend | `:8080/api/health/ready` (HTTP stack up + Postgres `select 1`, no Riot call) |
| frontend | `:80/` and `:80/api/health/ready` (nginx serves the SPA and proxies `/api` to `backend`) |

By hand on the server:

```bash
/opt/summoner-searcher/deploy/backend/healthcheck.sh     # checks the live backend container
/opt/summoner-searcher/deploy/frontend/healthcheck.sh
```

Or from anywhere: `curl -fsS --max-time 5 https://<domain>/api/health/ready`.

## Runtime self-healing (backend)

The deploy health check only runs during a deploy. At runtime:

| Failure | Detection | Recovery |
|---|---|---|
| `OutOfMemoryError` (on Dec 23 it killed the Tomcat Acceptor and left a deaf process) | JVM flag `-XX:+ExitOnOutOfMemoryError` | JVM exits, `restart: unless-stopped` starts a fresh one |
| Process up but not serving (dead Acceptor, exhausted worker pool, deadlock) | Image `HEALTHCHECK`: `GET :8080/api/health/live` every 15 s, 4 misses (start period 240 s) | `autoheal` sidecar restarts containers labelled `autoheal=true` |
| Heap pressure from profile refreshes | `RefreshMemoryGuard` (old-gen after GC + cgroup anon memory) | Background refreshes shed, backfill paused; user cold loads get 503 + `Retry-After` when critical |

`/api/health/live` checks only the request path (no Postgres), so a database outage does not cause a restart loop.
Restarts are graceful: Spring drains in-flight requests for up to 20 s, `stop_grace_period` is 30 s.

`docker inspect --format '{{.State.Health.Status}}' summoner-backend-1` shows the current verdict;
`docker logs summoner-autoheal-1` lists restarts.

## One-time server setup

1. **Compose file** (in `DEPLOY_ROOT`, default `/opt/summoner-searcher`): owned by this repo as
   [`compose.prod.yml`](compose.prod.yml) and installed by every backend deploy. Do not hand-edit the server copy;
   change the repo file. A deploy only recreates `backend` and starts `autoheal`; after changing the Postgres,
   Redis or frontend section, run `docker compose up -d <service>` on the server. Secrets stay in
   `.env.local` (env_file) and the server's interpolation environment. The two app services must reference
   locally built images through a tag variable, with no `build:` key:

   ```yaml
   backend:
     image: summoner-backend:${BACKEND_IMAGE_TAG:-current}
   frontend:
     image: summoner-frontend:${FRONTEND_IMAGE_TAG:-current}
   ```

   `release.sh` refuses to run if this wiring is missing. If the compose file isn't named
   `compose.yml`/`docker-compose.yml` in `DEPLOY_ROOT`, or the project name differs from the
   directory name, set `COMPOSE_FILE` / `COMPOSE_PROJECT_NAME` in a **non-secret**
   `DEPLOY_ROOT/deploy.env`.

2. **Deploy user** with Docker access and write access to `DEPLOY_ROOT/deploy/`, logging in with an
   SSH key used only for deploys.

3. **GitHub** (each repo → Settings → Environments → `production`):
   - secrets: `DEPLOY_HOST`, `DEPLOY_USER`, `DEPLOY_SSH_KEY` (private key), `DEPLOY_KNOWN_HOSTS`
     (`ssh-keyscan -t ed25519 <host>` output, verified), optional `DEPLOY_PORT`
   - variable (optional): `DEPLOY_REMOTE_DIR` if not `/opt/summoner-searcher`

4. **First rollout order:** deploy the backend first (it adds `/api/health/ready`, which the frontend
   check probes through nginx), then the frontend.

## Behaviour to know

- **Brief API gap on promotion.** The candidate is removed before promotion, then the service is
  recreated. Expect the backend API to be unavailable for about one JVM start (the candidate already
  proved the image boots). The frontend gap is under a second.
- **Overlap during the check.** While the candidate is checked, the old and new containers run side by
  side (backend: up to +1536 MB `mem_limit` for up to `BOOT_TIMEOUT_SECONDS`; on the 3.8 GiB box this relies on
  actual RSS staying well below the limits). The candidate runs normal startup
  (Hibernate `ddl-auto=update`, challenger cache warmer) against the production Postgres, Redis and
  Riot API, just as Render's deploys did.
- **Concurrency.** Deploys are serialised per server (`flock` on `DEPLOY_ROOT/.deploy.lock`) and per
  repo (GitHub `concurrency`).
- **Rollback by hand:** `docker tag summoner-backend:previous summoner-backend:current && docker compose up -d --no-deps backend`.
