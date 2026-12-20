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
  B --> C["candidate = docker compose run SERVICE with IMAGE:sha (same env_file, network, limits; no alias, no ports)"]
  C --> D{"health check passes within BOOT_TIMEOUT?"}
  D -->|no| X2["print candidate logs, remove candidate; live container and :current untouched"]
  D -->|yes| E["remove candidate; tag running image :previous; tag IMAGE:sha :current"]
  E --> F["docker compose up -d --no-deps SERVICE"]
  F --> G{"health check on new live container"}
  G -->|yes| H["done; prune old sha tags"]
  G -->|no| R["retag :previous as :current, recreate, verify"]
```

| File | Runs on | Purpose |
|---|---|---|
| `deploy.sh` | CI / laptop | Ships sources + scripts over SSH, builds on server, calls `release.sh` |
| `release.sh` | server | Candidate → health check → promote / auto-rollback, retention |
| `healthcheck.sh` | server | The single health check, also for manual use |
| `service.conf` | server | Per-service settings (service name, image name, port, probe paths, timeouts) |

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

## One-time server setup

1. **Compose file** (in `DEPLOY_ROOT`, default `/opt/summoner-searcher`): the two app services must
   reference locally built images through a tag variable, with no `build:` key:

   ```yaml
   backend:
     image: summoner-backend:${BACKEND_IMAGE_TAG:-current}
     env_file: [ .env ]          # secrets stay on the server
     mem_limit: 896m
   frontend:
     image: summoner-frontend:${FRONTEND_IMAGE_TAG:-current}
     mem_limit: 128m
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
  side (backend: +896 MB for up to `BOOT_TIMEOUT_SECONDS`). The candidate runs normal startup
  (Hibernate `ddl-auto=update`, challenger cache warmer) against the production Postgres, Redis and
  Riot API, just as Render's deploys did.
- **Concurrency.** Deploys are serialised per server (`flock` on `DEPLOY_ROOT/.deploy.lock`) and per
  repo (GitHub `concurrency`).
- **Rollback by hand:** `docker tag summoner-backend:previous summoner-backend:current && docker compose up -d --no-deps backend`.
