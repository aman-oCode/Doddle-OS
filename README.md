# DoddleOS — First‑Run Guide

## Prerequisites
- **Node.js** >= v20.x (e.g. `nvm use 20` or `fnm use 20`)
- **pnpm** >= v9.12 (install with `npm i -g pnpm`)
- **Docker** + **Docker Compose** (desktop or baked into node)

## Environment Setup
1. Copy the example environment file:
   ```bash
   cp .env.example .env
   ```
2. Edit `.env` and ensure the following keys are set (no defaults provided):
   - `JWT_SECRET` — a strong random string (≥32 chars) used to sign HS256 auth tokens.
   - `VAULT_MASTER_KEY_HEX` — hex master key for encrypted workspace secrets.
   - `GEMINI_API_KEY` — Google Gemini API key for LLM features.
   - `DATABASE_URL`, `REDIS_URL`, `S3_ENDPOINT`, `S3_REGION`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET` are referenced by the containers and worker config; `docker-compose.selfhost.yml` supplies sensible defaults.
3. If you run a **worker** on a separate machine, copy `.env` to `apps/worker/.env` so it has the same S3 and vault credentials.

## First‑Run Commands (run from repo root)

```bash
# 1️⃣  Install workspace dependencies
pnpm install

# 2️⃣  Spin up infra (Postgres, Valkey/Redis, LocalStack/Local S3)
pnpm run db:up

# 3️⃣  Verify infra is healthy and all migrations seeded
pnpm run verify

# 4️⃣  Build all packages
pnpm -r build

# 4️⃣  Start the API server (requires DEV_AUTH=1 for x-dev-user-id)
pnpm --filter @doddle/server start

# 5️⃣  Start the worker (picks up .env or apps/worker/.env)
pnpm --filter @doddle/worker start
```

## Reset Local State (wipes DB + S3 bucket + volumes)

```bash
pnpm run db:down   # stops containers and removes volumes
pnpm run db:up     # re‑creates fresh DB + seeded migrations + S3 bucket
pnpm run verify    # confirm tables + PONG
```

## Key Notes
- The `x-dev-user-id` header **only** works when the server is started with `DEV_AUTH=1 NODE_ENV=development`.
- The worker auto‑reads `apps/worker/.env` if present; otherwise it falls back to the root `.env`.
- The `doddle-artifacts` S3 bucket is created automatically on first `docker compose up` (via the init script) and can be listed with:
  ```bash
  docker compose -f docker-compose.selfhost.yml exec -T minio awslocal s3 ls
  ```
- Run `pnpm db:down && pnpm db:up` to completely wipe and re‑seed everything.
