# Tomato Backend

High-concurrency single-city food delivery backend (50,000 orders/day) built as a modular monolith with **Node.js (ESM)**, **Express 5**, **Supabase PostgreSQL (`pg`)**, **Redis (`ioredis` + `bullmq`)**, **Zod**, **Swagger UI**, and **OpenAI-compatible LLM support**.

Architecture details live in [Tomato-api/architecture.md](./Tomato-api/architecture.md).

---

## Setup

1. **Install dependencies:**
   ```bash
   npm install
   ```
2. **Create `.env` from `.env.example`:**
   ```bash
   cp .env.example .env
   ```
   Fill in your Supabase `DATABASE_URL` (Transaction Pooler, port `6543`), `DIRECT_URL` (Session Pooler, port `5432`), `JWT_SECRET`, and (for M7) `LLM_API_KEY`.
3. **Start Redis 7 locally via Docker:**
   ```bash
   docker compose up -d
   ```
4. **Apply the PostgreSQL schema to Supabase:**
   ```bash
   npm run db:migrate
   ```
5. **Run the server (development watch mode):**
   ```bash
   npm run dev
   ```
6. **Verify endpoints & baseline tests:**
   - Health: `GET http://localhost:3000/health`
   - Swagger UI: `GET http://localhost:3000/docs`
   - Tests: `npm test`

---

## .env.example

See [`.env.example`](./.env.example) for all environment variables:

| Variable | Purpose |
| :--- | :--- |
| `PORT` | HTTP server port (default `3000`) |
| `DATABASE_URL` | Supabase **Transaction Pooler (port `6543`)** for runtime traffic |
| `DIRECT_URL` | Supabase **Session Pooler (port `5432`)** for `src/db/migrate.js` only |
| `REDIS_URL` | Redis connection string (`redis://localhost:6379` for Docker dev) |
| `JWT_SECRET` | Secret for signing/verifying actor JWTs (min 16 chars) |
| `WEBHOOK_SECRET` | HMAC-SHA256 payment webhook secret (`whsec_aiopen_r2_test`) |
| `ENABLE_EVAL_ROUTES` | Gate for `POST /api/eval/actors` (`true` / `false`) |
| `LLM_API_KEY` | API key for OpenAI-compatible provider (M7) |
| `LLM_BASE_URL` | Base URL for OpenAI-compatible provider |
| `LLM_MODEL` | Model identifier for grounded support endpoint |

---

## Test Logins

Actor seeding is exposed via `POST /api/eval/actors` when `ENABLE_EVAL_ROUTES=true`:

```bash
curl -X POST http://localhost:3000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 3, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```

*(Implemented in vertical slice following scaffolding; static seeded login accounts can be documented here once added.)*

---

## Feature Status

| Slice | Scope | Status |
| :--- | :--- | :--- |
| Scaffold | Folder structure, config (`env`, `db`, `redis`), `schema.sql`, `migrate.js`, middleware, OpenAPI skeleton, `/health`, `/docs`, smoke tests | Done |
| M1 | `POST /api/orders` (idempotency), `GET /api/orders/:id`, `POST /api/orders/:id/status` (state machine) | TODO |
| M2 | `POST /api/payments/webhook` (raw-body HMAC-SHA256, replay dedupe, `PLACED -> ACCEPTED`) | TODO |
| M3 | `POST /api/riders/:id/location` (Redis GEO + 60s heartbeat TTL) | TODO |
| M4 | BullMQ dispatch worker, `GEOSEARCH` + heartbeat filter, 30s delayed offer expiry cascade | TODO |
| M5 | `GET /api/riders/:id/offers` & atomic `POST /api/riders/:id/offers/:offerId/accept` | TODO |
| M6 | `GET /api/orders/:id/track` SSE stream via Redis Pub/Sub + Haversine ETA | TODO |
| M7 | `POST /api/support/ask` grounded LLM tool calls + ops delay classification | TODO |
| G1 | `tests/dispatch.race.test.js` concurrency race tests | Stubbed |
| G2 | `scripts/simulate.js` (200 orders & 100 moving riders simulator) | Stubbed |

---

## AI Usage Log

| Date | Assistant / Tool | Task | Notes |
| :--- | :--- | :--- | :--- |
| 2026-12-26 | Antigravity | Project scaffolding | Generated folder layout, config layer, PostgreSQL schema, migration script, middleware, OpenAPI skeleton, module stubs, and baseline smoke test. |
