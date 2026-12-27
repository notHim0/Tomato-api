# Tomato Backend

High-concurrency single-city food delivery backend (**50,000 orders/day**) built as a single-deployable modular monolith with **Node.js (ESM)**, **Express 5**, **Supabase PostgreSQL (`pg`)**, **Redis (`ioredis` + `bullmq`)**, **Zod**, **Swagger UI**, and **OpenAI-compatible LLM tool calling**.

System design & trade-offs are documented in [architecture.md](./architecture.md).

---

## Live Links

| Environment                  | URL                                               |
| :--------------------------- | :------------------------------------------------ |
| **Base API URL**             | `https://tomato-backend-b0ox.onrender.com`        |
| **Interactive Swagger Docs** | `https://tomato-backend-b0ox.onrender.com/docs`   |
| **Health Check**             | `https://tomato-backend-b0ox.onrender.com/health` |

---

## Quick Setup & Local Run

### Prerequisites

- Node.js `>= 20` (tested on `v23.10.0`)
- Docker (for local Redis 7)
- Supabase PostgreSQL project (or PostgreSQL 13+)

### Steps

```bash
# 1. Install dependencies
npm install

# 2. Configure environment variables
cp .env.example .env
# Edit .env with your Supabase DATABASE_URL (:6543), DIRECT_URL (:5432), JWT_SECRET, and optional LLM_API_KEY

# 3. Start Redis 7 via Docker
docker compose up -d

# 4. Apply database schema (uses DIRECT_URL port 5432 with SSL)
npm run db:migrate

# 5. Start the API server + BullMQ dispatch worker
npm run dev

# 6. Run automated test suite (health, day2, day3, day4, dispatch.race, day5.bonus)
npm test

# 7. Run G2 load simulator against a running server (200 orders, 100 moving riders)
npm run simulate
```

Simulator env overrides: `SIM_BASE_URL`, `SIM_ORDERS` (default `200`), `SIM_RIDERS` (default `100`), `SIM_RESTAURANTS` (default `10`), `SIM_CUSTOMERS` (default `50`), `SIM_TICK_MS` (default `5000`), `SIM_BURST_CONCURRENCY` (default `20`), `SIM_TIMEOUT_MS` (default `180000`).

---

## Environment Variables (`.env.example`)

| Variable                | Default / Example                | Purpose                                                                                                                                     |
| :---------------------- | :------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------ |
| `NODE_ENV`              | `development`                    | Runtime mode (`development` / `test` / `production`)                                                                                        |
| `PORT`                  | `3000`                           | HTTP port bound by Express                                                                                                                  |
| `CORS_ORIGIN`           | `*`                              | Allowed CORS origins (comma-separated or `*`)                                                                                               |
| `LOG_LEVEL`             | `info`                           | Log verbosity                                                                                                                               |
| `DATABASE_URL`          | `postgresql://...:6543/postgres` | Supabase **Transaction Pooler (port `6543`)** for runtime traffic (never uses named prepared statements, session `SET`, or `LISTEN/NOTIFY`) |
| `DIRECT_URL`            | `postgresql://...:5432/postgres` | Supabase **Session Pooler (port `5432`)** used solely by `npm run db:migrate`                                                               |
| `DB_POOL_MAX`           | `10`                             | `pg.Pool` max connections (capped at `<= 10` for Render Free / Supabase Nano)                                                               |
| `REDIS_URL`             | `redis://localhost:6379`         | Redis 7 connection string (GEO, TTL heartbeats, BullMQ, Pub/Sub, rate limiting)                                                             |
| `JWT_SECRET`            | _(min 16 chars)_                 | HMAC secret for signing/verifying actor JWTs                                                                                                |
| `JWT_EXPIRES_IN`        | `24h`                            | JWT expiry duration                                                                                                                         |
| `WEBHOOK_SECRET`        | `whsec_aiopen_r2_test`           | Secret for raw-body HMAC-SHA256 `X-Signature` payment webhook verification                                                                  |
| `ENABLE_EVAL_ROUTES`    | `true`                           | Enables `POST /api/eval/actors` (`404` when `false`)                                                                                        |
| `RIDER_OFFLINE_TTL_SEC` | `60`                             | Seconds before a silent rider heartbeat expires                                                                                             |
| `OFFER_TIMEOUT_MS`      | `30000`                          | Milliseconds before a `PENDING` dispatch offer expires & cascades                                                                           |
| `LLM_API_KEY`           | _(optional)_                     | OpenAI-compatible API key for `POST /api/support/ask` (falls back deterministically when missing/placeholder)                               |
| `LLM_BASE_URL`          | `https://api.openai.com/v1`      | OpenAI-compatible base URL                                                                                                                  |
| `LLM_MODEL`             | `gpt-4o-mini`                    | Model identifier for support tool calling                                                                                                   |

---

## Test Logins & Quick Curl Walkthrough

Use `POST /api/eval/actors` (enabled when `ENABLE_EVAL_ROUTES=true`) to mint fresh `customer`, `restaurant`, and `rider` accounts and JWT tokens:

```bash
# 1. Seed 3 riders (capacity 2), 1 restaurant, and 1 customer near Bangalore centroid
curl -s -X POST http://localhost:3000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 3,
    "restaurants": 1,
    "customers": 1,
    "near": { "lat": 12.9716, "lng": 77.5946 },
    "rider_capacity": 2
  }' | jq

# Export the IDs and tokens returned above:
export CUST_TOKEN="<customer_token>"
export REST_ID="<restaurant_id>"
export REST_TOKEN="<restaurant_token>"
export RIDER_ID="<rider_id>"
export RIDER_TOKEN="<rider_token>"

# 2. Ping rider location into Redis GEO (longitude first internally; lat within ±85.05112878)
curl -s -X POST "http://localhost:3000/api/riders/$RIDER_ID/location" \
  -H "Authorization: Bearer $RIDER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{ "lat": 12.9720, "lng": 77.5950, "speed": 6.0, "heading": 90 }' | jq

# 3. Create an order idempotently
export ORDER_ID=$(curl -s -X POST http://localhost:3000/api/orders \
  -H "Authorization: Bearer $CUST_TOKEN" \
  -H "Idempotency-Key: demo-order-001" \
  -H "Content-Type: application/json" \
  -d "{
    \"restaurant_id\": \"$REST_ID\",
    \"items\": [{ \"name\": \"Masala Dosa\", \"price\": 12.5, \"quantity\": 2 }],
    \"delivery_lat\": 12.9850,
    \"delivery_lng\": 77.6050
  }" | jq -r '.id')

# 4. Sign & send payment.succeeded webhook (transitions PLACED -> ACCEPTED)
BODY="{\"id\":\"evt_demo_001\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"$ORDER_ID\",\"amount\":25}}"
TS=$(date +%s)
SIG=$(node -e "const c=require('crypto'); console.log(c.createHmac('sha256','whsec_aiopen_r2_test').update('${TS}.'+process.argv[1]).digest('hex'))" "$BODY")
curl -s -X POST http://localhost:3000/api/payments/webhook \
  -H "Content-Type: application/json" \
  -H "X-Signature: t=${TS},v1=${SIG}" \
  -d "$BODY" | jq

# 5. Restaurant marks order READY (enqueues async BullMQ dispatch job)
curl -s -X POST "http://localhost:3000/api/orders/$ORDER_ID/status" \
  -H "Authorization: Bearer $REST_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{ "status": "READY" }' | jq

# 6. Check rider offers and accept atomically
export OFFER_ID=$(curl -s "http://localhost:3000/api/riders/$RIDER_ID/offers" \
  -H "Authorization: Bearer $RIDER_TOKEN" | jq -r '.offers[0].offer_id')
curl -s -X POST "http://localhost:3000/api/riders/$RIDER_ID/offers/$OFFER_ID/accept" \
  -H "Authorization: Bearer $RIDER_TOKEN" | jq

# 7. Stream real-time SSE tracking (Bearer header or ?token=<jwt>)
curl -N "http://localhost:3000/api/orders/$ORDER_ID/track?token=$CUST_TOKEN"

# 8. Query grounded AI support & ops delay classifier
curl -s -X POST http://localhost:3000/api/support/ask \
  -H "Authorization: Bearer $CUST_TOKEN" \
  -H "Content-Type: application/json" \
  -d "{ \"order_id\": \"$ORDER_ID\", \"question\": \"Where is my order and why is it late?\" }" | jq

# 9. Check live city surge multiplier
curl -s http://localhost:3000/api/dispatch/surge | jq
```

---

## Feature Status Matrix

| ID          | Feature                                                                                        | Status   | Implementation                                                                     | Tests                         |
| :---------- | :--------------------------------------------------------------------------------------------- | :------- | :--------------------------------------------------------------------------------- | :---------------------------- |
| **M1**      | Auth & RBAC (`customer`, `restaurant`, `rider`, `admin`) + Eval Seeding                        | [x] Done | `src/middleware/auth.js`, `src/modules/eval/`                                      | `tests/day2.test.js`          |
| **M2**      | Idempotent Orders (`Idempotency-Key`, SHA-256, `23505` race recovery) & Strict State Machine   | [x] Done | `src/modules/orders/`                                                              | `tests/day2.test.js`          |
| **M3**      | Rider Locations in Redis GEO (`lng` first) + 60s Heartbeat Offline Detection & Lazy Pruning    | [x] Done | `src/modules/riders/`                                                              | `tests/day3.test.js`          |
| **M4**      | Async BullMQ Dispatch Worker, `SKIP LOCKED`, 30s Timeout Cascade, Deadlock-Free Atomic Accept  | [x] Done | `src/modules/dispatch/`, `src/modules/riders/`                                     | `tests/day3.test.js`          |
| **M5**      | Realtime SSE Order Tracking (Shared `redisSub` Hub, Proxy-Safe Headers, Dynamic Haversine ETA) | [x] Done | `src/modules/tracking/`, `src/utils/geo.js`                                        | `tests/day4.test.js`          |
| **M6**      | Raw-Body HMAC-SHA256 Payment Webhooks (`timingSafeEqual`, Replay Window & Deduplication)       | [x] Done | `src/middleware/rawBody.js`, `src/modules/payments/`                               | `tests/day2.test.js`          |
| **M7**      | Grounded Tool-Calling AI Support + Deterministic Ops Delay Classification + Safe Fallback      | [x] Done | `src/modules/support/`                                                             | `tests/day4.test.js`          |
| **G1**      | Concurrency Race Test Suite (Same-Order, Capacity-Cap, 25-Order Burst, Expiry-vs-Accept)       | [x] Done | `tests/dispatch.race.test.js`                                                      | `tests/dispatch.race.test.js` |
| **G2**      | 200-Order / 100-Moving-Rider Load Simulator with p50/p95 Latency & SSE Verification            | [x] Done | `scripts/simulate.js`                                                              | `npm run simulate`            |
| **Bonus A** | Route-Aware 2-Order Batching (`0.65x` distance discount within `2.5 km`)                       | [x] Done | `src/modules/dispatch/dispatch.service.js`                                         | `tests/day5.bonus.test.js`    |
| **Bonus B** | Surge-Aware Assignment (`GET /api/dispatch/surge`, dynamic BullMQ job priority)                | [x] Done | `src/modules/dispatch/surge.service.js`, `dispatch.routes.js`, `dispatch.queue.js` | `tests/day5.bonus.test.js`    |
| **Bonus C** | Redis Sliding-Window Rate Limiting (`X-RateLimit-*`, `429 RATE_LIMITED`, eval/webhook exempt)  | [x] Done | `src/middleware/rateLimit.js`                                                      | `tests/day5.bonus.test.js`    |

### Rate Limit Exemptions (Evaluator Safety)

- **Strict (`30 req / 60s` per user):** `POST /api/support/ask`
- **High-throughput (`1500 req / 60s` per user/IP):** `POST /api/orders`, `POST /api/riders/:id/location`, `GET /api/riders/:id/offers`
- **Exempt (no limiter):** `/health`, `/docs`, `/api/eval/*`, `/api/payments/webhook`, `/api/dispatch/surge`

---

## AI Usage Log

| Phase                            | Tools Used           | How AI Was Used                                                                                                                                                                                                                                                                                    | Human Verification & Review                                                                                                                                    |
| :------------------------------- | :------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Architecture & Planning          | Gemini + Antigravity | Designed modular monolith layout, PostgreSQL concurrency invariants (`valid_rider_capacity`, partial unique indexes), Redis key schema, and trade-offs documented in `architecture.md`.                                                                                                            | Reviewed state transitions, locking strategy, and Supabase Transaction Pooler (`:6543`) vs Session Pooler (`:5432`) split.                                     |
| Day 1 Scaffolding                | Antigravity          | Generated project folder layout, Zod `env.js`, `pg.Pool` `db.js`, separated `ioredis` clients (`redis`, `redisSub`, `bullConnection`), `schema.sql`, `migrate.js`, middleware, OpenAPI skeleton, and `health.test.js`.                                                                             | Configured `.env`, started Docker Redis, ran `npm run db:migrate` against Supabase, and verified `/health` and `/docs`.                                        |
| Day 2 (`M1`, `M2`, `M6`)         | Antigravity          | Implemented JWT RBAC, `POST /api/eval/actors`, race-safe `Idempotency-Key` orders, strict order state machine, and raw-body HMAC-SHA256 webhooks with replay protection and `day2.test.js`.                                                                                                        | Reviewed SQL queries, error envelope consistency, and `23505` rollback recovery.                                                                               |
| Day 3 (`M3`, `M4`)               | Antigravity          | Implemented pipelined Redis GEO location pings (fixed Redis Web Mercator `±85.05112878` latitude validation discovered during live testing), `GEOSEARCH` offline pruning, BullMQ dispatch worker, timeout cascade, deadlock-free `order -> rider -> offer` accept transaction, and `day3.test.js`. | Tested `/api/riders/:id/location` live against Docker Redis and verified error fix for out-of-range coordinates.                                               |
| Day 4 (`M5`, `M7`)               | Antigravity          | Implemented Haversine ETA helper, shared `redisSub` SSE hub with proxy-safe headers and `?token=` query auth, grounded 4-tool AI support loop with deterministic delay classification and template fallback, and `day4.test.js`.                                                                   | Verified SSE headers, frame format, ETA monotonicity, ownership checks, and mocked tool-calling loop.                                                          |
| Day 5 (`G1`, `G2`, Bonus & Docs) | Antigravity          | Implemented `dispatch.race.test.js`, `scripts/simulate.js`, route-aware 2-order batching, surge-aware assignment (`GET /api/dispatch/surge`), Redis sliding-window rate limiter, `trust proxy`, OpenAPI `v1.0.0`, and this `README.md`.                                                            | Reviewed full `npm test` output (`health`, `day2`, `day3`, `day4`, `dispatch.race`, `day5.bonus`), OpenAPI parsing, and simulator CLI before final deployment. |
