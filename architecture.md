# Tomato Backend — System Architecture

Tomato is a single-city food delivery backend designed to handle **50,000 orders/day**, high-frequency rider GPS pings (every 5 seconds), concurrent order dispatch with strict single-assignment and capacity invariants, real-time customer tracking with live ETA updates, HMAC-signed payment webhooks, and grounded AI support.

---

## 1. High-Level System Architecture

The system is structured as a **single deployable modular monolith** (Node.js + Express 5) backed by **PostgreSQL** (transactional system of record) and **Redis** (geospatial index, async job queue, and Pub/Sub fanout). HTTP API handlers never run dispatch matching inline; all dispatch and timeout work is offloaded to an asynchronous BullMQ worker.

```mermaid
flowchart TB
    subgraph Clients
        Cust[Customer Client]
        Rest[Restaurant Client]
        Rider[Rider Client]
        Pay[Payment Provider]
        Eval[Automated Eval Harness]
    end

    subgraph App["Tomato Backend (Single Deployable — Modular Monolith)"]
        MW["Middleware Layer<br/>JWT RBAC · Zod Validation · Consistent Errors · Raw-Body Capture"]
        OrderAPI["Orders Module<br/>Idempotency · State Machine"]
        PayAPI["Payments Module<br/>HMAC-SHA256 · Replay Protection"]
        RiderAPI["Riders Module<br/>Location Pings · Offer Fetch/Accept"]
        TrackGW["Tracking Gateway<br/>SSE Stream · Haversine ETA"]
        SupportAPI["AI Support Module<br/>Tool-Calling LLM · Delay Classifier"]
        EvalAPI["Eval Module<br/>Env-Flagged Actor Seeding"]
        Worker["Async Dispatch Worker<br/>BullMQ Consumer · Timeout Cascade"]
    end

    subgraph Data["Data & Messaging Layer"]
        PG[("PostgreSQL 16<br/>ACID Orders · Offers · Locks · Events")]
        RedisGeo[("Redis GEO + TTLs<br/>Live Rider Coords · 60s Heartbeats")]
        RedisQueue[("Redis (BullMQ)<br/>dispatch-queue · 30s Delayed Expiry")]
        RedisPubSub(("Redis Pub/Sub<br/>order:track:{orderId}"))
    end

    LLM[External LLM API]

    Cust --> MW
    Rest --> MW
    Rider --> MW
    Pay --> MW
    Eval --> MW

    MW --> OrderAPI
    MW --> PayAPI
    MW --> RiderAPI
    MW --> TrackGW
    MW --> SupportAPI
    MW --> EvalAPI

    OrderAPI --> PG
    OrderAPI -- "Enqueue on READY" --> RedisQueue
    OrderAPI -- "Status Event" --> RedisPubSub

    PayAPI --> PG
    PayAPI -- "Status Event" --> RedisPubSub

    RiderAPI -- "GEOADD + SET EX 60" --> RedisGeo
    RiderAPI -- "Atomic Accept TX" --> PG
    RiderAPI -- "Location + ETA Event" --> RedisPubSub

    RedisQueue --> Worker
    Worker -- "GEOSEARCH + Heartbeat Check" --> RedisGeo
    Worker -- "Create/Expire Offer" --> PG
    Worker -- "Schedule 30s Timeout" --> RedisQueue

    RedisPubSub --> TrackGW
    TrackGW -- "SSE Events" --> Cust

    SupportAPI -- "Read-Only Tool Calls" --> PG
    SupportAPI -- "Live Rider Position" --> RedisGeo
    SupportAPI <--> LLM
```

---

## 2. Order State Machine & Payment Gating

Orders follow a strict directed state machine enforced in both application logic and database constraints. An order cannot enter `ACCEPTED` until a verified `payment.succeeded` webhook has been processed.

```mermaid
stateDiagram-v2
    [*] --> PLACED : POST /api/orders\n(Idempotency-Key)
    PLACED --> ACCEPTED : Verified payment.succeeded webhook\n(POST /api/payments/webhook)
    ACCEPTED --> READY : Restaurant marks READY\n(Enqueues BullMQ dispatch job)
    READY --> PICKED_UP : Assigned rider picks up order
    PICKED_UP --> DELIVERED : Rider completes delivery\n(Decrements active_order_count)

    PLACED --> CANCELLED : Customer / Restaurant / Admin cancels
    ACCEPTED --> CANCELLED : Cancellation allowed pre-pickup
    READY --> CANCELLED : Cancels pending offers & releases rider capacity

    DELIVERED --> [*]
    CANCELLED --> [*]
```

**Illegal Transitions Rejected (`409 Conflict` / `422 Unprocessable Entity`):**
* Skipping states (e.g., `PLACED` directly to `READY` or `DELIVERED`).
* Accepting an order whose `payment_status` is not `PAID`.
* Cancelling an order once it has reached `PICKED_UP` or `DELIVERED`.
* Mutating any terminal state (`DELIVERED`, `CANCELLED`).

---

## 3. Async Dispatch & Concurrency Flow

When a restaurant sets an order to `READY`, the HTTP request commits the status update, enqueues a dispatch job, and returns immediately. The worker searches nearby online riders, creates an expiring offer, and schedules a 30-second delayed timeout check.

```mermaid
sequenceDiagram
    participant R as Restaurant
    participant API as Order/Rider API
    participant Q as BullMQ (Redis)
    participant W as Dispatch Worker
    participant Geo as Redis GEO/TTL
    participant PG as PostgreSQL
    participant D as Rider

    R->>API: POST /api/orders/:id/status (READY)
    API->>PG: UPDATE orders SET status='READY', ready_at=NOW()
    API->>Q: Enqueue dispatch(orderId, excludedRiders=[])
    API-->>R: 200 OK

    Q->>W: Consume dispatch(orderId)
    W->>Geo: GEOSEARCH riders:geo (radius 3km -> 6km -> 12km)
    W->>Geo: MGET rider:heartbeat:{id} (filter offline >60s)
    W->>PG: Filter capacity (active_order_count < capacity) & no prior offer
    W->>PG: INSERT dispatch_offers (status='PENDING', expires_at=NOW()+30s)
    W->>Q: Enqueue expire-offer(offerId, orderId) [delay: 30,000ms]

    alt Rider Accepts Within 30s
        D->>API: POST /api/riders/:id/offers/:offerId/accept
        API->>PG: BEGIN TX (SELECT order & rider FOR UPDATE)
        API->>PG: Verify offer PENDING, expires_at > NOW(), rider_id IS NULL, active_order_count < capacity
        API->>PG: Mark offer ACCEPTED, set orders.rider_id, active_order_count + 1
        API->>PG: COMMIT
        API-->>D: 200 OK (Assigned)
    else 30s Timeout Fires Before Accept
        Q->>W: Consume expire-offer(offerId)
        W->>PG: UPDATE dispatch_offers SET status='EXPIRED' WHERE id=$1 AND status='PENDING'
        W->>Q: Re-enqueue dispatch(orderId, excludedRiders=[...prev, riderId])
    end
```

---

## 4. Data Model

### 4.1 PostgreSQL Schema (System of Record)

| Table | Purpose | Key Columns & Constraints |
| :--- | :--- | :--- |
| **`users`** | Stores `customer`, `restaurant`, `rider`, and `admin` actors. | `id (PK)`, `role (CHECK)`, `capacity`, `active_order_count`, `CHECK (active_order_count >= 0 AND active_order_count <= capacity)` |
| **`restaurants`** | Stores fixed pickup coordinates for restaurants. | `id (PK, FK -> users.id)`, `lat`, `lng` |
| **`orders`** | Core order record, status, payment state, and lifecycle timestamps. | `id (PK)`, `customer_id`, `restaurant_id`, `rider_id`, `status (CHECK)`, `payment_status (CHECK)`, `total`, `delivery_lat`, `delivery_lng`, `accepted_at`, `ready_at`, `picked_up_at`, `delivered_at`, `cancelled_at` |
| **`idempotency_keys`** | Guarantees safe retries on `POST /api/orders`. | Composite PK `(key, user_id)`, `request_hash` (SHA-256), `status_code`, `response_body (JSONB)` |
| **`dispatch_offers`** | Tracks every 30-second rider offer and outcome. | `id (PK)`, `order_id`, `rider_id`, `status (PENDING/ACCEPTED/EXPIRED/DECLINED/CANCELLED)`, `expires_at`. **Partial Unique Indexes:** `(order_id) WHERE status = 'ACCEPTED'` and `(order_id, rider_id) WHERE status = 'PENDING'` |
| **`processed_webhooks`** | Deduplicates payment webhook deliveries by provider event ID. | `event_id (PK)`, `event_type`, `processed_at` |
| **`order_events`** | Immutable audit trail of state changes for debugging and grounded AI support. | `id (BIGSERIAL PK)`, `order_id`, `from_status`, `to_status`, `actor_id`, `metadata (JSONB)`, `created_at` |

### 4.2 Redis Key Schema (Volatile / Ephemeral State)

| Key / Channel Pattern | Data Type | TTL | Purpose |
| :--- | :--- | :--- | :--- |
| `riders:geo` | Sorted Set (GEO) | None (pruned lazily / periodically) | Stores latest `(lng, lat)` for riders via `GEOADD` and supports nearest-neighbor radius queries via `GEOSEARCH`. |
| `rider:heartbeat:{riderId}` | String (JSON: `{lat, lng, ts}`) | **60 seconds** | Presence marker refreshed on every 5-second ping. If missing, the rider is considered offline and excluded from dispatch. |
| `order:track:{orderId}` | Pub/Sub Channel | Ephemeral | Broadcasts live `{status, rider_location, eta_seconds, updated_at}` payloads to active SSE connections. |
| `bull:dispatch:*` | Streams / Sorted Sets | Managed by BullMQ | Holds immediate dispatch jobs and 30-second delayed offer-expiration timers. |

---

## 5. Key Engineering Guarantees (Walkthrough Deep Dive)

### 5.1 How Double Assignment & Capacity Overruns Are Prevented
Concurrency protection uses **defense-in-depth** across both the transaction layer and database constraints:
1. **Row-Level Locking (`SELECT ... FOR UPDATE`):** Inside `POST /api/riders/:id/offers/:offerId/accept`, the transaction locks the target `orders` row and the `users` (rider) row in a consistent order (`order` then `rider`) to prevent deadlocks.
2. **Atomic Conditional Checks:** Inside the transaction, the handler verifies `order.rider_id IS NULL`, `offer.status = 'PENDING'`, `offer.expires_at > NOW()`, and `rider.active_order_count < rider.capacity`.
3. **Database Hard Constraints:** Even if two concurrent workers bypassed application checks, PostgreSQL enforces:
   * `idx_one_accepted_offer_per_order`: Partial unique index ensuring at most **one** `ACCEPTED` offer can ever exist for an `order_id`.
   * `valid_rider_capacity`: `CHECK (active_order_count >= 0 AND active_order_count <= capacity)` rejecting any transaction that would overload a rider.

### 5.2 What Happens When a Rider Accepts After the 30-Second Timeout
Offer validity is governed by the **database clock (`expires_at > NOW()`)**, not solely by whether the BullMQ expiry job has executed yet:
* If a rider calls `/accept` at `t = 30.2s`—even before the background worker flips the row from `PENDING` to `EXPIRED`—the transaction sees `expires_at <= NOW()`, updates the offer to `EXPIRED`, rolls back/rejects assignment, and returns `409 Conflict` (`OFFER_EXPIRED`).
* Conversely, if the timeout worker runs at `t = 30.0s` while a valid acceptance committed at `t = 29.9s`, the worker's conditional update (`WHERE id = $1 AND status = 'PENDING'`) affects `0` rows and becomes a safe no-op without re-dispatching the order.

### 5.3 How Rider Location Writes Scale
* **Current Scale (One City, 50k orders/day):** Assuming 500–1,000 active riders pinging every 5 seconds equals **100–200 writes/second**. Each ping executes a single pipelined Redis round-trip (`GEOADD riders:geo lng lat riderId` + `SET rider:heartbeat:{riderId} payload EX 60`) in `O(log N)` RAM time—well below a single Redis instance's ~100,000 ops/sec ceiling. PostgreSQL is never written to on location pings.
* **Realtime Fanout:** Only pings from riders currently assigned to active orders trigger a lightweight `PUBLISH` to `order:track:{orderId}` (cached via a small Redis set `rider:active_orders:{riderId}`), avoiding unnecessary Pub/Sub noise from idle riders.
* **Scaling Further (10x–100x):** Partition `riders:geo` across Redis Cluster shards keyed by coarse H3/geohash cells (querying the target cell plus its 8 neighbors to avoid boundary misses), apply a minimum movement threshold (~10m) before publishing SSE updates, and sample pings asynchronously into cold storage only if historical route replay is required.

### 5.4 Payment Webhook Verification & Replay Safety
* **Raw Body Capture:** Express captures the unparsed `Buffer` (`req.rawBody`) specifically for `/api/payments/webhook` before JSON parsing so HMAC verification computes against the exact signed bytes.
* **Signature & Freshness Check:** Parses `X-Signature: t=<unix>,v1=<hex>`, rejects timestamps older than ±300 seconds, computes `HMAC-SHA256(WEBHOOK_SECRET, "<t>.<rawBody>")`, and compares signatures using `crypto.timingSafeEqual` to prevent timing attacks.
* **Idempotent Processing:** Inserts `event.id` into `processed_webhooks` inside the same database transaction that sets `payment_status = 'PAID'` and transitions `PLACED -> ACCEPTED`. Replayed webhooks hit the primary-key conflict and return `200 OK` without mutating state twice.

### 5.5 Grounded AI Support (`POST /api/support/ask`)
* **Zero Hallucinated Statuses:** The support endpoint never lets the LLM guess an order's state. It exposes strict read-only tools (`get_order_details`, `get_order_timeline`, `get_live_rider_eta`) that query PostgreSQL and Redis directly, scoped to the authenticated customer's ownership (or admin role).
* **Delay Classification for Ops:** Compares actual stage durations from `order_events` against thresholds (e.g., `PAYMENT_PENDING`, `RESTAURANT_PREP_DELAY`, `DISPATCH_NO_RIDER_AVAILABLE`, `RIDER_PICKUP_DELAY`, `TRANSIT_DELAY`, `ON_TIME`) and returns both a customer-facing grounded answer and a structured `delay_reason` enum for operations.

---

## 6. Architectural Trade-offs

| Decision | Choice Made | Alternative Considered | Rationale & Trade-off |
| :--- | :--- | :--- | :--- |
| **Deployment Topology** | Single deployable modular monolith (API + BullMQ worker in one codebase) | Separate microservices per domain | Minimizes operational overhead and network latency for single-city scale (50k/day) while keeping module boundaries clean enough to extract the dispatch worker into a standalone process later by changing only the entrypoint. |
| **Location Store** | Redis `GEOADD`/`GEOSEARCH` + 60s TTL keys | PostGIS in PostgreSQL | Keeps 5-second high-churn GPS writes entirely off disk and out of Postgres VACUUM/WAL pressure. Trade-off: Redis GEO members lack per-member TTLs, requiring a companion heartbeat key and periodic pruning of stale members. |
| **Async Queue** | BullMQ on Redis | Apache Kafka / RabbitMQ | Gives first-class **delayed jobs** (critical for 30-second offer timeouts) while reusing the same Redis instance. Trade-off: less suited than Kafka for multi-consumer event replay across large analytics teams. |
| **Concurrency Control** | PostgreSQL `SELECT ... FOR UPDATE` + DB constraints | Distributed Redis lock (Redlock) | Keeps locking strictly co-located with the transactional source of truth—no lock-expiry split-brain between Redis and Postgres. Trade-off: slightly higher DB contention at extreme throughput, mitigated by short, indexed transactions. |
| **Live Tracking Protocol** | Server-Sent Events (`GET /api/orders/:id/track`) | WebSockets | Order tracking is strictly unidirectional (server -> customer). SSE works over standard HTTP/HTTPS proxies, supports automatic browser reconnection, and is simpler to test and scale than stateful WebSocket handshakes. |
| **ETA Calculation** | Haversine distance with city-average speed factor (e.g., 22 km/h + road-winding multiplier `1.3x`) | External Routing API (Google Directions / OSRM) | Zero external API latency, zero per-ping billing, and deterministic behavior under 300-order simulator bursts. Trade-off: does not reflect live street-level traffic jams; pluggable behind an `EtaService` interface. |
| **Validation & Errors** | Zod schemas + single error middleware | Ad-hoc manual checks | Guarantees one consistent JSON error envelope (`{ error: { code, message, details } }`) across all routes and OpenAPI alignment. |

---

## 7. API Contract Reference

| Method & Path | Role / Auth | Purpose |
| :--- | :--- | :--- |
| `POST /api/orders` | `customer` (`Idempotency-Key` header) | Create order idempotently in `PLACED` state; returns `{ id, status, total, ... }`. |
| `GET /api/orders/:id` | `customer` (owner), `restaurant` (owner), `rider` (assigned), `admin` | Fetch current order state including `id`, `status`, and `total`. |
| `POST /api/orders/:id/status` | `restaurant`, `rider`, `customer`, `admin` | Execute validated state transitions; triggers dispatch queue on `READY`. |
| `GET /api/orders/:id/track` | `customer` (owner), `admin` | SSE stream pushing live status, rider coordinates, and dynamic ETA. |
| `POST /api/riders/:id/location` | `rider` (self) | Ingest 5-second GPS ping into Redis GEO + refresh 60s heartbeat TTL. |
| `GET /api/riders/:id/offers` | `rider` (self), `admin` | Returns active pending offers `{ offers: [{ offer_id, order_id }] }`. |
| `POST /api/riders/:id/offers/:offerId/accept` | `rider` (self) | Atomically claim offer if unexpired and within rider capacity. |
| `POST /api/payments/webhook` | `X-Signature` HMAC-SHA256 | Verify signature, deduplicate event, mark order paid and `ACCEPTED`. |
| `POST /api/support/ask` | `customer`, `admin` | Grounded AI support answering status/delay questions via DB tool calls + ops delay classification. |
| `POST /api/eval/actors` | Env-flagged (`ENABLE_EVAL_ROUTES=true`) | Seed riders, restaurants, and customers near coordinates and return JWTs. |
| `GET /docs` | Public | Interactive OpenAPI 3.0 documentation. |
