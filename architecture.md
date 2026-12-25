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

## 2. Order State Machine & Payment
