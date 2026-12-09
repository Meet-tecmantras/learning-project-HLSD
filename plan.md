# ShopSphere — Development Plan

A multi-vendor e-commerce platform built to **learn and demo 21 system-design concepts hands-on**.
Every concept gets: a real use in the product, a **"broken" demo** (the problem), a **"fixed" demo** (the solution), edge cases, metrics to watch in Grafana, a README section with code links, and slides.

> Status: planning only. No code written yet.

---

## 1. Goals and ground rules

1. **Every concept is visible.** Each one has a one-command demo (`make demo-<topic>`) that first shows the failure, then flips the pattern on and shows the fix.
2. **Patterns can be toggled at runtime.** A "Patterns Lab" page in the admin portal turns each pattern on or off (flags stored in Redis), so you can compare live during a presentation.
3. **We write the core patterns ourselves first.** Circuit breaker, retry/backoff, idempotency, locks and outbox are small hand-written modules in a shared library, so the logic is easy to read. The README then names the production libraries (tenacity, pybreaker, Debezium, etc.).
4. **Code markers drive the docs.** Every key code block is tagged, e.g. `# [PATTERN:IDEMPOTENCY] store response for key`. A script (`scripts/gen_concept_index.py`) reads the tags and writes the README's "where is this in the code" tables, with file and line links that are always up to date.
5. **Everything runs locally** with Docker Compose. Compose profiles (`core`, `obs`, `kafka`, `dr`, `chaos`) let you start only what the current demo needs, which saves laptop RAM.

---

## 1.1 Implementation tiers

Not every part of every topic is worth building on a laptop. Each topic has one tier:

| Tier | Meaning |
|---|---|
| 🟢 **DEMO** | Fully built, with a "broken → fixed" live demo and edge-case demos |
| 🟡 **DEMO-LITE** | A small, focused part is built and demoed; the rest is explained in docs and slides |
| ⚪ **THEORY** | Explained in docs and slides only (diagram + code sketch), not built |

| # | Topic | Tier | What gets built | Theory only |
|---|---|---|---|---|
| 1 | Microservices | 🟢 DEMO | Sync baseline → async events, graceful degradation | — |
| 2 | CAP theorem | 🟡 DEMO-LITE | DB made unreachable: catalog serves cache (AP), inventory refuses (CP). One region only | PACELC, sync vs async replication, merging carts edited in two regions |
| 3 | Eventual consistency | 🟢 DEMO | Read-model lag, read-your-own-writes, rebuild by Kafka replay | — |
| 4 | Service discovery | 🟡 DEMO-LITE | Consul registry + consul-template NGINX upstreams; scale up / kill an instance | Client-side discovery libraries, flapping, Consul outage, Kubernetes DNS |
| 5 | Redis Pub/Sub | 🟢 DEMO | Live order status over SSE, lost-message demo, Redis Streams comparison | — |
| 6 | Kafka | 🟢 DEMO | Keyed partitions, consumer groups, lag, replay (single broker) | 3-broker cluster, `acks` settings and data loss on broker crash |
| 7 | Transactional outbox | 🟢 DEMO | Dual-write crash demo, outbox + polling relay | Debezium CDC |
| 8 | Idempotency | 🟢 DEMO | `Idempotency-Key` middleware, consumer dedup, duplicate webhooks | — |
| 9 | Dead letter queue | 🟢 DEMO | Retry topics, DLQ, admin DLQ explorer with replay | — |
| 10 | Saga | 🟢 DEMO | Orchestrated checkout saga, compensations, saga inspector | Choreography sagas |
| 11 | Distributed locking | 🟢 DEMO | Flash-sale oversell → Redis lock → fencing token → atomic SQL | Redlock and its critics |
| 12 | Caching | 🟢 DEMO | HTTP, NGINX, Next.js, L1 and Redis layers; stampede, penetration, avalanche, stale price | CDN, write-behind, Bloom filters |
| 13 | Load balancing | 🟢 DEMO | NGINX algorithms, failing and slow instances, no POST retries | — |
| 14 | Horizontal/vertical scaling | 🟡 DEMO-LITE | `--scale catalog=5` vs higher CPU limits, k6 before/after | Autoscaling, read replicas, PgBouncer |
| 15 | Retry + backoff | 🟢 DEMO | Retry storm vs exponential backoff with jitter | — |
| 16 | Circuit breaker | 🟢 DEMO | Hanging gateway → breaker opens → fallback → half-open | Breaker state shared across instances |
| 17 | Bulkhead | 🟢 DEMO | Shared pool exhausted vs isolated pools | — |
| 18 | Security and bot detection | 🟡 DEMO-LITE | JWT/RBAC, IDOR demo, rate limits, login lockout, simple bot score, CAPTCHA test key, webhook HMAC | Device fingerprinting, credential-stuffing detection, ML bot detection, WAF |
| 19 | Observability | 🟢 DEMO | Logs, metrics, traces across HTTP and Kafka, uptime board, SLO panel | Error-budget burn-rate alerting |
| 20 | Prometheus & Grafana | 🟢 DEMO | Exporters, provisioned dashboards, Alertmanager rules | — |
| 21 | Multi-region & DR | 🟡 DEMO-LITE | Postgres primary + replica: kill primary, promote, measure RTO/RPO; backup + restore drill | A full second region, Kafka MirrorMaker, global load balancer, split brain, failback |

**Totals:** 16 topics are 🟢 DEMO and 5 are 🟡 DEMO-LITE, so all 21 get at least a small live demo. The "Theory only" column lists the sub-topics covered only in docs and slides; each one still gets a slide.

**Effect on resources:** no second region, no MirrorMaker, no global NGINX, one Kafka broker. About **8 GB of RAM** (around 5–6 GB for Docker) is enough, down from 16 GB.

---

## 2. Tech stack

| Layer | Choice | Why |
|---|---|---|
| Frontend | Next.js 15 (App Router) + TypeScript + Tailwind + shadcn/ui + TanStack Query | One app with three portals in route groups |
| Backend | Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2 (async), Alembic | Async; works well with Kafka and Redis clients |
| Databases | PostgreSQL 16 (one DB per service) | Database-per-service rule; streaming replication for DR |
| Cache / Pub-Sub / Locks / Rate limits | Redis 7 (+ Redis Streams for comparison) | One tool, many patterns |
| Event streaming | Apache Kafka (KRaft, no Zookeeper) via `aiokafka`; Kafka UI | Durable events, consumer groups, replay |
| Load balancer / edge | NGINX (+ `nginx-prometheus-exporter`) | LB, rate limiting, proxy cache, TLS |
| Service discovery | HashiCorp Consul + consul-template | Health-checked registry; regenerates NGINX upstreams |
| Metrics | Prometheus + Alertmanager + exporters (postgres, redis, kafka, nginx, cAdvisor, blackbox) | |
| Dashboards | Grafana (dashboards and datasources provisioned as code) | |
| Logs | Loki + Promtail, structured JSON logs | |
| Traces | OpenTelemetry SDK → Grafana Tempo (or Jaeger) | Follow one checkout across services and Kafka |
| Fault injection | Toxiproxy + a chaos middleware in each service | Latency, timeouts, network partitions |
| Load testing | k6 | Load balancing, scaling, flash-sale and bot demos |
| Testing | pytest + testcontainers, Playwright (E2E) | |
| Object storage / backups | MinIO (S3-compatible) | Product images and DR backups |

---

## 3. Architecture

```mermaid
flowchart LR
  U[User / Vendor / Admin browser] --> NA[NGINX<br/>LB + rate limit + cache]
  NA --> FE[Next.js]
  NA --> AUTH & CAT[Catalog x3] & CART & ORD[Order x2] & INV & PAY & SHIP & NOTIF & ANA
  ORD -- outbox --> K[(Kafka)]
  K --> INV & PAY & SHIP & NOTIF & ANA
  CAT & CART & INV --> R[(Redis)]
  PAY --> PGW[Mock Payment Gateway<br/>chaos-capable]
  SHIP --> CGW[Mock Courier API]
  subgraph Obs
    P[Prometheus] --> G[Grafana]
    L[Loki] --> G
    T[Tempo] --> G
  end
  C[Consul] -. registry .- NA
  ORD --> PGP[(Postgres primary)] -. streaming replication .-> PGR[(Postgres replica<br/>DR demo)]
```

### 3.1 Services (each is its own FastAPI app with its own Postgres database)

| Service | Owns | Key concepts shown here |
|---|---|---|
| `auth-service` | users, roles (user/vendor/admin), refresh tokens, login attempts | JWT and RBAC, brute-force lockout, bot detection |
| `catalog-service` | products, categories, vendor listings, prices | Caching (all types), AP side of CAP, NGINX scaling |
| `inventory-service` | stock, reservations | Distributed locking, CP side of CAP, saga participant |
| `cart-service` | carts (in Redis) | Redis as primary store, cart-hold limits against bots |
| `order-service` | orders, **outbox**, saga state | Saga orchestrator, transactional outbox, idempotency |
| `payment-service` | payments, refunds, webhook log | Circuit breaker, retry with backoff, idempotency, webhook HMAC |
| `shipping-service` | shipments | Saga participant, DLQ |
| `notification-service` | notifications | Redis Pub/Sub → SSE live updates, Kafka consumer |
| `analytics-service` | read models (vendor sales, admin KPIs) | Eventual consistency, Kafka replay to rebuild read models |
| `mock-payment-gateway` | — | Configurable latency, error rate, duplicate webhooks |
| `mock-courier` | — | Slow or failing third-party dependency |

Workers: `outbox-relay` (one per service that has an outbox), `dlq-manager` (inspects and replays failed messages), `scheduler` (coupon expiry and reservation timeout jobs, single-runner via a distributed lock).

Shared Python library `libs/shopsphere_common/`:
```
resilience/   retry.py  circuit_breaker.py  bulkhead.py  timeout.py
messaging/    kafka_producer.py  kafka_consumer.py  outbox.py  dlq.py  redis_pubsub.py
idempotency/  middleware.py  store.py  consumer_dedup.py
locking/      redis_lock.py  fencing.py
caching/      cache_aside.py  singleflight.py  local_lru.py
discovery/    consul_client.py
security/     jwt.py  rbac.py  rate_limit.py  bot_score.py  hmac_verify.py
observability/ logging.py  metrics.py  tracing.py  correlation.py
chaos/        middleware.py  flags.py
```

### 3.2 Kafka topics

`orders.events`, `inventory.events`, `payments.events`, `shipping.events`, `catalog.events` (price/stock changes → cache invalidation and search), plus retry topics `<topic>.retry.5s`, `<topic>.retry.1m` and `<topic>.dlq`.
Messages are keyed by `order_id` or `product_id`, so all events for one entity stay in order. Every message carries `event_id`, `event_type`, `version`, `occurred_at`, and `traceparent` / `correlation_id` headers.

### 3.3 Checkout flow (the backbone most demos use)

```
POST /orders  (Idempotency-Key)
 └─ order-service: INSERT order(PENDING) + INSERT outbox(OrderCreated)  ← one DB transaction
     └─ outbox-relay → Kafka orders.events
         └─ Saga orchestrator:
             1. inventory.reserve      (Redis lock / atomic SQL)   ↺ compensate: release
             2. payment.authorize      (circuit breaker + retry)   ↺ compensate: void/refund
             3. shipping.create                                    ↺ compensate: cancel shipment
             4. order → CONFIRMED  → notification (Redis Pub/Sub → SSE to browser)
                                   → analytics read model (eventually consistent)
```

---

## 4. The three portals (one Next.js app)

Route groups: `app/(shop)`, `app/(vendor)/vendor`, `app/(admin)/admin`. Next.js middleware checks the role in the JWT.

### User portal (`/`)
- Home, category and search pages (cached; ISR for product pages)
- Product page: price, stock badge, live price-drop alert via SSE
- Cart (Redis), cart-hold timer during flash sales
- Checkout: generates an `Idempotency-Key`; the Pay button is safe to double-click
- Order tracking with a live status timeline (PENDING → RESERVED → PAID → SHIPPED) over SSE
- Flash-sale page (distributed locking and bot-protection demo)
- Login and signup with step-up CAPTCHA when the bot score is high

### Vendor portal (`/vendor`)
- Onboarding (KYC is mocked)
- Product CRUD with image upload to MinIO; price change → `catalog.events` → cache invalidation
- Inventory management: bulk stock update (shows lock contention)
- Orders to fulfil: accept, mark shipped
- Sales dashboard from the analytics read model, with a "data as of 3s ago" label (eventual consistency)
- Ownership check on every resource (the IDOR demo: vendor A tries to edit vendor B's product)

### Admin portal (`/admin`)
- **Service health board**: up/down, uptime %, p95 latency per service (Prometheus API plus Consul health)
- **Embedded Grafana** dashboards
- **Patterns Lab**: toggle each pattern on/off and trigger scenarios (kill instance, inject latency, make the DB unreachable, start a bot attack)
- **Saga inspector**: step timeline per order, including compensations
- **DLQ explorer**: browse failed messages with error metadata; replay one or all; discard
- **Circuit breaker panel**: live state per dependency (closed / open / half-open)
- **Kafka view**: consumer lag per group and partition
- **Security events**: blocked IPs, rate-limit hits, bot scores, failed logins
- **DR panel**: which database is primary, replication lag, "Run DR drill" button, last measured RTO/RPO
- User and vendor management (RBAC)

---

## 5. Concept-by-concept implementation plan

Format per concept: **where it lives** → **broken demo** → **fix** → **edge cases (each has a demo)** → **what to watch**. Each heading shows its tier (section 1.1). Lines marked **Theory only** are covered in docs and slides, not built.

### Phase 1 — Architecture fundamentals

#### 1. Microservices architecture — 🟢 DEMO
- **Where:** the 9 services above, each with its own database. No cross-database joins.
- **Broken demo:** a "distributed monolith" branch where order calls catalog → inventory → payment synchronously in a chain. Kill inventory and the whole checkout and order history go down.
- **Fix:** async events for side effects, API composition for the order-details page, and graceful degradation (the order page renders with "stock info unavailable").
- **Edge cases:** cascading failure; chatty calls (N+1 across the network) → batch endpoints; schema change breaking consumers → versioned event schemas (`version` field, additive changes only).
- **Watch:** Tempo trace showing synchronous fan-out vs async.

#### 2. CAP theorem — 🟡 DEMO-LITE
- **Where:** Inventory and payment choose **CP**; catalog, reviews and cart choose **AP**.
- **Demo (one region):** Toxiproxy sits between the services and Postgres. Cutting it simulates a network partition.
  - Catalog keeps serving from its Redis cache (stale but available) and shows a "prices may be outdated" banner.
  - Inventory reservation **refuses** with 503 "cannot guarantee stock" instead of overselling.
- **Theory only:** PACELC (the latency vs consistency trade-off even without a partition); sync vs async replication; merging a cart edited in two regions (union of items, max quantity); stale reads from a lagging replica (linked to the DR demo in topic 21).
- **Watch:** error rate split by service, cache hit ratio during the partition.

#### 3. Eventual consistency — 🟢 DEMO
- **Where:** order → analytics read model, vendor sales dashboard, search index, notifications.
- **Broken demo:** the user places an order, opens "My orders" (served from the read model) and the order isn't there.
- **Fix:** read-your-own-writes. The user's own recent orders are read from the order-service primary for 10s (session version token). The UI shows "processing" states.
- **Edge cases:** out-of-order events (`OrderShipped` arrives before `OrderPaid`) → per-entity version numbers, ignore older versions; duplicate events → dedup table; a read model that is wrong because of a bug → **rebuild by replaying Kafka from offset 0**.
- **Watch:** "event age at consumption" histogram, consumer lag.

#### 4. Service discovery — 🟡 DEMO-LITE
- **Where:** each service registers itself in Consul on startup with an HTTP health check. consul-template rewrites NGINX upstreams. Service-to-service calls use Consul DNS (`payment.service.consul`).
- **Broken demo:** hard-coded IPs. Scale payment to 3 instances and the new ones get no traffic; kill one and calls keep failing.
- **Fix:** registry plus health checks; NGINX upstreams regenerate automatically (server-side discovery).
- **Edge cases demoed:** stale registration after a crash (the health check deregisters it); graceful shutdown deregisters before stopping.
- **Theory only:** client-side discovery libraries (the client picks an instance itself); flapping instances and check thresholds; Consul down → last-known-good list; Kubernetes DNS as the alternative.
- **Watch:** Consul UI, `consul_health_service_status`.

### Phase 2 — Events and messaging

#### 5. Pub/Sub with Redis — 🟢 DEMO
- **Where:** live order status and price-drop alerts (notification-service → Redis channel → SSE to the browser); cross-instance L1 cache invalidation broadcast.
- **Broken demo:** Redis Pub/Sub is fire-and-forget. Disconnect the subscriber, publish 5 messages, reconnect: all 5 are lost.
- **Fix and comparison:** use Pub/Sub only where loss is fine (live UI pings; the client re-fetches on reconnect). Use **Redis Streams** with consumer groups, or Kafka, where it isn't. Side-by-side demo.
- **Edge cases:** slow subscriber hits Redis output-buffer limits and gets disconnected; fan-out to many SSE clients across many API instances; reconnect gap (SSE `Last-Event-ID` and re-fetch).

#### 6. Kafka — 🟢 DEMO
- **Where:** all domain events (section 3.2). One broker locally.
- **Demos:** partitions keyed by `order_id` keep ordering; consumer groups (inventory and analytics each get every event); scaling consumers up to the partition count; **replay** to rebuild a read model.
- **Edge cases:** more consumers than partitions → idle consumers; rebalance mid-processing → duplicates (commit after processing, idempotent consumers); wrong key → ordering broken (demo); consumer lag during a spike; retention expired → can't replay (snapshot + replay strategy).
- **Theory only:** 3-broker cluster and replication factor; producer `acks=all` + idempotent producer vs `acks=1` and data loss when a broker crashes.
- **Watch:** kafka-exporter consumer lag; throughput per topic.

#### 7. Transactional outbox — 🟢 DEMO
- **Where:** order, inventory and payment services; table `outbox(id, aggregate_id, type, payload, created_at, published_at)`.
- **Broken demo (dual write):** save the order, then publish to Kafka. A chaos flag crashes the process between the two calls. The order exists, but no event was ever sent, so the order is stuck in PENDING forever.
- **Fix:** write the order and the outbox row in one transaction. `outbox-relay` polls with `SELECT … FOR UPDATE SKIP LOCKED`, publishes, then marks the row published.
- **Edge cases:** relay crashes after publishing but before marking → duplicate publish → consumers must be idempotent; multiple relay instances → SKIP LOCKED, or a leader elected via a distributed lock; ordering per aggregate; outbox table growth → cleanup job; Kafka down → outbox backs up and drains later (no data lost).
- **Theory only:** Debezium change-data-capture (reads the DB log instead of polling).
- **Watch:** `outbox_pending_rows`, `outbox_publish_latency_seconds`.

#### 8. Idempotency — 🟢 DEMO
- **Where:** `POST /orders`, `POST /payments`, payment webhooks, and every Kafka consumer.
- **Broken demo:** double-click Pay, or the client retries after a timeout → two orders and two charges.
- **Fix:** `Idempotency-Key` middleware. It stores `(key, user, request_hash, status, response)` in Postgres/Redis; the first request locks the key; repeats get the stored response. Consumers keep a `processed_events(event_id)` table and insert into it in the same transaction as their work.
- **Edge cases:** same key with a different body → 422; concurrent requests with the same key → 409 "in progress"; the server crashed mid-request → in-progress record with a lease timeout; key expiry (24h); the payment provider sends a webhook twice; unique DB constraints as the last line of defence.

#### 9. Dead letter queue (DLQ) — 🟢 DEMO
- **Where:** every Kafka consumer, via the shared `dlq.py`. Retry topics are tiered: 5s → 1m → DLQ.
- **Broken demo:** a malformed `ShipmentCreated` event (poison message) makes the consumer crash-loop and blocks the whole partition, so every later shipment is stuck.
- **Fix:** classify errors as transient (retry with backoff via retry topics) or permanent (send straight to the DLQ with headers: original topic, partition, offset, error, stack trace, attempt count). The admin DLQ explorer replays messages after a fix.
- **Edge cases:** replay storm (rate-limit replays); replayed message is a duplicate (idempotent consumer); a schema bug sends everything to the DLQ → alert on DLQ rate, not just size; DLQ retention.
- **Watch:** `dlq_messages_total` by topic and reason; alert when it rises.

### Phase 3 — Distributed transactions

#### 10. Saga pattern — 🟢 DEMO
- **Where:** checkout, orchestrated by order-service; the state machine is persisted in `saga_instances` and `saga_steps`.
- **Broken demo:** payment fails after inventory was reserved; without a saga the stock stays reserved forever.
- **Fix:** compensation steps (release stock, void payment). The saga inspector in admin shows each step.
- **Edge cases (each has a chaos trigger):**
  - payment succeeded but the response was lost (timeout) → query payment status by idempotency key before compensating
  - a compensation itself fails → retry, then DLQ, then a manual-intervention queue in admin
  - a step hangs → saga timeout; a scheduler job expires the reservation after N minutes
  - the user cancels mid-saga → semantic lock (`PENDING` state) and a cancel request that the saga handles
  - the orchestrator crashes mid-saga → resumes from persisted state on restart
  - pivot step (after shipping is created, the saga only goes forward)
- **Theory only:** choreography sagas (each service reacts to the previous event, no central coordinator), compared with orchestration.

#### 11. Distributed locking — 🟢 DEMO
- **Where:** flash sale (last units of a product), the single-runner scheduler, the outbox-relay leader.
- **Broken demo:** k6 fires 500 concurrent buyers at 10 units. A naive read-then-write sells 30+ units (overselling).
- **Fixes, compared side by side:**
  1. Redis lock: `SET key token NX PX 3000`, released by a Lua compare-and-delete
  2. **Fencing tokens**: a monotonically increasing token, and the DB rejects writes carrying an older token
  3. Atomic SQL `UPDATE stock SET qty = qty-1 WHERE sku=? AND qty>0` (often the best answer, and worth saying so)
- **Edge cases:** the lock holder pauses (simulated GC/sleep) past the TTL → two holders → fencing token saves it; the holder crashes → TTL frees the lock; a long job → lock-renewal watchdog; releasing someone else's lock (why the token check matters).
- **Theory only:** Redis failover losing a lock; Redlock and its critics.
- **Watch:** lock wait time, contention count, oversell counter (must be 0).

### Phase 4 — Performance and scale

#### 12. Caching and its types — 🟢 DEMO
| Layer | Implementation | Demo |
|---|---|---|
| Browser / HTTP | `Cache-Control`, `ETag` → 304 | DevTools shows 304 responses |
| Edge / reverse proxy | NGINX `proxy_cache` for GET /products | `X-Cache-Status: HIT` header |
| Framework | Next.js ISR + `revalidateTag` on a price-change event | Page rebuilt after a vendor edit |
| In-process (L1) | LRU with a short TTL in catalog-service | Hot-key demo |
| Distributed (L2) | Redis | Cache-aside, read-through, write-through |
| Database | Postgres buffer cache, materialized views | |

- **Edge cases, each with a demo:**
  - **stampede** (a hot key expires under k6 load and the DB spikes) → single-flight lock plus probabilistic early refresh
  - **penetration** (requests for IDs that don't exist) → negative caching
  - **avalanche** (many keys expire at once) → TTL jitter
  - **stale price** after a vendor edit → event-driven invalidation over Kafka and Pub/Sub
  - **hot key** → L1 cache
  - never trust cached stock at checkout
- **Theory only:** CDN caching; write-behind (and its data loss when Redis dies); Bloom filters against penetration.
- **Watch:** cache hit ratio per layer, DB QPS with the cache on vs off.

#### 13. Load balancing (NGINX) — 🟢 DEMO
- **Where:** NGINX in front of catalog (x3), order (x2) and the frontend.
- **Demos:** switch the algorithm (round-robin, `least_conn`, `ip_hash`, weighted) and watch the per-instance request split in Grafana; make one instance slow → `least_conn` routes around it.
- **Edge cases:** an instance dies mid-traffic → passive health checks (`max_fails`, `fail_timeout`) plus `proxy_next_upstream`, **but never retry non-idempotent POSTs** (shown); sticky sessions vs stateless JWT; WebSocket/SSE upgrade headers and long-lived connections; rolling deploy with connection draining; client IP lost behind the proxy → `X-Forwarded-For` and `real_ip`.

#### 14. Horizontal vs vertical scaling — 🟡 DEMO-LITE
- **Demo:** k6 ramps to 500 RPS. Then `docker compose up --scale catalog=5` (horizontal) vs raising the CPU/memory limits (vertical); compare p95 latency and throughput.
- **Edge case demoed:** in-memory sessions break scaling → move state to Redis.
- **Theory only:** autoscaling; the database becoming the bottleneck → read replicas; DB connection-pool exhaustion as instances multiply → PgBouncer.

### Phase 5 — Fault tolerance

#### 15. Retry with exponential backoff and jitter — 🟢 DEMO
- **Where:** payment → gateway, shipping → courier, Kafka retry topics. Custom `retry.py` (then compared with tenacity).
- **Broken demo:** immediate unlimited retries against a gateway returning 503 → a retry storm.
- **Fix:** `delay = min(cap, base * 2^n)` plus full jitter, a max-attempts limit, an overall deadline, and only for retryable errors.
- **Edge cases:** **retry amplification** (3 layers × 3 retries = 27× load; demo it) → retry only at one layer and use a retry budget; honour `Retry-After`; never retry 4xx; retrying non-idempotent calls without an idempotency key; thundering herd without jitter (graph with vs without).

#### 16. Circuit breaker — 🟢 DEMO
- **Where:** payment-service → mock gateway; catalog → recommendations. Custom `circuit_breaker.py` with closed / open / half-open states, exported as a metric.
- **Broken demo:** the gateway hangs for 10s. Every checkout waits 10s and worker threads pile up until the order service falls over.
- **Fix:** open after a 50% failure rate over a window → fail fast → fallback (payment marked `PENDING_RETRY`, the user sees "we'll confirm shortly") → half-open probes.
- **Edge cases:** half-open thundering herd (limit probes to 1–3); thresholds set too low → flapping; one breaker per dependency/endpoint, not one global breaker; timeouts must be shorter than the breaker window.
- **Theory only:** per-instance vs shared breaker state (each instance keeps its own state here; a Redis-backed shared breaker is explained).
- **Watch:** breaker state over time in Grafana, fast-fail count.

#### 17. Bulkhead pattern — 🟢 DEMO
- **Where:** a separate `httpx` connection pool and asyncio semaphore per dependency; separate Kafka consumer groups; Docker CPU/memory limits per service; NGINX `limit_conn` per route.
- **Broken demo:** the slow recommendations dependency uses up the shared connection pool, so checkout calls to payment fail even though payment is healthy.
- **Fix:** isolated pools (recommendations: 5, payment: 50). When the recommendations pool is full, requests are rejected fast and the page renders without recommendations.
- **Edge cases:** sizing pools (Little's law); queue vs reject when full; bulkhead combined with breaker and timeout (the full resilience stack in order).

### Phase 6 — Production operations

#### 18. Security and bot detection — 🟡 DEMO-LITE
- **AuthN/AuthZ:** short-lived JWT access tokens plus rotating refresh tokens; RBAC (user/vendor/admin); vendor ownership checks (**IDOR demo**).
- **Edge (NGINX):** rate limiting (`limit_req`), request size limits, security headers.
- **App layer:** Redis sliding-window rate limit per IP and per user; login brute-force lockout with exponential delay.
- **Bot detection, a simple bot score from a few signals:**
  - request velocity
  - missing or abnormal headers and user agent
  - honeypot form field
  - too-fast form submit
  - **flash-sale hoarding** (cart-hold limits per user)
  - Score high → step-up CAPTCHA (Turnstile/hCaptcha test keys) → block.
- **Theory only:** device fingerprinting across accounts; credential-stuffing detection; scraping detection; ML-based bot detection; web application firewalls (WAF); refresh-token reuse detection.
- **Webhooks:** HMAC signature plus timestamp check against replayed payment webhooks.
- **OWASP checks:** SQL injection attempt (blocked by parameterized SQLAlchemy queries), XSS (React escaping plus CSP), CSRF on cookie auth, CORS allowlist, no secrets in the repo (`.env.example` only).
- **Edge cases:** spoofed `X-Forwarded-For` to bypass the rate limit → trust only NGINX's `real_ip`; rate limiting over distributed instances (why it must live in Redis); false positives that block real users → step-up instead of a hard block.
- **Demo:** a k6 "bot attack" script; the admin security-events page lights up.

#### 19. Observability of APIs and services — 🟢 DEMO
- **Logs:** structured JSON with `trace_id`, `correlation_id`, `user_id` (masked), service and route → Loki.
- **Metrics:** RED per endpoint (Rate, Errors, Duration) and USE for infrastructure.
- **Traces:** OpenTelemetry across HTTP **and Kafka** (`traceparent` in message headers) → Tempo; one checkout shown as a single trace.
- **Uptime:** blackbox-exporter probes every `/health/live` and `/health/ready`; uptime %, MTTR and incident timeline on the admin board.
- **SLOs:** checkout availability 99.5%, p95 < 500 ms, shown on a Grafana SLO panel.
- **Theory only:** error-budget burn-rate alerting.
- **Edge cases:** liveness vs readiness (a DB outage should mark the service unready, not restart it); **high-cardinality labels** (putting `user_id` in a metric label explodes Prometheus memory; demo it); trace context lost across Kafka; PII in logs → masking filter; alert fatigue → alert on symptoms, not causes.

#### 20. Prometheus and Grafana — 🟢 DEMO
- **Scraping:** every FastAPI service (`/metrics`) and the postgres, redis, kafka (lag), nginx, cAdvisor and blackbox exporters.
- **Grafana dashboards (JSON in the repo, auto-provisioned):**
  1. Platform overview
  2. Per-service RED
  3. Checkout funnel
  4. Kafka and consumer lag
  5. Cache
  6. Resilience (breakers, retries, bulkheads)
  7. Security
  8. Replication and DR
  9. SLO
- **Alertmanager rules:** service down, p95 above SLO, DLQ growing, consumer lag, breaker open > 1 min, replication lag > 5s.
- **Edge cases:** `up == 0` (scrape failed) vs the service actually being down; counter resets (`rate()`, not raw values); choosing histogram buckets; Prometheus itself going down (who watches the watcher → blackbox probe from outside).

### Phase 7 — Disaster recovery

#### 21. Multi-region and disaster recovery — 🟡 DEMO-LITE
- **Setup (`dr` Compose profile):** the order database runs as a Postgres **primary + streaming replica**, standing in for "region A" and "region B". Backups (`pg_dump`) go to MinIO.
- **DR drill (`make dr-drill`):** place orders under k6 load → kill the primary → promote the replica → point order-service at it → measure **RTO** (downtime) and **RPO** (orders lost = replication lag at the moment of failure).
- **Edge cases demoed:**
  - orders written just before the crash are missing on the replica (async replication; ties back to CAP)
  - in-flight sagas resume from persisted saga state after the switch
  - idempotency keys live in the replicated DB, so client retries after failover don't double-charge
  - backup restore test: restore the MinIO backup into an empty DB and verify order counts (an untested backup is not a backup)
- **Theory only:** a full second region with every service; Kafka MirrorMaker; global load balancer / DNS failover; active-active vs active-passive; **split brain** and fencing the old primary; failback; sync replication.
- **Watch:** replication lag, RTO/RPO recorded on the DR panel.

---

## 6. Repository structure

```
shopsphere/
├── frontend/                     # Next.js: (shop) (vendor) (admin) route groups
├── services/
│   ├── auth/ catalog/ inventory/ cart/ order/ payment/ shipping/ notification/ analytics/
│   │   └── <svc>/app/{api,domain,db,events,config}.py, alembic/, tests/, Dockerfile
│   ├── mock-payment-gateway/
│   └── mock-courier/
├── workers/                      # outbox-relay, dlq-manager, scheduler
├── libs/shopsphere_common/       # shared pattern implementations (section 3.1)
├── infra/
│   ├── nginx/ (config + consul-template templates)
│   ├── consul/ prometheus/ (rules/) alertmanager/ grafana/ (dashboards/, provisioning/)
│   ├── loki/ tempo/ kafka/ toxiproxy/ postgres/ (replication) minio/
├── compose/
│   └── docker-compose.yml        # profiles: core, obs, kafka, chaos, dr
├── demos/
│   ├── 01-microservices/ … 21-multi-region-dr/
│   │   └── README.md, run.sh (broken → fixed), k6.js, expected-output.md, grafana-link.md
├── docs/
│   ├── concepts/01-microservices.md … 21-multi-region-dr.md   # each has a "Theory only" section
│   ├── architecture.md, runbook-dr.md, diagrams/
│   └── slides/ (deck source + exported .pptx)
├── scripts/gen_concept_index.py  # scans [PATTERN:X] markers → code-link tables in docs
├── Makefile                      # make up, make demo-<topic>, make dr-drill, make docs
└── README.md
```

---

## 7. Build order (milestones)

Observability comes early because every later demo needs it to show results. Each milestone is done only when its concepts have **code + demo script + docs section + slide notes**.

| # | Milestone | Delivers | Concepts |
|---|---|---|---|
| M0 | Foundation | Repo, Compose, shared lib skeleton, auth + catalog services, Next.js shell with 3 portals, CI (lint + tests) | — |
| M1 | Core commerce (sync) | cart, order, inventory, payment and shipping working synchronously; user checkout end to end; vendor product CRUD | 1 (the "broken" baseline) |
| M2 | Observability stack | JSON logs, OTel traces, `/metrics`, Prometheus, Grafana, Loki, Tempo, admin health board | 19, 20 |
| M3 | Edge and scaling | NGINX LB, scaling with k6 (lite), Consul discovery + consul-template (lite) | 13, 14, 4 |
| M4 | Caching and Pub/Sub | All cache layers, invalidation, SSE live order status | 12, 5 |
| M5 | Event backbone | Kafka, outbox + relay, idempotency middleware and consumer dedup, retry topics + DLQ, DLQ explorer, analytics read models | 6, 7, 8, 9, 3 |
| M6 | Distributed transactions | Checkout saga orchestrator + inspector, flash sale with locks and fencing | 10, 11 |
| M7 | Resilience | Toxiproxy, chaos middleware, retry/backoff, circuit breaker, bulkhead, Patterns Lab UI | 15, 16, 17 |
| M8 | Security (lite) | JWT/RBAC, IDOR demo, rate limits, login lockout, simple bot score, CAPTCHA step-up, webhook HMAC, k6 bot attack | 18 |
| M9 | DR + CAP (lite) | Postgres primary + replica, DR drill with RTO/RPO, backup restore, DB-partition CAP demo. A few days, not weeks | 21, 2 |
| M10 | Docs and deck | Generated code index, final README, "Theory only" sections, full slide deck, demo runbook rehearsal | all |

---

## 8. README plan

**Root `README.md`:**
1. What ShopSphere is
2. Architecture diagram (Mermaid)
3. Quick start (`make up`, ports, demo logins for user, vendor and admin)
4. Concept index table: concept → doc → demo command → key files

**`docs/concepts/NN-<topic>.md`** (one per concept, same template so they read consistently):
1. **What it is** (plain explanation)
2. **The problem in ShopSphere** (the broken scenario)
3. **How we solved it** (flow diagram)
4. **Code walkthrough.** Auto-generated table of `[PATTERN:X]` markers with file and line links, plus short annotated snippets explained line by line
5. **Edge cases**: case → what breaks → our handling → how to demo it
6. **Run the demo**: commands, what to click, which Grafana panel to watch, expected output
7. **Theory only**: the sub-topics not built here (from section 1.1), each with a diagram and a short code sketch
8. **Pros, cons and when not to use it**
9. **Production alternatives** (libraries and managed services)
10. **Interview questions** on the topic

Each concept doc starts with its tier badge (🟢 DEMO / 🟡 DEMO-LITE), so readers know what they can run.

`make docs` re-runs `gen_concept_index.py`, so the line links stay correct as code changes.

---

## 9. Presentation (PPT) plan

Extend your existing **`ShopSphere_Ecommerce_System_Design_21_Topics.pptx`** (44 slides, 2 conceptual slides per topic) in the same visual style, adding **2 slides per topic** after its existing pair:

- **Slide 3, "Implemented in ShopSphere":** a 10–15 line code snippet taken from the real code (via the markers), the file path, and a small flow diagram.
- **Slide 4, "Edge cases, demo and trade-offs":** the top 2–3 edge cases and their fixes, the demo command and screenshot of the Grafana panel, real use cases, and a pros/cons table. For 🟡 DEMO-LITE topics this slide also has a "Beyond this demo" box listing the theory-only parts.

Plus new slides: architecture overview, tech stack, the 3 portals, Patterns Lab, the checkout saga end to end, and a closing "how the patterns stack" diagram. That makes **about 95 slides**.

The deck is generated **after** M10, so every snippet and screenshot comes from working code.

---

## 10. Testing strategy
- Unit tests for every shared-lib pattern (breaker state transitions, backoff timings, lock token logic, idempotency races).
- Integration tests with testcontainers (Postgres, Redis, Kafka) for the outbox, saga and DLQ.
- **Chaos tests**: each `demos/*/run.sh` doubles as an automated assertion (for example, the oversell count must be 0, duplicate charges must be 0).
- Playwright E2E: user checkout, vendor product edit, admin DLQ replay.
- k6 load profiles: normal, flash sale, bot attack.

---

## 11. Risks and mitigations
| Risk | Mitigation |
|---|---|
| Laptop RAM | Compose profiles; one Kafka broker; no second region (section 1.1). About 8 GB RAM with 5–6 GB given to Docker is enough |
| Scope creep | Each milestone ends with a demo that works; minimal UI polish until M10 |
| Patterns blur together in demos | Patterns Lab toggles, one-variable-at-a-time demos, a dedicated Grafana panel per pattern |
| Docs drift from code | Generated code index from markers; docs are part of each milestone's definition of done |

---

## 12. Local-only scope (no server deployment)

Everything runs on one laptop in Docker. The architecture stays the same; only these parts are simulated locally:

| In production | Local stand-in |
|---|---|
| Cloud regions | A Postgres primary + replica pair (topic 21); the full second region is theory only |
| Region outage / disaster | `docker stop` on the primary database |
| Network partition | Toxiproxy cutting the link between services and the database |
| CDN | NGINX `proxy_cache` |
| S3 | MinIO |
| Email / SMS | Mailpit (catches all emails; web inbox at `localhost:8025`) |
| TLS certificates | Optional: `mkcert` for local HTTPS; plain HTTP is fine for demos |
| CAPTCHA | Turnstile/hCaptcha official test keys |
| Secrets manager | `.env` file (git-ignored) with a committed `.env.example` |

**One place to manage it all:**
- `make up` / `make down` / `make up PROFILE=obs` start and stop groups of containers.
- `make demo-<topic>`, `make dr-drill`, `make reset` (wipe volumes and reseed demo data).
- A `make seed` script loads demo users, vendors, products and a flash-sale item.
- The admin portal has a "Tools" page linking every local UI. Fixed port map:

| UI | URL |
|---|---|
| Shop / Vendor / Admin | `localhost` (`/`, `/vendor`, `/admin`) |
| Grafana | `localhost:3001` |
| Prometheus | `localhost:9090` |
| Kafka UI | `localhost:8080` |
| Consul | `localhost:8500` |
| Mailpit | `localhost:8025` |
| MinIO console | `localhost:9001` |

**Developer workflow:** source folders are mounted into containers; FastAPI runs with `uvicorn --reload` and Next.js with `next dev`, so code changes apply without rebuilding images.

**What a local demo can't prove:** real network distance between regions, real hardware failure, or real traffic scale. The demos show the *behaviour* of each pattern; say this in the slides.

---

## 13. Decisions taken (change any before M0)
1. **One Next.js app** with 3 route groups, not 3 separate apps. Simpler, with shared UI components.
2. **Docker Compose**, not Kubernetes. Kubernetes could be an optional later phase (it would replace Consul with k8s DNS and NGINX with an ingress).
3. **Orchestrated saga** for checkout; choreography is explained as theory.
4. **Hand-written pattern modules** first, with production libraries compared in the docs.
5. **Consul** for service discovery (more visible than Docker's built-in DNS).
6. **Mock payment and courier services** instead of real providers, so failures can be injected on demand.
7. **Tiers (section 1.1):** 16 topics fully demoed, 5 demo-lite; sub-topics needing real infrastructure are theory only.
