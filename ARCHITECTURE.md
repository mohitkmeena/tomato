# Architecture

Tomato is a food-delivery backend for a single city: ~50,000 orders/day, live rider
tracking, and second-scale dispatch of READY orders to the nearest available rider.

This document covers the system design, the data model, and the trade-offs that
shaped it. For API contracts and operational docs see [README.md](README.md).

---

## 1. System context

```mermaid
flowchart TB
  subgraph actors [Actors]
    C[Customer app]
    R[Restaurant app]
    RD[Rider app]
    OPS[Ops / admin]
  end

  subgraph tomato [Tomato backend]
    API[api — REST + SSE]
    WRK[worker — dispatch + expiry]
  end

  subgraph data [State]
    PG[(PostgreSQL)]
    RD2[(Redis)]
  end

  subgraph ext [External]
    PAY[Mock payment provider<br/>HMAC webhook]
  end

  C & R & RD & OPS --> API
  PAY -->|signed webhook| API
  API --> PG
  API --> RD2
  PG -->|outbox| WRK
  WRK --> RD2
  WRK --> PG
  RD2 -->|pub/sub| API
  API -->|SSE| C
```

Two deployables, one codebase:

| Process | Responsibility |
|---|---|
| `cmd/api` | HTTP API, SSE streaming, auth, validation, request-scoped transactions |
| `cmd/worker` | Outbox relay, dispatch, offer expiry, offline sweeper |

They share `internal/*` packages. Splitting them is an operational choice (independent
scaling, isolated failure domains), not a domain boundary.

---

## 2. Design principles

**PostgreSQL is the source of truth.** Every state-changing decision — assignment,
capacity, payment, order status — is made in a PostgreSQL transaction. Redis holds
hot derived data (GPS), a job queue, and pub/sub fanout. Nothing in process memory
is authoritative.

**Dispatch is never in the HTTP request path.** A READY transition writes an outbox
row in the same transaction; the worker drains it. The API can be slow or the worker
can be down without losing dispatch intent.

**Lock order is global and fixed:** `orders` → `riders` → `delivery_offers`.
Every multi-row write follows it. That single rule is what makes parallel dispatch
deadlock-free.

**Money is integer minor units.** Never floats for currency.

**Database constraints backstop application logic.** Partial unique indexes make
double assignment structurally impossible even if a code path is wrong.

**Caches affect display, never decisions.** See [Caching](#8-caching).

---

## 3. Why this scale is a correctness problem, not a throughput problem

50,000 orders/day ≈ **0.6 orders/second** average. 100 riders pinging every 5s ≈
**20 Redis ops/second**. A single PostgreSQL and Redis instance is nowhere near
saturated.

The graded difficulty is **correctness under concurrency**: no double assignment,
no capacity overrun, no late acceptance of expired offers, no duplicate payments.
The complexity budget went there. Distribution, partitioning, and multi-region
plumbing were deliberately not built.

---

## 4. Data model

```mermaid
erDiagram
    users ||--o| restaurants : "owns (role=restaurant)"
    users ||--o| riders : "owns (role=rider)"
    users ||--o{ orders : "places"
    restaurants ||--o{ orders : "fulfils"
    orders ||--|{ order_items : "has"
    orders ||--o| payments : "settled by"
    orders ||--o{ delivery_offers : "receives"
    riders ||--o{ delivery_offers : "receives"
    orders ||--o{ order_events : "audited as"
    orders ||--o{ dispatch_outbox : "enqueues"
    riders ||--o{ location_history : "sampled pings"
    users ||--o{ idempotency_keys : "owns"

    users {
        uuid id PK
        text email UK
        text password_hash
        enum role "customer|restaurant|rider|admin"
    }
    restaurants {
        uuid id PK
        uuid user_id FK
        text name
        float latitude
        float longitude
    }
    riders {
        uuid id PK
        uuid user_id FK
        int capacity
        int active_load
        int reserved_capacity
        enum status "offline|online|busy"
        timestamptz last_seen_at
    }
    orders {
        uuid id PK
        uuid customer_id FK
        uuid restaurant_id FK
        enum status "PLACED..DELIVERED|CANCELLED"
        int total
        float delivery_latitude
        float delivery_longitude
        uuid assigned_rider_id FK "nullable"
    }
    order_items {
        uuid id PK
        uuid order_id FK
        text name
        int quantity
        int unit_price
    }
    payments {
        uuid id PK
        uuid order_id FK
        text provider_event_id UK
        int amount
        enum status "SUCCEEDED|FAILED"
    }
    idempotency_keys {
        uuid id PK
        uuid customer_id FK
        text key
        text request_hash
        jsonb response_body
        timestamptz expires_at
    }
    delivery_offers {
        uuid id PK
        uuid order_id FK
        uuid rider_id FK
        enum status "PENDING|ACCEPTED|REJECTED|EXPIRED"
        timestamptz expires_at
        timestamptz responded_at
    }
    order_events {
        uuid id PK
        uuid order_id FK
        text event_type
        jsonb metadata
    }
    dispatch_outbox {
        bigserial id PK
        text topic
        jsonb payload
        timestamptz dispatched_at
    }
    location_history {
        bigserial id PK
        uuid rider_id FK
        float latitude
        float longitude
    }
```

### Constraints that carry the guarantees

| Constraint | Guarantee |
|---|---|
| `delivery_offers_one_pending_key` — `UNIQUE (order_id) WHERE status='PENDING'` | At most one live offer per order |
| `delivery_offers_one_accepted_key` — `UNIQUE (order_id) WHERE status='ACCEPTED'` | At most one assignment per order |
| `delivery_offers_order_rider_key` — `UNIQUE (order_id, rider_id)` | Never re-offer the same pair |
| `payments_provider_event_id_key` — `UNIQUE (provider_event_id)` | Webhook processing is idempotent |
| `payments_one_success_per_order` — `UNIQUE (order_id) WHERE status='SUCCEEDED'` | One settlement per order |
| `idempotency_keys_unique` — `UNIQUE (customer_id, key)` | Exactly one order per idempotent create |
| `riders_capacity_respected` — `CHECK (active_load + reserved_capacity <= capacity)` | Capacity cannot overflow, even with a bug |
| `delivery_offers_expiry_future` — `CHECK (expires_at > created_at)` | Offers are created with a real deadline |

All identifiers are UUIDs (`pgcrypto`). All timestamps are `timestamptz` UTC.
All money is `INTEGER` minor units.

---

## 5. Core invariants

```
I1  active_load + reserved_capacity <= capacity
I2  at most one PENDING offer per order
I3  at most one ACCEPTED offer per order
I4  an expired offer can never become ACCEPTED
I5  an order is ACCEPTED only if a successful payment exists
I6  (customer_id, idempotency_key) yields exactly one order
```

I1–I4 are enforced by `SELECT ... FOR UPDATE` transactions **and** the table
constraints above. I5 by the payment webhook being the only `PLACED → ACCEPTED`
path. I6 by the `idempotency_keys` unique constraint.

### Capacity model

| Field | Meaning |
|---|---|
| `capacity` | max concurrent deliveries (evaluation sets 2) |
| `active_load` | accepted, not-yet-delivered orders |
| `reserved_capacity` | pending offers (each reserves one slot) |

| Event | `reserved` | `active` |
|---|---|---|
| Offer created | +1 | — |
| Offer accepted | −1 | +1 |
| Offer expired / rejected | −1 | — |
| Order delivered | — | −1 |

Every mutation happens in the same transaction as the state change that caused it,
so the counters cannot drift.

---

## 6. Critical flows

### 6.1 Order creation (idempotent)

```
POST /api/orders  + Idempotency-Key
  └─ hash canonical request
  └─ INSERT idempotency_keys ON CONFLICT DO NOTHING
       ├─ inserted  → create order + items + PLACED event (one tx) → 201
       └─ conflict  → same hash? 200 replay : 409 IDEMPOTENCY_KEY_REUSED
```

Concurrent same-key requests: the unique constraint makes exactly one winner; the
loser reads the stored response. Correctness is the constraint, not application
locking.

### 6.2 State machine

```mermaid
stateDiagram-v2
    [*] --> PLACED
    PLACED --> ACCEPTED : payment.succeeded webhook only
    PLACED --> CANCELLED : customer / admin
    ACCEPTED --> READY : restaurant
    ACCEPTED --> CANCELLED : customer / admin
    READY --> PICKED_UP : assigned rider
    PICKED_UP --> DELIVERED : assigned rider
    DELIVERED --> [*]
    CANCELLED --> [*]
```

`CanTransition(from, to)` is a pure function and is exhaustively unit-tested.
**`PLACED → ACCEPTED` is owned exclusively by the payment webhook** — this is what
enforces "never accept an order before payment succeeds".

### 6.3 READY → dispatch (transactional outbox)

```
BEGIN
  UPDATE orders SET status='READY' WHERE id=$1 AND status='ACCEPTED'
  INSERT INTO dispatch_outbox (topic, payload)   -- same transaction
COMMIT

relay (every 200ms):
  UPDATE dispatch_outbox SET dispatched_at=now()
   WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED LIMIT n)
   RETURNING ...
  → push to asynq
  on push failure: SET dispatched_at = NULL   -- retry next tick
```

A committed READY transition cannot lose its dispatch job. Redis down ⇒ dispatch
is delayed, never dropped. `SKIP LOCKED` lets multiple relay instances cooperate.

### 6.4 Dispatch + reservation

```
1. Load order. Already assigned, or a live offer exists? → no-op (idempotent)
2. GEOSEARCH riders:geo:city BYRADIUS <radius> ASC COUNT 200
3. Filter: seen in last 60s, FreeSlots() > 0, not already offered this order
4. Best candidate → reserveOffer():
     BEGIN
       LOCK order            -- orders first
       LOCK rider            -- riders second
       recheck I1, I2, I3
       INSERT delivery_offers (PENDING, expires_at = now() + 30s)
       riders.reserved_capacity += 1
     COMMIT
5. Notify rider; enqueue offer:expire with Delay=30s
6. No candidate → enqueue dispatch:retry with exponential backoff (max 12)
```

**Batching (bonus):** if the rider has two free slots, a second READY order from the
same restaurant whose drop-off is within `BATCH_MAX_DETOUR_METERS` is offered
alongside, in the same transaction. Best-effort: a companion failure never blocks
the primary.

### 6.5 Offer expiry vs. late acceptance

The delayed job expires offers quickly. **It is not the correctness guarantee.**

The accept path validates the deadline itself, under the offer lock, against the
database clock:

```sql
UPDATE delivery_offers
   SET status='ACCEPTED', responded_at=now()
 WHERE id=$1 AND rider_id=$2
   AND status='PENDING' AND expires_at > now();
```

If the deadline has passed, 0 rows change; the offer is marked EXPIRED and its
reservation released — in a transaction that **commits** before the `409 OFFER_EXPIRED`
is returned. So a late accept is rejected even if the expiry job never ran.

### 6.6 Payment webhook

```
1. Read RAW body (re-encoding JSON invalidates the HMAC)
2. Parse X-Signature: t=<unix>, v1=<hex>
3. Reject |now - t| > tolerance (5 min default)
4. HMAC-SHA256(secret, "<t>.<raw body>") vs v1 with hmac.Equal
5. INSERT payments (provider_event_id UNIQUE) ON CONFLICT DO NOTHING
     ├─ conflict → already processed → 200, no state change
     └─ inserted → verify order exists, amount == total, status == PLACED
                   → PLACED → ACCEPTED + payment row (one transaction)
```

### 6.7 Live tracking (SSE)

```
GET /api/orders/{id}/track
  ├─ verify JWT + ownership
  ├─ send status snapshot immediately
  ├─ subscribe to Redis pub/sub channel order:<id>
  └─ stream: status | assignment | location | eta | heartbeat(15s)
```

Every event is published **once**, through Redis. Local subscribers receive it via
the per-instance bridge — publishing both locally and through Redis would double-
deliver to a local client. Events work across API replicas because the bridge runs
in each one.

**ETA** is a straight-line estimate:
`haversine(rider → dropoff) / ETA_AVERAGE_SPEED_KMH + pickup + dropoff overhead`.
Recomputed on every location ping using the payload already in hand and a cached
drop-off — no database access on the tracking hot path. Not traffic-aware.

---

## 7. Location writes at scale

Riders ping every 5 seconds.

- **Redis only on the hot path.** One pipelined round trip: `GEOADD` + location hash +
  `last_seen`. No PostgreSQL write per ping.
- **PostgreSQL is sampled.** `riders.last_seen_at` flushed at most every 30s per rider.
- **Offline detection is query-time.** Candidate selection checks `last_seen` freshness
  (`RIDER_OFFLINE_TIMEOUT`, 60s) before offering. A sweeper keeps `riders.status`
  accurate and **evicts dead members from the GEO index** so stale entries cannot
  crowd out live riders in a `GEOSEARCH` slice.
- **City-scoped keys** (`riders:geo:<city_id>`) so multi-city needs no key redesign.

### Redis key layout

| Key | Type | TTL | Purpose |
|---|---|---|---|
| `riders:geo:<city>` | GEO | — | nearest-rider search |
| `rider:loc:<id>` | HASH | 2m | latest lat/lng/heading/speed |
| `rider:last_seen:<id>` | STRING | 2m | offline detection |
| `order:drop:<id>` | HASH | 4h | drop-off for ETA |
| `order:snap:<id>` | HASH | 10m | status/total cache |
| `order:eta:<id>` | STRING | 10m | cached ETA minutes |
| `order:<id>` | pub/sub channel | — | SSE fanout |
| `rider:order:<id>` | STRING | 2h | rider → current order |

---

## 8. Caching

| Class | Rule | Examples |
|---|---|---|
| **A — Authoritative** | Never cached | capacity, offer status, assignment, payment |
| **B — Write-through** | Invalidated on the same write | order snapshot, restaurant profile |
| **C — TTL / soft** | Bounded staleness | locations, timelines, support answers |
| **D — Derived** | Cheap to recompute | ETA, distance, geo pre-filters |

**Caches affect display, never decisions.** The dispatch candidate list is an advisory
pre-filter; the reserve transaction re-validates everything against locked rows.
Singleflight coalesces concurrent reads. Negative caching (5s) absorbs 404 storms.

---

## 9. Concurrency strategy

**Problem:** N workers, M orders, K riders. Guarantee I1–I4.

**Approach: pessimistic locking on a fixed order.**

| Scenario | Protection |
|---|---|
| Two workers dispatch the same order | Order row lock + `assigned_rider_id IS NULL` conditional update + partial unique index |
| Two orders race for one rider | Rider row lock + `active_load + reserved < capacity` check |
| Two riders accept one offer | Offer row lock + `status='PENDING'` conditional update |
| Accept after expiry | `expires_at > now()` in the accepting transaction |
| Duplicate expiry jobs | `PENDING → EXPIRED` flips one row; release happens once |
| Duplicate webhook | `provider_event_id` UNIQUE, insert-first |
| Concurrent idempotent creates | `UNIQUE (customer_id, key)` |

**Why pessimistic over optimistic (version columns)?** Contention is low (a rider has
2 slots, an order gets one offer) and the critical sections are short. Row locks give
a clear, auditable serialization point and make the invariants expressible in SQL.
Optimistic retries would push complexity into every call site for no throughput gain
at this scale.

**Why not Redis Lua / distributed locks?** The evaluation is 300 orders over 2 minutes.
PostgreSQL handles that comfortably and gives real transactional guarantees. Making
Redis the arbiter would make "two riders, one order" much harder to prove.

---

## 10. Trade-offs and alternatives considered

| Decision | Chose | Alternative | Why |
|---|---|---|---|
| System shape | Modular monolith, 2 processes | Microservices | Team size and scale don't justify network boundaries; internal packages give the modularity |
| Assignment truth | PostgreSQL | Redis Lua / in-memory | Need ACID for multi-row invariants; scale is small |
| Locking | Pessimistic `FOR UPDATE` | Optimistic versioning | Low contention, short critical sections, easier to reason about |
| Job queue | asynq (Redis) | PG `LISTEN/NOTIFY`, Kafka | Delayed tasks (offer expiry) + retries out of the box; Redis already required |
| Outbox | Transactional outbox table | Direct enqueue | Survives Redis outages without losing dispatch intent |
| Realtime | SSE + Redis pub/sub | WebSockets | One-way push, trivial reconnect, no sticky sessions; WebSockets would be needed for bidirectional |
| Event durability | Ephemeral pub/sub | Redis Streams | Clients get a fresh snapshot on reconnect; history is in `order_events` |
| Location store | Redis GEO, no PG per ping | PostGIS | 20–400 pings/s must be nearly free; history is sampled |
| Money | `INTEGER` minor units | `NUMERIC`, float | Explicit and fast; float is never acceptable for currency |
| IDs | UUID v4 | ULID, snowflake | Brief mandates UUIDs; non-sequential is safe to expose |
| Auth | JWT HS256 | Sessions, RS256 | Stateless across two processes; RS256 adds key management we don't need yet |
| Support AI | Deterministic tool pipeline | LLM required | Brief says an LLM must not be mandatory; "never invent a status" is guaranteeable without one |
| ETA | Haversine + constant speed | Routing engine | Deterministic and testable; documented as an estimate |
| Idempotency | DB unique constraint | Redis SETNX | Must survive restarts and be exactly-once; a constraint is the arbiter |
| Expiry truth | Row + DB clock | Delayed job alone | Jobs can fire late or not at all; a clock check is the guarantee |
| Batching scope | Same restaurant, bounded detour | Cross-restaurant chains | Route math stays simple and correct; detour bound prevents nonsense routes |

---

## 11. Failure modes

| Failure | Behaviour |
|---|---|
| Redis down after READY | Outbox row survives; relay retries; dispatch delayed not lost |
| Redis down on location ping | Ping rejected with 500; rider retries; no partial state |
| Worker crash mid-dispatch | Job redelivered; `Dispatch()` is idempotent |
| Expiry job never runs | Late accept still rejected by `expires_at > now()`; reservation freed lazily |
| Duplicate webhook delivery | Unique event id absorbs it; `200` with `duplicate: true` |
| Two API replicas | Events via Redis pub/sub; one bridge per instance |
| Slow SSE client | Events dropped rather than blocking the publisher |

---

## 12. Testing strategy

| Layer | What |
|---|---|
| **Unit** | State machine (exhaustive), Haversine, ETA, HMAC verify (forged/tampered/skewed), validation, capacity math, delay classification |
| **Integration** | Order create + idempotency, payment gate, offer accept, expired-offer rejection |
| **Concurrency** (8 scenarios, under `-race`) | Same-order double dispatch, one-rider race, same-offer race, late accept, duplicate expiry, capacity ceiling, concurrent accepts, delivery slot release |
| **Contract (HTTP)** | Auth rejection, error envelopes, ownership 403s, webhook route, SSE framing |
| **Simulator** | 200 orders / 100 riders against the real HTTP API; measured latency, zero invariant violations |

Concurrency tests skip cleanly when PostgreSQL/Redis are unavailable so `go test ./...`
works in any environment.

---

## 13. Scale headroom and future work

Current design handles far more than 50k orders/day on a single PostgreSQL:

- Pool sized at 30 connections; dispatch is a handful of row-locked transactions
  per order.
- Location writes are Redis-only and pipelined.
- SSE fanout is Redis pub/sub, not per-client database polling.

When it outgrows one node, in this order:

1. **Read replicas** for `GET /api/orders` and admin metrics.
2. **Partition `order_events` and `location_history`** by time.
3. **Redis-backed rate limiting** so it applies across replicas.
4. **Routing-aware ETA** (OSRM/Valhalla) instead of straight-line.
5. **Cross-restaurant batching** with real route optimisation.
6. **Regional sharding** by `city_id` — the key layout already anticipates it.

Deliberately not built: service mesh, event sourcing, CQRS, multi-region writes.
The problem does not require them and they would obscure the invariants that do.
