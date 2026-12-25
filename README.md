# Tomato — Food Delivery Backend

A production-style food delivery backend for a single city, built in Go with
PostgreSQL and Redis. It handles ~50,000 orders/day, assigns READY orders to the
nearest available rider within seconds, and streams live rider tracking to
customers.

**The core guarantee is correctness under concurrency:** an order is never
assigned to two riders, a rider never exceeds their capacity, and an expired
offer can never be accepted.

---

## Contents

- [Architecture](ARCHITECTURE.md) (separate document)
- [Quick start](#quick-start)
- [Test logins](#test-logins)
- [Feature status](#feature-status)
- [AI usage log](#ai-usage-log)
- [Order lifecycle](#order-lifecycle)
- [How double assignment is prevented](#how-double-assignment-is-prevented)
- [How offer expiry works](#how-offer-expiry-works)
- [How rider capacity works](#how-rider-capacity-works)
- [How location writes scale](#how-location-writes-scale)
- [Transaction outbox](#transaction-outbox)
- [API reference](#api-reference)
- [Authentication](#authentication)
- [Payments](#payments)
- [Live tracking (SSE)](#live-tracking-sse)
- [AI support](#ai-support)
- [Caching](#caching)
- [Simulator](#simulator)
- [Testing](#testing)
- [Deployment](#deployment)
- [Walkthrough answers](#walkthrough-answers)
- [Limitations](#limitations)

---

## Architecture

```mermaid
flowchart LR
  subgraph clients [Clients]
    C[Customer]
    R[Restaurant]
    RD[Rider]
  end

  subgraph api [API process]
    H[HTTP handlers<br/>chi router]
    S[Services<br/>orders · riders · payments · support]
  end

  subgraph worker [Worker process]
    OB[Outbox relay]
    DW[Dispatch worker<br/>asynq]
    EX[Offer expiry]
  end

  subgraph store [State]
    PG[(PostgreSQL<br/>source of truth)]
    RD2[(Redis<br/>GEO · pub/sub · queue)]
  end

  C & R & RD --> H --> S
  S --> PG
  S --> RD2
  PG -- outbox rows --> OB
  OB --> RD2 -- jobs --> DW
  DW --> PG
  DW --> RD2
  EX --> PG
  RD2 -- pub/sub --> H
  H -- SSE --> C
```

Two deployables, one codebase:

| Process | Role |
|---|---|
| `cmd/api` | REST API, SSE tracking, validation, auth |
| `cmd/worker` | Outbox relay, dispatch, offer expiry |

### Design principles

- **PostgreSQL is the source of truth** for every state-changing decision.
  Redis holds hot derived data (locations) and the job queue.
- **Dispatch never runs inside an HTTP request.** A READY transition writes an
  outbox row in the same transaction; the worker drains it.
- **Lock order is fixed** everywhere: `orders` → `riders` → `delivery_offers`.
- **Money is integer minor units.** No floating point for prices.
- **Database constraints backstop application logic.** Partial unique indexes
  make double assignment structurally impossible even if a code path is wrong.

### Tech choices

| Concern | Choice | Why |
|---|---|---|
| HTTP | chi | Small, stdlib-compatible, good middleware model |
| DB | pgx / pgxpool | Explicit control over transactions and locking |
| Jobs | asynq | Redis-backed, retries, delayed tasks (offer expiry) |
| Locations | Redis GEO | 20–400 pings/s; geospatial queries without a PG write |
| Realtime | SSE + Redis pub/sub | One-way push, simple reconnect, no sticky sessions |
| Money | `INTEGER` minor units | Never floats for currency |
| IDs | UUID (`pgcrypto`) | Non-sequential, safe to expose |

---

## Quick start

### Prerequisites

- Go 1.24+
- PostgreSQL 16+
- Redis 7+
- Docker (optional)

### Local

```bash
# 1. Start dependencies
docker compose up -d postgres redis

# 2. Configure
cp .env.example .env
# edit DATABASE_URL / REDIS_ADDR / JWT_SECRET as needed

# 3. Run the API (applies migrations on boot)
export $(grep -v '^#' .env | xargs)
go run ./cmd/api

# 4. In another terminal, run the worker
export $(grep -v '^#' .env | xargs)
go run ./cmd/worker
```

### Docker (recommended)

```bash
docker compose up --build
```

This starts PostgreSQL, Redis, the API on `:8080` and the worker.

Verify:

```bash
curl http://localhost:8080/health   # {"status":"ok",...}
curl http://localhost:8080/ready    # {"checks":{"database":"ok","redis":"ok"}}
```

OpenAPI / Swagger UI: **http://localhost:8080/docs**

### Seed test data

```bash
make seed    # or: go run ./scripts/seed
```

Creates the documented test accounts, one order, settles payment through the
real webhook, and marks it READY so dispatch assigns a rider. Uses only the
public HTTP API.

---

## Test logins

All seeded accounts share the same password. Run `make seed` first.

| Role | Email | Password | Notes |
|---|---|---|---|
| Customer | `customer@tomato.test` | `TomatoTest123!` | Creates and tracks orders |
| Restaurant | `restaurant@tomato.test` | `TomatoTest123!` | Owns `Testaurant` (12.9352, 77.6245) |
| Rider | `rider@tomato.test` | `TomatoTest123!` | Capacity 2, seeded near the restaurant |
| Admin | `admin@tomato.test` | `TomatoTest123!` | `GET /api/admin/metrics` |

```bash
# log in and capture a token
TOKEN=$(curl -s -X POST localhost:8080/api/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"customer@tomato.test","password":"TomatoTest123!"}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')

# note: "user.id" in the response is the domain entity id
# (riders.id / restaurants.id) — that is what all API paths use.
```

`POST /api/eval/actors` (with `ENABLE_EVAL_ENDPOINTS=true`) generates bulk
test actors with fresh JWTs for load and concurrency testing.

---

## Feature status

| Requirement | Status | Where |
|---|---|---|
| **M1** Auth, 4 roles, validation, error format | ✅ Done | `internal/auth`, `internal/middleware`, `internal/common` |
| **M2** State machine + idempotent create | ✅ Done | `internal/orders/state_machine.go` |
| **M3** Rider locations (Redis GEO, offline) | ✅ Done | `internal/riders`, `internal/cache` |
| **M4** Async dispatch + expiry + capacity | ✅ Done | `internal/dispatch` |
| **M5** SSE tracking + ETA | ✅ Done | `internal/tracking` |
| **M6** Payment webhook (HMAC, idempotent) | ✅ Done | `internal/payments` |
| **M7** AI support + delay classifier | ✅ Done | `internal/support` |
| **G1** Concurrency tests (8 scenarios, `-race`) | ✅ Done | `tests/concurrency` |
| **G2** Simulator (200 orders / 100 riders) | ✅ Done | `scripts/simulator.go` |
| **Bonus** 2-order route batching | ✅ Done | `internal/dispatch`, `BATCH_ENABLED` |
| **Bonus** Rate limiting | ✅ Done | `internal/httpserver.RateLimit` |
| **Bonus** Surge-aware assignment | ❌ Not built | Deferred; see Limitations |
| HTTP contract tests (auth, errors, SSE framing) | ✅ Done | `tests/integration/contract_test.go` (6 tests over real HTTP) |
| `tests/load/` directory | ❌ Not present | Simulator covers the load scenario |
| `location_history` persistence | ❌ Not written | Schema exists; ingest not implemented (see Limitations) |
| Docker build verification | ✅ Done | single-image (`docker compose up --build`) and split (`docker-compose.split.yml`) both verified live |
| ARCHITECTURE.md | ✅ Done | [ARCHITECTURE.md](ARCHITECTURE.md) |

---

## AI usage log

| Area | How AI was used |
|---|---|
| **Architecture & design** | Claude helped shape the modular-monolith layout, the capacity model (`active_load + reserved`), the transactional outbox, and the lock-order convention. Trade-offs were reviewed and decided explicitly (see ARCHITECTURE.md §10). |
| **Implementation** | Claude wrote the Go source across all modules. Every significant design decision (payment gate strictness, offer capacity reservation, Postgres-as-source-of-truth) was discussed before code was written. |
| **Testing** | Claude wrote unit, integration and concurrency tests. Bugs found by those tests and by the simulator (capacity leak, expiry rollback, SSE double-delivery, simulator deadlock, register/login ID mismatch) were fixed by Claude and verified against a live stack. |
| **Documentation** | README.md and ARCHITECTURE.md were written by Claude, grounded in the actual code and measured simulator output — no fabricated numbers. |
| **What AI did not do** | No code was copied from external projects. No feature is claimed complete without a passing test or a live verification. The deterministic support pipeline (M7) was deliberately built without an LLM so "never invent a status" is guaranteeable. |

---

## Order lifecycle

```mermaid
stateDiagram-v2
  [*] --> PLACED : POST /api/orders
  PLACED --> ACCEPTED : payment.succeeded (webhook only)
  PLACED --> CANCELLED : customer / admin
  ACCEPTED --> READY : restaurant
  ACCEPTED --> CANCELLED : customer / admin
  READY --> PICKED_UP : assigned rider
  PICKED_UP --> DELIVERED : assigned rider
  DELIVERED --> [*]
  CANCELLED --> [*]
```

**`PLACED → ACCEPTED` is owned exclusively by the payment webhook.** This is
what enforces *"never accept an order before payment succeeds"*. Restaurant
status updates never perform that transition.

Transitions are validated by `CanTransition` (`internal/orders/state_machine.go`)
and enforced inside a transaction that locks the order row. Illegal transitions
return `409 INVALID_STATE_TRANSITION`. Cancellation is allowed only from PLACED
and ACCEPTED.

### Idempotent creation

`POST /api/orders` requires an `Idempotency-Key` header.

| Scenario | Result |
|---|---|
| Same key + same body | `200` with the original response |
| Same key + different body | `409 IDEMPOTENCY_KEY_REUSED` |
| Same key, concurrent | Exactly one order created |

Correctness comes from a `UNIQUE (customer_id, key)` constraint on
`idempotency_keys`; the application only interprets the outcome.

---

## How double assignment is prevented

This is the central invariant. It is defended at four layers.

1. **Row locking in a single transaction.** The assignment path locks the order
   row first, then the rider row, then the offer row
   (`SELECT ... FOR UPDATE`). Every reader of assignment state agrees on the
   same serialization point.

2. **Conditional writes.** The assignment UPDATE is guarded:
   ```sql
   UPDATE orders SET assigned_rider_id = $2
    WHERE id = $1 AND assigned_rider_id IS NULL
   ```
   If 0 rows change, someone else already assigned it.

3. **Partial unique indexes (defence in depth).**
   ```sql
   CREATE UNIQUE INDEX delivery_offers_one_pending_key
     ON delivery_offers (order_id) WHERE status = 'PENDING';
   CREATE UNIQUE INDEX delivery_offers_one_accepted_key
     ON delivery_offers (order_id) WHERE status = 'ACCEPTED';
   ```
   At most one live offer and at most one accepted offer per order, enforced by
   the database — not by application discipline.

4. **Idempotent job handling.** Dispatch jobs are safe to redeliver. If the
   order already has an assignment or a live offer, the job is a no-op.

A concurrency test hammers this directly:
`tests/concurrency/dispatch_race_test.go::TestTwoWorkersSameOrder`.

---

## How offer expiry works

A delayed job expires offers quickly. **It is not the correctness guarantee.**

The accept path validates the deadline itself, inside the accepting
transaction, against the **database clock**:

```sql
UPDATE delivery_offers
   SET status = 'ACCEPTED', responded_at = now()
 WHERE id = $1 AND rider_id = $2
   AND status = 'PENDING'
   AND expires_at > now();
```

If the deadline has passed, 0 rows change and the offer is marked EXPIRED with
its capacity released — in a transaction that **commits** before the rejection
is returned.

Consequences:

- A rider accepting 1 ms after expiry gets `409 OFFER_EXPIRED`, even if the
  expiry job has not run yet.
- If the expiry job never runs (Redis down, crash), acceptance is still
  correctly rejected; the reservation is released lazily on the next attempt.
- Duplicate expiry jobs release capacity exactly once (the conditional
  `PENDING → EXPIRED` update flips one row).

Covered by `TestAcceptAfterExpiry` and `TestDuplicateExpiryReleasesOnce`.

---

## How rider capacity works

Each rider tracks three counters:

| Field | Meaning |
|---|---|
| `capacity` | Max concurrent deliveries (evaluation sets 2) |
| `active_load` | Accepted, not-yet-delivered orders |
| `reserved_capacity` | Pending offers (each reserves one slot) |

The invariant, enforced under the rider row lock and by a `CHECK` constraint:

```
active_load + reserved_capacity <= capacity
```

Lifecycle of a reservation:

| Event | `reserved_capacity` | `active_load` |
|---|---|---|
| Offer created | +1 | — |
| Offer accepted | −1 | +1 |
| Offer expired / rejected | −1 | — |
| Order delivered | — | −1 |

Everything happens in the same transaction as the state change that caused it,
so counters cannot drift. Verified by `TestCapacityNeverExceeded` and
`TestDeliveryReleasesCapacity`.

---

## How location writes scale

Riders ping every 5 seconds. With 100 riders that is 20 writes/s; at 50k
orders/day with more riders it is still small. The design avoids making it
bigger than it is.

- **Redis only on the hot path.** One pipelined round trip writes `GEOADD`,
  a location hash and `last_seen` together. No PostgreSQL write per ping.
- **PostgreSQL is sampled.** `riders.last_seen_at` is flushed at most every
  30 seconds per rider (an optimization knob), not per ping. Hot location
  history is not persisted at all.
- **Offline detection is query-time.** Candidate selection checks
  `last_seen` freshness (`RIDER_OFFLINE_TIMEOUT`, default 60s) before offering
  an order. A background sweeper keeps `riders.status` accurate for dashboards,
  but dispatch never depends on it.
- **Geo keys are city-scoped**: `riders:geo:<city_id>`, so a future multi-city
  deployment does not need a different key layout.

---

## Transaction outbox

When an order becomes READY, dispatch must happen — but not inside the HTTP
request, and not even if Redis is briefly unavailable.

```text
BEGIN
  UPDATE orders SET status = 'READY' WHERE id = $1 AND status = 'ACCEPTED'
  INSERT INTO dispatch_outbox (topic, payload) VALUES ('dispatch.order_ready', ...)
COMMIT
```

A relay polls `dispatch_outbox` with `FOR UPDATE SKIP LOCKED` and pushes jobs
to asynq. If the push fails, the row is returned to the pending set and retried.

- A committed READY transition **cannot lose its dispatch job**.
- Multiple relay instances cooperate without double-delivering.
- Jobs are at-least-once; handlers are idempotent.

---

## API reference

Full specification in [`api/openapi.yaml`](api/openapi.yaml); Swagger UI at
`/docs`.

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `POST` | `/api/auth/register` | public | Create account + JWT |
| `POST` | `/api/auth/login` | public | JWT |
| `POST` | `/api/orders` | customer | Create order (requires `Idempotency-Key`) |
| `GET` | `/api/orders/{id}` | owner | Order details |
| `POST` | `/api/orders/{id}/status` | restaurant / rider / customer / admin | Legal transitions only |
| `POST` | `/api/orders/{id}/pay` | customer (owner) / admin | Settle payment; generates + processes a signed webhook |
| `GET` | `/api/orders/{id}/track` | customer | SSE live tracking |
| `POST` | `/api/riders/{id}/location` | rider (self) | GPS ping |
| `GET` | `/api/riders/{id}/location` | rider (self) | Latest position |
| `GET` | `/api/riders/{id}/offers` | rider (self) | Active offers |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | rider (self) | Accept offer |
| `POST` | `/api/riders/{id}/offers/{offerId}/reject` | rider (self) | Reject offer |
| `POST` | `/api/payments/webhook` | HMAC | Payment result |
| `POST` | `/api/support/ask` | customer / admin | Grounded order Q&A |
| `GET` | `/api/admin/metrics` | admin | Operational counters |
| `POST` | `/api/eval/actors` | flag-gated | Test actor generation |
| `GET` | `/health` · `/ready` | public | Probes |

### Error format

Every error response uses the same envelope:

```json
{
  "error": {
    "code": "INVALID_STATE_TRANSITION",
    "message": "order cannot transition from PLACED to DELIVERED",
    "details": { "from": "PLACED", "to": "DELIVERED" }
  }
}
```

Codes: `VALIDATION_ERROR`, `UNAUTHENTICATED`, `FORBIDDEN`, `NOT_FOUND`,
`CONFLICT`, `INVALID_STATE_TRANSITION`, `IDEMPOTENCY_KEY_REUSED`,
`PAYMENT_REQUIRED`, `OFFER_EXPIRED`, `RATE_LIMITED`, `INTERNAL`.

### Example

```bash
# Register a customer
TOKEN=$(curl -s -X POST localhost:8080/api/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"c@example.com","password":"secret123","role":"customer"}' \
  | jq -r .token)

# Create an order
curl -s -X POST localhost:8080/api/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: order-001" \
  -d '{
    "restaurant_id": "'"$REST_ID"'",
    "items": [{"name":"Pizza","quantity":2,"unit_price":250}],
    "delivery_location": {"lat":12.9352,"lng":77.6245}
  }'
# => {"id":"...","status":"PLACED","total":500}
```

---

## Authentication

JWT (HS256). Register or login to obtain a token, then send
`Authorization: Bearer <token>`.

Four roles: `customer`, `restaurant`, `rider`, `admin`. Role is embedded in the
token and enforced by middleware and ownership checks:

- Customers create and view their own orders.
- Restaurants move their own orders to READY.
- Riders update their own location and accept their own offers, and advance
  only orders they are assigned to.
- Admins read system-wide metrics.

Tokens carry two identifiers: `uid` (the `users.id`) and `eid` (the domain
entity id — `riders.id` / `restaurants.id`). API paths address riders and
restaurants by entity id, so ownership checks compare `eid`; customer checks
compare `uid`.

The SSE endpoint also accepts `?token=<jwt>` because `EventSource` cannot set
headers.

---

## Payments

`POST /api/payments/webhook` is the **only** path that performs
`PLACED → ACCEPTED`.

```
X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
```

Processing:

1. Read the **raw** body — re-encoding JSON would invalidate the HMAC.
2. Parse `t` and `v1`; reject malformed input.
3. Reject timestamps outside `PAYMENT_WEBHOOK_TOLERANCE` (default 5 minutes).
4. Compare HMAC with `hmac.Equal` (constant time).
5. Insert the payment keyed on `provider_event_id` (`UNIQUE`). A duplicate
   event id returns `200` with no state change — this is the replay guard.
6. Verify the order exists and `amount == order.total`.
7. Transition `PLACED → ACCEPTED` and write the payment row in one transaction.

Forged, tampered, replayed, and out-of-tolerance events are all rejected.

### Signing an event (for the mock provider / simulator)

```bash
SECRET=whsec_aiopen_r2_test
BODY='{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"<uuid>","amount":500}}'
T=$(date +%s)
# awk '{print $NF}' takes the trailing hash field: OpenSSL prints just the hex
# on macOS, and "(stdin)= <hex>" on older/Linux builds. $2 breaks on macOS.
SIG=$(printf '%s.%s' "$T" "$BODY" | openssl dgst -sha256 -hmac "$SECRET" -hex | awk '{print $NF}')
curl -X POST localhost:8080/api/payments/webhook \
  -H "X-Signature: t=$T,v1=$SIG" \
  -H 'Content-Type: application/json' \
  -d "$BODY"
```

> The signature is computed over the **exact bytes you send** — including
> whitespace and field order. Reformatting the JSON (or leaving a `{{placeholder}}`
> unresolved) will invalidate it.

---

## Live tracking (SSE)

```
GET /api/orders/{id}/track
Authorization: Bearer <jwt>
```

Response is `text/event-stream`. On connect the client immediately receives a
`status` snapshot, then live events:

```
event: status
data: {"status":"READY","id":"...","assigned_rider_id":null,"total":500}

event: location
data: {"rider_id":"...","lat":12.9352,"lng":77.6245,"timestamp":"2026-12-23T..."}

event: eta
data: {"eta_minutes":8,"basis":"straight_line_estimate"}

event: heartbeat
data: {"ts":"2026-12-23T..."}
```

- Heartbeats every 15s keep intermediaries from closing the stream.
- Reconnecting always yields a fresh snapshot first, then resumes events.
- Events are distributed across API instances via Redis pub/sub, so a client
  can land on any replica.

### ETA

```
eta = haversine(rider → dropoff) / ETA_AVERAGE_SPEED_KMH
    + ETA_PICKUP_OVERHEAD   (only before pickup)
    + ETA_DROPOFF_OVERHEAD
```

This is a **straight-line estimate**, not a traffic-aware routing prediction.
It is recomputed on every location update and cached in Redis
(`order:eta:<id>`).

---

## AI support

`POST /api/support/ask`

```json
{ "order_id": "<uuid>", "question": "Where is my order?" }
```

Answers are produced by a **deterministic tool-call pipeline** — no external
LLM is required. Tools read real database state:

`GetOrderDetails`, `GetOrderStatus`, `GetAssignedRider`,
`GetLatestRiderLocation`, `CalculateETA`, `GetOrderTimeline`.

Every factual sentence in the response is derived from a tool result. If the
database has no assigned rider, the answer says so explicitly. If the rider
location is stale (>60s), it says how old it is. Nothing is invented.

The response includes `tools_used` (auditable) and a `delay_classification`
for ops:

| Category | Trigger |
|---|---|
| `PAYMENT_DELAY` | PLACED for >10 min |
| `RESTAURANT_PREPARATION_DELAY` | ACCEPTED for >25 min |
| `RIDER_ASSIGNMENT_DELAY` | READY for >5 min |
| `RIDER_TRAVEL_DELAY` | PICKED_UP with fresh location |
| `LOCATION_STALE` | Rider location older than 60s |
| `NO_DELAY` / `UNKNOWN` | Terminal, or no rule matched |

---

## Caching

Caches are classified so staleness is never a correctness question:

| Class | Rule | Examples |
|---|---|---|
| **A — Authoritative** | Never cached | capacity, offer status, assignment, payment |
| **B — Write-through** | Invalidated on the same write | order snapshot, restaurant profile |
| **C — TTL / soft** | Bounded staleness | locations, timelines, support answers |
| **D — Derived** | Cheap to recompute | ETA, distance, geo pre-filters |

**Caches affect display, never decisions.** The dispatch candidate set is an
advisory pre-filter; the reserve transaction re-validates everything against
locked PostgreSQL rows.

Hot-path optimizations this enables: location pings publish the payload already
in hand (no re-read), ETA computation touches no database at all when the
drop-off is cached, and `GET /api/orders/{id}` is served from cache when warm.

---

## Bonus features

### Route batching (2 orders per rider)

When `BATCH_ENABLED=true` and a rider has **two free capacity slots**, dispatch
may offer a second READY order alongside the primary one, in the same
transaction.

A companion order qualifies when:

- it is `READY` and unassigned,
- it has no live offer,
- it shares the primary order's **restaurant** (pickup is already on the route),
- its drop-off is within `BATCH_MAX_DETOUR_METERS` of the primary drop-off.

Each order gets its own offer; the rider accepts them independently. Batching
is best-effort — a failure to create the companion offer never blocks the
primary, and the companion reservation is released if its offer cannot be
created.

Verified at 200 orders / 100 riders: 62 batched pairs, 0 double assignments,
0 capacity violations.

### Rate limiting

A per-IP token bucket guards the API (`RATE_LIMIT_ENABLED`, `RATE_LIMIT_RPS`,
`RATE_LIMIT_BURST`). Exceeding it returns `429 RATE_LIMITED` with the standard
error envelope. Defaults are sized so the evaluation workload is unaffected;
tighten them per deployment as needed.

---

## Simulator

Drives the real HTTP API — no direct database access, no fabricated numbers.

```bash
# API + worker must be running with ENABLE_EVAL_ENDPOINTS=true
go run ./scripts/simulator.go

# Tunable
BASE_URL=http://localhost:8080 SIM_ORDERS=200 SIM_RIDERS=100 \
  PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test go run ./scripts/simulator.go
```

What it does:

1. Creates riders, restaurants and customers via `POST /api/eval/actors`.
2. Places orders with `Idempotency-Key` headers.
3. Pays each order with a correctly signed webhook.
4. Restaurants mark orders READY.
5. Riders ping GPS every 5s and move randomly.
6. Riders poll offers and accept them, then PICKED_UP → DELIVERED.
7. Reports measured results.

### Latest measured run (200 orders, 100 riders, batching enabled)

```
orders created       : 200
orders ready         : 200
orders assigned      : 200
orders delivered     : 200
offer accepts        : 200
location pings sent  : 2400
dispatch samples     : 200
avg dispatch latency : 1.058s
p95 dispatch latency : 1.087s
failed assignments   : 0
duplicate assignments: 0
capacity violations  : 0
```

Database state after that run (queried directly):

| Check | Value |
|---|---|
| Orders DELIVERED | 200/200 |
| Double assignments | **0** |
| `active_load` / `reserved_capacity` | **0 / 0** |
| `OFFER_CREATED` → `RIDER_ASSIGNED` → `RIDER_SLOT_RELEASED` | 200 → 200 → 200 |
| `BATCH_ATTACHED` pairs | 62 |

---

## Testing

```bash
go test ./...          # unit + integration + concurrency
go test -race ./...    # with the race detector
```

Unit tests are pure (state machine, Haversine, ETA, HMAC verification, request
validation, capacity arithmetic, delay classification).

Integration and concurrency tests connect to PostgreSQL and Redis and **skip
cleanly when unavailable**. Point them at a stack with `DATABASE_URL` and
`REDIS_ADDR`.

Concurrency scenarios covered
(`tests/concurrency/dispatch_race_test.go`):

1. Multiple workers dispatch the same order → one assignment.
2. Two orders race for one rider with capacity 1 → one wins.
3. Two riders accept the same offer → one wins.
4. Accept after expiry → rejected, capacity released.
5. Duplicate expiry jobs → released exactly once.
6. Parallel dispatch never exceeds rider capacity.
7. Concurrent accepts by the same rider are idempotent.
8. Delivering an order frees the rider's capacity slot.

---

## Deployment

### Option A — single image (PostgreSQL + Redis + API + worker in ONE container)

For platforms that deploy one container (a PaaS or a single VM). No managed
database or Redis service is required.

```bash
docker build -f Dockerfile.allinone -t tomato-allinone .
docker run -d -p 8080:8080 \
  -e JWT_SECRET="a-long-random-secret" \
  -v tomato-data:/data \
  tomato-allinone
```

or

```bash
docker compose -f docker-compose.allinone.yml up --build
```

Everything is inside the container: PostgreSQL, Redis, the API and the
dispatch worker. The supervisor (`cmd/allinone`) starts each dependency in
order, waits for it to be ready, then runs the API and worker and forwards
shutdown signals.

Environment: see [`.env.allinone.example`](.env.allinone.example). Only
`JWT_SECRET` is required (no default — the container refuses to start without
it, so a leaked image cannot be used to forge tokens). Data lives in `/data`;
mount a volume there to survive restarts.

> Note: the single-container image runs Postgres as the `postgres` user inside
> the container and requires a writable `/data`. It is meant for convenience
> deploys; the split setup below remains the production-shaped option.

### Option B — multi-container (the production-shaped setup)

```bash
docker compose up --build
```

Services: `postgres`, `redis`, `api`, `worker`. The Dockerfile is multi-stage,
ships a minimal Alpine runtime and runs as a non-root user.

### Configuration

See [`.env.example`](.env.example). Notable variables:

| Variable | Default | Meaning |
|---|---|---|
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | Webhook HMAC secret |
| `PAYMENT_WEBHOOK_TOLERANCE` | `5m` | Replay window |
| `ENABLE_EVAL_ENDPOINTS` | `false` | Enables `/api/eval/actors` |
| `DISPATCH_RADIUS_METERS` | `5000` | Rider search radius |
| `OFFER_TIMEOUT` | `30s` | Offer validity |
| `RIDER_OFFLINE_TIMEOUT` | `60s` | Silence before offline |
| `ETA_AVERAGE_SPEED_KMH` | `20` | ETA speed assumption |
| `DISPATCH_WORKER_CONCURRENCY` | `20` | Asynq concurrency |
| `BATCH_ENABLED` | `true` | 2-order route batching |

Startup validates required configuration and fails fast.

### Health

- `GET /health` — process liveness.
- `GET /ready` — PostgreSQL and Redis reachability.

---

## Walkthrough answers

**How do you prevent double assignment?**
Single-transaction row locking (`orders` → `riders` → `delivery_offers`), a
conditional `UPDATE ... WHERE assigned_rider_id IS NULL`, and partial unique
indexes on `delivery_offers(order_id)` for PENDING and ACCEPTED states. Dispatch
jobs are idempotent, so redelivery is a no-op.

**What happens when a rider accepts after the timeout?**
The accept path checks `expires_at > now()` inside its own transaction, under
the offer row lock. If expired, it marks the offer EXPIRED, releases the
reserved capacity, and **commits that cleanup** before returning `409
OFFER_EXPIRED`. The delayed expiry job is only an optimization; correctness
never depends on it firing.

**How do location writes scale?**
Redis-only hot path: one pipelined `GEOADD` + hash + `last_seen` per ping, then
the SSE payload is published using the data already in hand. PostgreSQL is
touched on a sampled 30s flush at most. Offline detection is done at candidate
selection time against `last_seen`, not by a sweeper.

**What happens if Redis goes down after an order becomes READY?**
The READY transition and its dispatch job are written in one transaction to
`dispatch_outbox`. The relay retries until the job reaches Redis. Nothing is
lost; dispatch is delayed, not dropped.

**What happens if two workers process the same dispatch job?**
`Dispatch()` is a no-op when the order already has an assignment or a live
offer, and `TryReserve` re-checks everything under row locks. Only one
reservation can succeed.

**What happens if the payment provider sends the same webhook multiple times?**
`provider_event_id` is `UNIQUE`. The insert happens first; a conflict returns
`200` with no state change. Signature and timestamp checks reject forgeries and
replays outside the 5-minute window.

**How do you guarantee a rider cannot accept more orders than capacity?**
Pending offers reserve capacity (`reserved_capacity +1` at creation). Acceptance
converts the reservation to `active_load` in the same statement that resolves
the offer. Every mutation is guarded by `active_load + reserved_capacity <
capacity` under the rider row lock, and a `CHECK` constraint backstops it.

---

## Limitations / future work

- **ETA is straight-line**, not traffic-aware or routing-aware.
- **Batching is same-restaurant only.** A companion order must share the
  primary's restaurant and its drop-off must be within
  `BATCH_MAX_DETOUR_METERS` of the primary drop-off. Cross-restaurant pickup
  chains are not attempted.
- **Rate limiting is per-process** (in-memory token bucket). A multi-replica
  deployment would move it to Redis. Defaults are set high enough not to
  throttle the evaluation workload.
- **One city.** Keys and queries are city-scoped but there is no city registry.
- **No scheduled jobs** for orders stuck in READY beyond dispatch retries
  (12 attempts with backoff, then an operator/`/api/admin/metrics` view).
- **`location_history` sampling** is schema-ready but not yet written by the
  ingester.
- **Support is deterministic** by design. An optional LLM adapter could be
  added, but all factual statements must still come from tool results.

---

## Project layout

```
tomato/
├── cmd/api                 HTTP server + SSE
├── cmd/worker              outbox relay + asynq workers
├── internal/
│   ├── config              env config + validation
│   ├── database            pgx pool, migrations, transactions
│   ├── cache               Redis wrapper, key layout, TTLs
│   ├── auth                JWT, bcrypt, roles
│   ├── middleware          request-id, logging, RBAC, limits
│   ├── common              error envelope, geo, strict JSON decode
│   ├── orders              state machine, idempotent create, transitions
│   ├── riders              GPS ingest, offer accept/reject
│   ├── dispatch            candidates, reserve/expire, outbox, tasks
│   ├── payments            HMAC webhook, idempotent processing
│   ├── tracking            SSE hub, ETA, publishers
│   ├── support             tool-call answers, delay classifier
│   └── eval                /api/eval/actors
├── migrations/             SQL schema
├── api/openapi.yaml        OpenAPI 3.0 spec
├── scripts/simulator.go    load simulator
├── tests/                  integration + concurrency
├── Dockerfile
├── docker-compose.yml
└── Makefile
```
