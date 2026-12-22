-- Tomato core schema.
-- Money is always integer minor units. All timestamps are timestamptz UTC.
-- Constraints here are the second line of defence behind application locking.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ---------------------------------------------------------------------------
-- users
-- ---------------------------------------------------------------------------
CREATE TABLE users (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email         TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT users_role_valid CHECK (role IN ('customer','restaurant','rider','admin')),
    CONSTRAINT users_email_lower CHECK (email = lower(email))
);

CREATE UNIQUE INDEX users_email_key ON users (email);

-- ---------------------------------------------------------------------------
-- restaurants
-- ---------------------------------------------------------------------------
CREATE TABLE restaurants (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name       TEXT NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL,
    longitude  DOUBLE PRECISION NOT NULL,
    city_id    TEXT NOT NULL DEFAULT 'blr',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT restaurants_lat_range CHECK (latitude  >= -90  AND latitude  <= 90),
    CONSTRAINT restaurants_lng_range CHECK (longitude >= -180 AND longitude <= 180)
);

CREATE UNIQUE INDEX restaurants_user_id_key ON restaurants (user_id);

-- ---------------------------------------------------------------------------
-- riders
-- capacity invariant: active_load + reserved_capacity <= capacity
-- active_load     = accepted, not-yet-delivered orders
-- reserved_capacity = pending offers (each reserves exactly one slot)
-- ---------------------------------------------------------------------------
CREATE TABLE riders (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id            UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    capacity           INTEGER NOT NULL DEFAULT 2,
    active_load        INTEGER NOT NULL DEFAULT 0,
    reserved_capacity  INTEGER NOT NULL DEFAULT 0,
    status             TEXT NOT NULL DEFAULT 'offline',
    city_id            TEXT NOT NULL DEFAULT 'blr',
    last_seen_at       TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT riders_user_id_key UNIQUE (user_id),
    CONSTRAINT riders_capacity_positive CHECK (capacity > 0),
    CONSTRAINT riders_load_non_negative CHECK (active_load >= 0),
    CONSTRAINT riders_reserved_non_negative CHECK (reserved_capacity >= 0),
    -- Defence in depth: application enforces this under row lock,
    -- the CHECK makes an overflow impossible even with a bug.
    CONSTRAINT riders_capacity_respected CHECK (active_load + reserved_capacity <= capacity),
    CONSTRAINT riders_status_valid CHECK (status IN ('offline','online','busy'))
);

CREATE INDEX riders_status_idx ON riders (status);
CREATE INDEX riders_last_seen_idx ON riders (last_seen_at);

-- ---------------------------------------------------------------------------
-- orders
-- ---------------------------------------------------------------------------
CREATE TABLE orders (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id          UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    restaurant_id        UUID NOT NULL REFERENCES restaurants(id) ON DELETE RESTRICT,
    status               TEXT NOT NULL DEFAULT 'PLACED',
    total                INTEGER NOT NULL,
    delivery_latitude    DOUBLE PRECISION NOT NULL,
    delivery_longitude   DOUBLE PRECISION NOT NULL,
    assigned_rider_id    UUID REFERENCES riders(id) ON DELETE RESTRICT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT orders_total_non_negative CHECK (total >= 0),
    CONSTRAINT orders_lat_range CHECK (delivery_latitude  >= -90  AND delivery_latitude  <= 90),
    CONSTRAINT orders_lng_range CHECK (delivery_longitude >= -180 AND delivery_longitude <= 180),
    CONSTRAINT orders_status_valid CHECK (
        status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')
    )
);

CREATE INDEX orders_customer_id_idx   ON orders (customer_id);
CREATE INDEX orders_restaurant_id_idx ON orders (restaurant_id);
CREATE INDEX orders_status_idx        ON orders (status);
CREATE INDEX orders_assigned_rider_idx ON orders (assigned_rider_id) WHERE assigned_rider_id IS NOT NULL;
CREATE INDEX orders_created_at_idx    ON orders (created_at DESC);

-- Assignment is a single column on the order row, so an order can never hold two
-- riders structurally. The real hard stop on double assignment is
-- delivery_offers_one_accepted_key below, plus the row-locked assignment tx.
-- This index keeps "who is assigned" lookups cheap.
CREATE INDEX orders_assigned_lookup_idx ON orders (assigned_rider_id, status)
    WHERE assigned_rider_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- order_items
-- ---------------------------------------------------------------------------
CREATE TABLE order_items (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id    UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    quantity    INTEGER NOT NULL,
    unit_price  INTEGER NOT NULL,
    CONSTRAINT order_items_quantity_positive CHECK (quantity > 0),
    CONSTRAINT order_items_price_non_negative CHECK (unit_price >= 0)
);

CREATE INDEX order_items_order_id_idx ON order_items (order_id);

-- ---------------------------------------------------------------------------
-- payments
-- provider_event_id is the idempotency key for webhook delivery.
-- ---------------------------------------------------------------------------
CREATE TABLE payments (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id          UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    provider_event_id TEXT NOT NULL,
    amount            INTEGER NOT NULL,
    status            TEXT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT payments_amount_positive CHECK (amount > 0),
    CONSTRAINT payments_status_valid CHECK (status IN ('SUCCEEDED','FAILED')),
    CONSTRAINT payments_provider_event_id_key UNIQUE (provider_event_id)
);

CREATE INDEX payments_order_id_idx ON payments (order_id);

-- At most one successful payment may ever drive order acceptance.
CREATE UNIQUE INDEX payments_one_success_per_order
    ON payments (order_id)
    WHERE status = 'SUCCEEDED';

-- ---------------------------------------------------------------------------
-- idempotency_keys
-- ---------------------------------------------------------------------------
CREATE TABLE idempotency_keys (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id   UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    key           TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    response_body JSONB,
    status_code   INTEGER NOT NULL DEFAULT 200,
    order_id      UUID REFERENCES orders(id) ON DELETE SET NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at    TIMESTAMPTZ NOT NULL,

    CONSTRAINT idempotency_keys_unique UNIQUE (customer_id, key)
);

CREATE INDEX idempotency_keys_expires_idx ON idempotency_keys (expires_at);

-- ---------------------------------------------------------------------------
-- delivery_offers
-- A PENDING offer reserves one unit of rider capacity.
-- ---------------------------------------------------------------------------
CREATE TABLE delivery_offers (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id      UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id      UUID NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    status        TEXT NOT NULL DEFAULT 'PENDING',
    expires_at    TIMESTAMPTZ NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    responded_at  TIMESTAMPTZ,

    CONSTRAINT delivery_offers_status_valid CHECK (status IN ('PENDING','ACCEPTED','REJECTED','EXPIRED')),
    -- An offer must be answered before or at its deadline; never extend it silently.
    CONSTRAINT delivery_offers_expiry_future CHECK (expires_at > created_at)
);

CREATE INDEX delivery_offers_rider_status_idx ON delivery_offers (rider_id, status);
CREATE INDEX delivery_offers_order_status_idx ON delivery_offers (order_id, status);
CREATE INDEX delivery_offers_expiry_idx ON delivery_offers (expires_at)
    WHERE status = 'PENDING';

-- Hard stop: at most one live offer per order.
CREATE UNIQUE INDEX delivery_offers_one_pending_key
    ON delivery_offers (order_id)
    WHERE status = 'PENDING';

-- Hard stop: at most one accepted offer (i.e. assignment) per order.
CREATE UNIQUE INDEX delivery_offers_one_accepted_key
    ON delivery_offers (order_id)
    WHERE status = 'ACCEPTED';

-- Do not re-offer the same order to the same rider.
CREATE UNIQUE INDEX delivery_offers_order_rider_key
    ON delivery_offers (order_id, rider_id);

-- ---------------------------------------------------------------------------
-- order_events (audit timeline; drives support + delay classification)
-- ---------------------------------------------------------------------------
CREATE TABLE order_events (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id   UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    metadata   JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX order_events_order_id_idx ON order_events (order_id, created_at);

-- ---------------------------------------------------------------------------
-- dispatch_outbox
-- Written in the same transaction as the state change that needs dispatch.
-- A relay drains this into the job queue, so a Redis outage cannot lose work.
-- ---------------------------------------------------------------------------
CREATE TABLE dispatch_outbox (
    id            BIGSERIAL PRIMARY KEY,
    topic         TEXT NOT NULL,
    payload       JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    dispatched_at TIMESTAMPTZ,
    attempts      INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX dispatch_outbox_pending_idx ON dispatch_outbox (id)
    WHERE dispatched_at IS NULL;

-- ---------------------------------------------------------------------------
-- location_history (sampled; hot path never writes here)
-- ---------------------------------------------------------------------------
CREATE TABLE location_history (
    id         BIGSERIAL PRIMARY KEY,
    rider_id   UUID NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    latitude   DOUBLE PRECISION NOT NULL,
    longitude  DOUBLE PRECISION NOT NULL,
    speed      DOUBLE PRECISION,
    heading    DOUBLE PRECISION,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX location_history_rider_time_idx ON location_history (rider_id, recorded_at DESC);
