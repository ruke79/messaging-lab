-- SPDX-License-Identifier: Apache-2.0

-- The producer writes an order and its outbox row in one transaction. Nothing is
-- published from the request path, so a crash before publishing loses nothing:
-- the row is still here for the dispatcher to pick up.
CREATE TABLE orders (
    order_id     TEXT PRIMARY KEY,
    customer_id  TEXT        NOT NULL,
    amount_units BIGINT      NOT NULL,
    currency     TEXT        NOT NULL,
    state        TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE outbox (
    message_id   TEXT PRIMARY KEY,
    routing_key  TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    priority     SMALLINT    NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;

-- Consumers record what they have already handled, because a redelivery after a
-- retry or a rebalance is normal rather than exceptional.
CREATE TABLE processed_message (
    message_id   TEXT PRIMARY KEY,
    consumer     TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE accounting_entry (
    order_id     TEXT PRIMARY KEY,
    amount_units BIGINT      NOT NULL,
    currency     TEXT        NOT NULL,
    recorded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
