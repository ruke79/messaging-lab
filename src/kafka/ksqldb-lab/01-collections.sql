-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- Chapters 8 and 10: collections.
--
-- A ksqlDB collection is a Kafka topic plus a schema plus a decision about semantics.
-- The decision is the interesting part, and it is the same one chapter 2 of the Kafka
-- Streams half asks you to make: is a record a fact, or is it an update?
--
--   STREAM -> insert semantics. Every line item happened; a later one does not replace
--             an earlier one. Unbounded, append-only, no state.
--   TABLE  -> update semantics. Only the latest row per key matters. Materialized into
--             a state store, and therefore queryable.
--
-- Both read a topic that already exists. Neither creates or copies data: a source
-- collection is a reading of a topic, not a new one.

SET 'auto.offset.reset' = 'earliest';

-- The stream the Kafka Streams lab writes. The KEY column names the record key rather
-- than a field in the value: product_id is the partitioning key, which is what makes
-- the join in 02-enrichment.sql legal.
CREATE STREAM IF NOT EXISTS orders_enriched (
    product_id  VARCHAR KEY,
    order_id    VARCHAR,
    quantity    INT,
    unit_price  DOUBLE,
    amount      DOUBLE,
    currency    VARCHAR,
    country     VARCHAR,
    state       VARCHAR,
    city        VARCHAR,
    tracking_id VARCHAR,
    high_value  BOOLEAN
) WITH (
    KAFKA_TOPIC = 'orders.enriched',
    VALUE_FORMAT = 'JSON'
);

-- The catalog, as a table: the seeder writes one row per product and a tombstone
-- deletes one, which is exactly the changelog semantics a TABLE expects.
CREATE TABLE IF NOT EXISTS product_catalog (
    product_id VARCHAR PRIMARY KEY,
    name       VARCHAR,
    category   VARCHAR
) WITH (
    KAFKA_TOPIC = 'products',
    VALUE_FORMAT = 'JSON'
);

-- Small, and needed in full by every query that converts a currency. In Kafka Streams
-- this would be a GlobalKTable; ksqlDB has no separate type for it, and a TABLE with
-- one partition behaves the same way.
CREATE TABLE IF NOT EXISTS currency_rates (
    code     VARCHAR PRIMARY KEY,
    usd_rate DOUBLE
) WITH (
    KAFKA_TOPIC = 'currency-rates',
    VALUE_FORMAT = 'JSON'
);

SHOW STREAMS;
SHOW TABLES;

DESCRIBE orders_enriched;
DESCRIBE product_catalog;
