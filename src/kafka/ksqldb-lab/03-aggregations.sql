-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- Chapter 11: aggregations, windows, and the two kinds of query.
--
-- An aggregation always returns a TABLE, never a stream, because the result of COUNT
-- has to live somewhere that can be updated when the next record arrives. That state
-- store is what makes a pull query possible.

SET 'auto.offset.reset' = 'earliest';

-- Unwindowed: one row per product, updated forever. This is the SQL spelling of
-- groupByKey().aggregate() in the stateful lab, down to the changelog topic behind it.
CREATE TABLE IF NOT EXISTS revenue_by_product
WITH (KAFKA_TOPIC = 'orders.revenue.by-product.sql', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    product_id,
    COUNT(*)                       AS line_items,
    SUM(quantity)                  AS units,
    SUM(usd_amount)                AS revenue_usd,
    LATEST_BY_OFFSET(product_name) AS product_name,
    LATEST_BY_OFFSET(category)     AS category
FROM orders_usd
GROUP BY product_id
EMIT CHANGES;

-- Windowed: one row per product per minute. The key is now composite -- the product id
-- and the window bounds -- which is why a pull query against this table has to name a
-- window as well as a key.
--
-- GRACE PERIOD is not optional in spirit even though it is in syntax: without it, a
-- record that arrives out of order after the window has closed is silently dropped.
CREATE TABLE IF NOT EXISTS revenue_per_minute
WITH (KAFKA_TOPIC = 'orders.revenue.per-minute.sql', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    product_id,
    COUNT(*)        AS line_items,
    SUM(usd_amount) AS revenue_usd
FROM orders_usd
WINDOW TUMBLING (SIZE 1 MINUTE, GRACE PERIOD 10 SECONDS)
GROUP BY product_id
EMIT CHANGES;

-- A session window is bounded by silence rather than by the clock: it grows for as
-- long as the country keeps ordering and ends 30 seconds after it stops.
CREATE TABLE IF NOT EXISTS sessions_by_country
WITH (KAFKA_TOPIC = 'orders.sessions.sql', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    country,
    COUNT(*)        AS line_items,
    SUM(usd_amount) AS revenue_usd
FROM orders_usd
WINDOW SESSION (30 SECONDS, GRACE PERIOD 10 SECONDS)
GROUP BY country
EMIT CHANGES;

SHOW TABLES;
SHOW QUERIES;
