-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- Chapter 12: the queries a headless ksqlDB server runs, and the only queries it will
-- ever run. Used by compose.kafka-ksqldb-headless.yaml.
--
-- Two constraints that do not apply in interactive mode:
--
--   * There is nothing to type into, so every statement has to be here, in dependency
--     order, and each one has to be unconditional. IF NOT EXISTS is still allowed and
--     still worth using: a restart replays the whole file.
--   * There are no push queries. A SELECT ... EMIT CHANGES with no CREATE in front of
--     it has nowhere to send its output and is rejected at startup.

SET 'auto.offset.reset' = 'earliest';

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
) WITH (KAFKA_TOPIC = 'orders.enriched', VALUE_FORMAT = 'JSON');

CREATE TABLE IF NOT EXISTS product_catalog (
    product_id VARCHAR PRIMARY KEY,
    name       VARCHAR,
    category   VARCHAR
) WITH (KAFKA_TOPIC = 'products', VALUE_FORMAT = 'JSON');

CREATE STREAM IF NOT EXISTS orders_catalogued_headless
WITH (KAFKA_TOPIC = 'orders.catalogued.headless', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    o.product_id                        AS product_id,
    o.order_id                          AS order_id,
    o.amount                            AS amount,
    COALESCE(c.name, 'unknown product') AS product_name
FROM orders_enriched o
LEFT JOIN product_catalog c ON o.product_id = c.product_id
EMIT CHANGES;

CREATE TABLE IF NOT EXISTS revenue_by_product_headless
WITH (KAFKA_TOPIC = 'orders.revenue.headless', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    product_id,
    COUNT(*)                       AS line_items,
    SUM(amount)                    AS revenue,
    LATEST_BY_OFFSET(product_name) AS product_name
FROM orders_catalogued_headless
GROUP BY product_id
EMIT CHANGES;
