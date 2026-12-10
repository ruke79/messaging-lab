-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- Chapters 10 and 11: reshaping and joining.
--
-- Everything below is one record at a time. No aggregation, no window, no state beyond
-- the tables being joined against -- which is why these queries start producing output
-- immediately rather than when a window closes.

SET 'auto.offset.reset' = 'earliest';

-- A derived stream is a persistent query: CREATE STREAM ... AS SELECT starts a Kafka
-- Streams application inside the ksqlDB server, and it keeps running after the CLI
-- disconnects. Dropping the stream is what stops it.
CREATE STREAM IF NOT EXISTS orders_catalogued
WITH (KAFKA_TOPIC = 'orders.catalogued', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    o.product_id                          AS product_id,
    o.order_id                            AS order_id,
    o.quantity                            AS quantity,
    o.amount                              AS amount,
    o.currency                            AS currency,
    -- A left join keeps the line item even when the catalog has no row for it, so a
    -- product added to the shop before the catalog is seeded still appears. An inner
    -- join would drop it silently, which is the worse failure of the two: the data is
    -- simply missing and nothing says so.
    COALESCE(c.name, 'unknown product')   AS product_name,
    COALESCE(c.category, 'uncategorised') AS category,
    CASE
        WHEN o.amount >= 500 THEN 'high'
        WHEN o.amount >= 100 THEN 'medium'
        ELSE 'low'
    END                                   AS value_band,
    UCASE(o.country)                      AS country
FROM orders_enriched o
LEFT JOIN product_catalog c ON o.product_id = c.product_id
EMIT CHANGES;

-- Converting to a common currency needs the rate table, which is keyed by currency
-- code rather than by product id. A stream can only be joined to a table on the
-- table's key, so the stream has to be repartitioned onto that key first -- the SQL
-- equivalent of selectKey followed by a repartition topic in the DSL, and it costs
-- exactly the same round trip through Kafka.
CREATE STREAM IF NOT EXISTS orders_by_currency
WITH (KAFKA_TOPIC = 'orders.by-currency', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    product_id,
    order_id,
    quantity,
    amount,
    currency,
    product_name,
    category,
    country,
    value_band
FROM orders_catalogued
PARTITION BY currency
EMIT CHANGES;

CREATE STREAM IF NOT EXISTS orders_usd
WITH (KAFKA_TOPIC = 'orders.usd', VALUE_FORMAT = 'JSON', PARTITIONS = 3) AS
SELECT
    o.product_id                          AS product_id,
    o.order_id                            AS order_id,
    o.quantity                            AS quantity,
    o.amount                              AS amount,
    o.currency                            AS currency,
    o.product_name                        AS product_name,
    o.category                            AS category,
    o.country                             AS country,
    o.value_band                          AS value_band,
    CAST(o.amount * r.usd_rate AS DOUBLE) AS usd_amount
FROM orders_by_currency o
INNER JOIN currency_rates r ON o.currency = r.code
EMIT CHANGES;

SHOW QUERIES;
