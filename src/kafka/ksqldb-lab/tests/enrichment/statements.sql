-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- The statements under test. ksql-test-runner builds this topology, feeds it
-- input.json and compares what comes out against output.json. No broker is involved,
-- which is what makes this runnable in CI.

CREATE STREAM orders_enriched (
    product_id  VARCHAR KEY,
    order_id    VARCHAR,
    quantity    INT,
    amount      DOUBLE,
    currency    VARCHAR,
    country     VARCHAR,
    high_value  BOOLEAN
) WITH (KAFKA_TOPIC = 'orders.enriched', VALUE_FORMAT = 'JSON');

CREATE TABLE product_catalog (
    product_id VARCHAR PRIMARY KEY,
    name       VARCHAR,
    category   VARCHAR
) WITH (KAFKA_TOPIC = 'products', VALUE_FORMAT = 'JSON');

CREATE STREAM orders_catalogued
WITH (KAFKA_TOPIC = 'orders.catalogued', VALUE_FORMAT = 'JSON') AS
SELECT
    o.product_id                          AS product_id,
    o.order_id                            AS order_id,
    o.amount                              AS amount,
    COALESCE(c.name, 'unknown product')   AS product_name,
    CASE
        WHEN o.amount >= 500 THEN 'high'
        WHEN o.amount >= 100 THEN 'medium'
        ELSE 'low'
    END                                   AS value_band
FROM orders_enriched o
LEFT JOIN product_catalog c ON o.product_id = c.product_id
EMIT CHANGES;
