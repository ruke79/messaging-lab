-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- Chapters 8 and 11: the two kinds of query, which is the difference that separates
-- ksqlDB from a database with a SQL prompt.
--
-- A push query subscribes to a change. It has no natural end, so every one below is
-- given a LIMIT to make it terminate; without one it runs until you stop it.
-- A pull query reads what is in a materialized table right now and returns. It is only
-- possible against a TABLE that ksqlDB materialized itself, which is why the pull
-- queries here name revenue_by_product and never orders_enriched.

SET 'auto.offset.reset' = 'earliest';

-- Push: the last few line items as they arrive.
SELECT product_id, order_id, quantity, amount, currency
FROM orders_enriched
EMIT CHANGES
LIMIT 5;

-- Push: only the expensive ones. A filter on a stream costs nothing to maintain --
-- there is no state behind it.
SELECT product_id, amount, currency, country
FROM orders_enriched
WHERE high_value = true
EMIT CHANGES
LIMIT 5;

-- Push: every update to the running total, including the intermediate ones. This is
-- the same table the pull query below reads, seen as a changelog instead of as rows.
SELECT product_id, product_name, line_items, revenue_usd
FROM revenue_by_product
EMIT CHANGES
LIMIT 5;

-- Pull: the current state, no subscription, returns immediately.
SELECT product_id, product_name, line_items, units, revenue_usd
FROM revenue_by_product;

-- Pull against one key. This is the interactive query from chapter 4 of the Streams
-- half, reached over SQL rather than over an HTTP handler you wrote yourself.
SELECT product_id, product_name, revenue_usd
FROM revenue_by_product
WHERE product_id = 'OLJCESPC7Z';

-- Pull against a windowed table needs the window as well as the key, because the key
-- of a windowed table is the pair.
SELECT product_id, WINDOWSTART, WINDOWEND, line_items, revenue_usd
FROM revenue_per_minute
WHERE product_id = 'OLJCESPC7Z';
