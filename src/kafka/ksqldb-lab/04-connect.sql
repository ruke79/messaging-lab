-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- Chapter 9: data integration.
--
-- Kafka Connect moves data between Kafka and everything else, and ksqlDB can drive it
-- with SQL instead of with REST calls. The server in this lab runs Connect embedded --
-- one process, one configuration file (connect.properties), no separate cluster.
--
-- Embedded is the right mode for a lab and the wrong one for production, for a reason
-- worth stating plainly: a connector that dies takes its worker with it, and here the
-- worker is also the SQL engine running every persistent query.
--
-- The sink below writes to a file, because a file is the one external system this demo
-- is guaranteed to have. A JDBC or Elasticsearch connector is configured the same way;
-- only the class name and the connection properties change.

CREATE SINK CONNECTOR IF NOT EXISTS orders_to_file WITH (
    'connector.class' = 'org.apache.kafka.connect.file.FileStreamSinkConnector',
    'tasks.max'       = '1',
    'topics'          = 'orders.usd',
    -- Inside the container, under a path the ksqlDB user owns. A mounted volume
    -- would be owned by root and the task would fail with "Couldn't find or create
    -- file" while the connector itself still reported RUNNING -- the connector and its
    -- tasks have separate states, and only DESCRIBE CONNECTOR shows the second one.
    'file'            = '/tmp/orders-usd.txt',
    -- The converter is what turns a Kafka record into the connector's idea of a row.
    -- The lab's topics are schemaless JSON, so the JSON converter has to be told not to
    -- expect an envelope with a schema in it.
    'key.converter'   = 'org.apache.kafka.connect.storage.StringConverter',
    'value.converter' = 'org.apache.kafka.connect.json.JsonConverter',
    'value.converter.schemas.enable' = 'false'
);

SHOW CONNECTORS;
DESCRIBE CONNECTOR orders_to_file;
