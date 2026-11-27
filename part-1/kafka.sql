-- Queries from part 1, "3x Faster Queries on Semi-Structured Data with VARIANT", that need Kafka.
-- They need Kafka on localhost:9092 and the Kafka connector jar, and they create their topics, so start on fresh topics:
--   ./bin/sql-client.sh --jar flink-sql-connector-kafka-<version>.jar -i setup.sql -f part-1/kafka.sql

SET 'table.dml-sync' = 'true';

-- Three Ways to Hold JSON. The order arrives as JSON text, and the json format reads it into a ROW.

CREATE TABLE orders_as_text (js STRING) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'orders',
  'properties.bootstrap.servers' = 'localhost:9092',
  'format'                       = 'raw'
);

INSERT INTO orders_as_text VALUES ('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}');

CREATE TABLE orders_from_json (
  type     STRING,
  customer ROW<name STRING, id INT>,
  items    ARRAY<STRING>,
  total    DECIMAL(10, 2)
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'orders',
  'properties.bootstrap.servers' = 'localhost:9092',
  'scan.startup.mode'            = 'earliest-offset',
  'scan.bounded.mode'            = 'latest-offset',
  'format'                       = 'json'
);

SELECT * FROM orders_from_json;

-- Reading and Writing VARIANT in Kafka. The same TIMESTAMP goes to one topic as JSON and to another as the Variant binary encoding.

CREATE TEMPORARY VIEW timed_events AS
SELECT event_id, CAST(event_time AS VARIANT) AS t
FROM events_as_text;

CREATE TABLE times_json (
  t VARIANT
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'times-json',
  'properties.bootstrap.servers' = 'localhost:9092',
  'scan.startup.mode'            = 'earliest-offset',
  'scan.bounded.mode'            = 'latest-offset',
  'format'                       = 'raw',
  'raw.variant-encoding'         = 'json'
);

CREATE TABLE times_binary (
  t VARIANT
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'times-binary',
  'properties.bootstrap.servers' = 'localhost:9092',
  'scan.startup.mode'            = 'earliest-offset',
  'scan.bounded.mode'            = 'latest-offset',
  'format'                       = 'raw',
  'raw.variant-encoding'         = 'binary'
);

INSERT INTO times_json   SELECT t FROM timed_events WHERE event_id = 1;
INSERT INTO times_binary SELECT t FROM timed_events WHERE event_id = 1;

-- Only the binary topic gives the TIMESTAMP back. The JSON topic holds a string, so TRY_CAST returns NULL.
SELECT 'json' AS encoding, t, TRY_CAST(t AS TIMESTAMP(3)) AS event_time FROM times_json
UNION ALL
SELECT 'binary', t, TRY_CAST(t AS TIMESTAMP(3)) FROM times_binary;

-- What the JSON topic holds: a JSON document, here a string.
CREATE TABLE times_json_text (msg STRING) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'times-json',
  'properties.bootstrap.servers' = 'localhost:9092',
  'scan.startup.mode'            = 'earliest-offset',
  'scan.bounded.mode'            = 'latest-offset',
  'format'                       = 'raw'
);

SELECT msg FROM times_json_text;
