-- Queries from part 1, "Querying Semi-Structured Data in Flink SQL with VARIANT".
-- The Kafka section. It needs Kafka on localhost:9092 and the Kafka connector jar, on fresh topics:
--   ./bin/sql-client.sh --jar flink-sql-connector-kafka-<version>.jar -i setup.sql -f part-1/kafka.sql

CREATE TEMPORARY VIEW restaurant_events AS
SELECT event_id, event_time, PARSE_JSON(js) AS event
FROM events_as_text;

CREATE TEMPORARY VIEW timed_events AS
SELECT event_id, CAST(event_time AS VARIANT) AS t
FROM restaurant_events;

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

SET 'table.dml-sync' = 'true';
INSERT INTO times_json   SELECT t FROM timed_events WHERE event_id = 1;
INSERT INTO times_binary SELECT t FROM timed_events WHERE event_id = 1;

SELECT 'json' AS encoding, t, TRY_CAST(t AS TIMESTAMP(3)) AS event_time FROM times_json
UNION ALL
SELECT 'binary', t, TRY_CAST(t AS TIMESTAMP(3)) FROM times_binary;

CREATE TABLE times_json_text (msg STRING) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'times-json',
  'properties.bootstrap.servers' = 'localhost:9092',
  'scan.startup.mode'            = 'earliest-offset',
  'scan.bounded.mode'            = 'latest-offset',
  'format'                       = 'raw'
);
SELECT msg FROM times_json_text;
