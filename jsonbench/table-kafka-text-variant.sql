-- The same JSON text records, which the raw format parses into a VARIANT column.
CREATE TABLE bluesky_raw (v VARIANT) WITH (
  'connector' = 'kafka',
  'topic' = 'jsonbench-text',
  'properties.bootstrap.servers' = '${bootstrap}',
  'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw',
  'raw.variant-encoding' = 'json'
);
