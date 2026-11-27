-- The events as JSON text, one record per event.
CREATE TABLE bluesky_raw (j STRING) WITH (
  'connector' = 'kafka',
  'topic' = 'jsonbench-text',
  'properties.bootstrap.servers' = '${bootstrap}',
  'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw'
);
