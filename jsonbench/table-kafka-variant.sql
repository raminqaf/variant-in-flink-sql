-- The events as stored VARIANT bytes, the metadata followed by the value, one record per event.
CREATE TABLE bluesky_raw (v VARIANT) WITH (
  'connector' = 'kafka',
  'topic' = 'jsonbench-variant',
  'properties.bootstrap.servers' = '${bootstrap}',
  'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset',
  'format' = 'raw',
  'raw.variant-encoding' = 'binary'
);
