-- Fills the two topics of bench_kafka.sh from the parts. Each writer reads one part, and the
-- fixed partitioner sends each writer to one partition, so every partition holds one part.
CREATE TABLE bluesky_files (j STRING) WITH (
  'connector' = 'filesystem',
  'path' = 'file://${parts}',
  'format' = 'raw'
);
CREATE TABLE text_topic (j STRING) WITH (
  'connector' = 'kafka',
  'topic' = 'jsonbench-text',
  'properties.bootstrap.servers' = '${bootstrap}',
  'sink.partitioner' = 'fixed',
  'format' = 'raw'
);
CREATE TABLE variant_topic (v VARIANT) WITH (
  'connector' = 'kafka',
  'topic' = 'jsonbench-variant',
  'properties.bootstrap.servers' = '${bootstrap}',
  'sink.partitioner' = 'fixed',
  'format' = 'raw',
  'raw.variant-encoding' = 'binary'
);
INSERT INTO text_topic SELECT j FROM bluesky_files;
-- PARSE_JSON builds the bytes the stored setup reads, the same bytes every VARIANT query builds.
INSERT INTO variant_topic SELECT PARSE_JSON(j) FROM bluesky_files;
