-- The blackhole sink drops every row.
CREATE TEMPORARY TABLE sink (j STRING) WITH ('connector' = 'blackhole');

-- R1 Read every event, no field and no CAST
INSERT INTO sink SELECT j FROM bluesky;
