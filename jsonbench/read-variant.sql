-- The blackhole sink drops every row.
CREATE TEMPORARY TABLE sink (v VARIANT) WITH ('connector' = 'blackhole');

-- R1 Read every event, no field and no CAST
INSERT INTO sink SELECT v FROM bluesky;
