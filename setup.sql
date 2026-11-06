-- Session setup for the examples. Start the SQL client with: ./bin/sql-client.sh -i setup.sql

-- Every query runs in streaming mode, like a job that reads a Kafka topic.
SET 'execution.runtime-mode' = 'streaming';
-- Prints results the way the posts show them.
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.display.max-column-width' = '120';

-- Four restaurant events as JSON text, each with an id and a timestamp.
CREATE TEMPORARY VIEW events_as_text AS
SELECT * FROM (VALUES
  (1, TIMESTAMP '2026-10-25 12:00:00.000', '{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}'),
  (2, TIMESTAMP '2026-10-25 12:05:00.000', '{"type":"review","customer":{"id":7,"name":"Alice"},"item":"Pizza","stars":5}'),
  (3, TIMESTAMP '2026-10-25 12:10:00.000', '{"type":"order","customer":{"name":"Bob","id":9},"items":["Sushi"],"total":18.00,"coupon":null}'),
  (4, TIMESTAMP '2026-10-25 12:15:00.000', '{"type":"promotion","code":"FALL2026","item":"Burger","discount":0.15}')
) AS t(event_id, event_time, js);
