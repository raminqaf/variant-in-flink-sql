-- Queries from part 1, "3x Faster Queries on Semi-Structured Data with VARIANT".
-- Every statement here succeeds, in the order of the post. Run them all with:
--   ./bin/sql-client.sh -i setup.sql -f part-1/queries.sql
-- The statements that fail on purpose are in errors.sql. The orders_from_json table and the Kafka section are in kafka.sql.

-- Three Ways to Hold JSON

SELECT JSON_VALUE(js, '$.total') AS total
FROM (VALUES ('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}')) AS t(js);

SELECT PARSE_JSON(js)['total'] AS total
FROM (VALUES ('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}')) AS t(js);

-- How to Read Fields of a VARIANT

SELECT v['type']             AS type,
       v['customer']['name'] AS customer,
       v['items'][1]         AS first_item,
       v['total']            AS total
FROM (VALUES
  (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}')),
  (PARSE_JSON('{"type":"review","customer":{"id":7,"name":"Alice"},"item":"Pizza","stars":5}'))
) AS t(v);

SELECT (v).customer.name AS customer
FROM (VALUES (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}'))) AS t(v);

SELECT TYPEOF(v['type'])  AS type,
       TYPEOF(v['total']) AS total
FROM (VALUES (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}'))) AS t(v);

-- Casting VARIANT Fields to Flink SQL Types

SELECT SUM(CAST(v['total'] AS DECIMAL(10, 2))) AS revenue
FROM (VALUES
  (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}')),
  (PARSE_JSON('{"type":"review","customer":{"id":7,"name":"Alice"},"item":"Pizza","stars":5}'))
) AS t(v)
WHERE CAST(v['type'] AS STRING) = 'order';

SELECT CAST(PARSE_JSON('{"id":7,"name":"Alice"}') AS ROW<name STRING, id INT>) AS customer;

-- The object lacks name, so CAST fails, see errors.sql, and TRY_CAST returns NULL.
SELECT TRY_CAST(PARSE_JSON('{"id":7}') AS ROW<name STRING, id INT>) AS customer;

-- Casting Rules. v is the paid order from the table in the post.

SELECT CAST(CAST(v['paid'] AS BOOLEAN) AS INT) AS paid,
       CAST(v['customer']['id'] AS BIGINT)     AS customer_id,
       CAST(v['total'] AS DOUBLE)              AS total_double,
       TRY_CAST(v['total'] AS INT)             AS total_int
FROM (VALUES (PARSE_JSON('{"type":"order","paid":true,"customer":{"id":3000000000},"total":24.50}'))) AS t(v);

-- Casting Flink SQL Types to VARIANT

SELECT CAST(7 AS VARIANT)                                AS id,
       CAST(TIMESTAMP '2026-10-25 12:00:00' AS VARIANT) AS event_time,
       CAST(ARRAY['Pizza', 'Pasta'] AS VARIANT)          AS items;

-- Migrating JSON String Queries to VARIANT. Each pair of columns gives the same value.

SELECT JSON_VALUE(js, '$.customer.name')                  AS name_from_string,
       CAST(PARSE_JSON(js)['customer']['name'] AS STRING) AS name_from_variant,
       JSON_VALUE(js, '$.total' RETURNING DECIMAL(10, 2)) AS total_from_string,
       CAST(PARSE_JSON(js)['total'] AS DECIMAL(10, 2))    AS total_from_variant,
       JSON_QUERY(js, '$.items')                          AS items_from_string,
       JSON_STRING(PARSE_JSON(js)['items'])               AS items_from_variant
FROM (VALUES ('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}')) AS t(js);

SELECT js,
       JSON_EXISTS(js, '$.coupon')          AS exists_in_string,
       PARSE_JSON(js)['coupon'] IS NOT NULL AS not_null_in_variant
FROM (VALUES
  ('{"total":24.50}'),
  ('{"total":24.50,"coupon":null}'),
  ('{"total":24.50,"coupon":"FALL2026"}')
) AS t(js);

-- Querying XML

SELECT CAST(o['order']['customer']['name'] AS STRING)              AS customer,
       CAST(o['order']['item'][1] AS STRING)                       AS first_item,
       CAST(CAST(o['order']['total'] AS STRING) AS DECIMAL(10, 2)) AS total
FROM (
  SELECT PARSE_XML('<order id="5"><customer><name>Dana</name><id>11</id></customer><item>Burger</item><item>Fries</item><total>12.50</total></order>') AS o
);

-- Limits of VARIANT. Both columns print 1, but the first stores a TINYINT and the second a BIGINT.

SELECT PARSE_JSON('1') AS parsed, CAST(CAST(1 AS BIGINT) AS VARIANT) AS cast_from_bigint;

SELECT CAST(v['customer']['name'] AS STRING) AS customer, COUNT(*) AS events
FROM (VALUES
  (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}')),
  (PARSE_JSON('{"type":"review","customer":{"id":7,"name":"Alice"},"item":"Pizza","stars":5}'))
) AS t(v)
GROUP BY CAST(v['customer']['name'] AS STRING);
