-- Queries from part 1, "Querying Semi-Structured Data in Flink SQL with VARIANT", in the order of the post.
-- Start the SQL client with ../setup.sql first: ./bin/sql-client.sh -i setup.sql
-- Statements marked "Fails on purpose" show an error the post explains.

-- Four Restaurant Events: reading JSON text with JSON_VALUE

SELECT event_id,
       JSON_VALUE(js, '$.type')          AS type,
       JSON_VALUE(js, '$.customer.name') AS customer,
       JSON_VALUE(js, '$.total')         AS total
FROM events_as_text;

-- How Do I Turn JSON into a VARIANT?

CREATE TEMPORARY VIEW restaurant_events AS
SELECT event_id, event_time, PARSE_JSON(js) AS event
FROM events_as_text;

SELECT event_id, event FROM restaurant_events;

-- How Do I Read a Field?

SELECT event_id,
       event['type']             AS type,
       event['customer']['name'] AS customer,
       event['items'][1]         AS first_item,
       event['total']            AS total
FROM restaurant_events;

SELECT (event).customer.name AS customer FROM restaurant_events WHERE event_id = 1;

SELECT TYPEOF(event_id)       AS event_id,
       TYPEOF(event['type'])  AS type,
       TYPEOF(event['total']) AS total
FROM restaurant_events WHERE event_id = 1;

-- How Do I Get a Typed Value Out?

SELECT SUM(CAST(event['total'] AS DECIMAL(10, 2))) AS revenue
FROM restaurant_events
WHERE CAST(event['type'] AS STRING) = 'order';

SELECT event_id, CAST(event['customer'] AS ROW<name STRING, id INT>) AS customer
FROM restaurant_events WHERE event_id IN (1, 2, 3);

-- Fails on purpose.
SELECT CAST(event AS ROW<type STRING, code STRING, phone STRING>) AS r
FROM restaurant_events WHERE event_id = 4;

SELECT TRY_CAST(event AS ROW<type STRING, code STRING, phone STRING>) AS r
FROM restaurant_events WHERE event_id = 4;

-- What Can a VARIANT Value Cast To? The first of these prints the same value twice.

SELECT PARSE_JSON(js) AS v, TYPEOF(PARSE_JSON(js)['stars']) AS stars_type
FROM (VALUES ('{"stars":5}'), ('{"stars":"5"}')) AS t(js);

SELECT JSON_STRING(PARSE_JSON(js)['stars']) AS stars_json
FROM (VALUES ('{"stars":5}'), ('{"stars":"5"}')) AS t(js);

SELECT CAST(PARSE_JSON(js)['stars'] AS INT) AS stars FROM (VALUES ('{"stars":5}')) AS t(js);

-- Fails on purpose.
SELECT CAST(PARSE_JSON(js)['stars'] AS INT) AS stars FROM (VALUES ('{"stars":"5"}')) AS t(js);

SELECT CAST(CAST(PARSE_JSON(js)['stars'] AS STRING) AS INT) AS stars FROM (VALUES ('{"stars":"5"}')) AS t(js);

SELECT CAST(event['customer']['id'] AS BIGINT) AS id_bigint,
       CAST(event['total'] AS DOUBLE)          AS total_double,
       TRY_CAST(event['total'] AS INT)         AS total_int
FROM restaurant_events WHERE event_id = 1;

-- Fails on purpose.
SELECT CAST(event['total'] AS INT) AS total_int FROM restaurant_events WHERE event_id = 1;

-- How Do I Migrate My JSON Queries?

SELECT JSON_VALUE(js, '$.customer.name')                  AS a1,
       CAST(PARSE_JSON(js)['customer']['name'] AS STRING) AS a2,
       JSON_VALUE(js, '$.total' RETURNING DECIMAL(10, 2)) AS b1,
       CAST(PARSE_JSON(js)['total'] AS DECIMAL(10, 2))    AS b2,
       JSON_QUERY(js, '$.items')                          AS c1,
       JSON_STRING(PARSE_JSON(js)['items'])               AS c2
FROM events_as_text WHERE event_id = 1;

SELECT JSON_EXISTS(js, '$.coupon') AS exists_in_json, PARSE_JSON(js)['coupon'] IS NOT NULL AS not_null_in_variant
FROM events_as_text WHERE event_id = 3;

SELECT JSON_VALUE(js, '$.stars' RETURNING INT) AS stars FROM (VALUES ('{"stars":"5"}')) AS t(js);

SELECT JSON_VALUE(js, '$.a') AS a, TRY_PARSE_JSON(js) AS v FROM (VALUES ('{"a":')) AS t(js);

-- Fails on purpose.
SELECT PARSE_JSON(js) AS v FROM (VALUES ('{"a":')) AS t(js);

-- How Do I Query XML?

SELECT CAST(o['order']['customer']['name'] AS STRING)              AS customer,
       CAST(o['order']['item'][1] AS STRING)                       AS first_item,
       CAST(CAST(o['order']['total'] AS STRING) AS DECIMAL(10, 2)) AS total
FROM (
  SELECT PARSE_XML('<order id="5"><customer><name>Dana</name><id>11</id></customer><item>Burger</item><item>Fries</item><total>12.50</total></order>') AS o
);

-- What Can't I Do with a VARIANT?

-- Fails on purpose.
SELECT event['customer'] AS customer, COUNT(*) AS events
FROM restaurant_events
GROUP BY event['customer'];

-- Fails on purpose.
SELECT event_id FROM restaurant_events WHERE event['type'] = 'order';

SELECT CAST(event['customer']['name'] AS STRING) AS customer, COUNT(*) AS events
FROM restaurant_events
GROUP BY CAST(event['customer']['name'] AS STRING);

SELECT event_id,
       event['coupon'] IS NULL                 AS coupon_is_null,
       CAST(event['coupon'] AS STRING) IS NULL AS coupon_as_string_is_null,
       event['tip'] IS NULL                    AS tip_is_null
FROM restaurant_events WHERE event_id = 3;

SELECT event_id,
       event['coupon'] IS NOT NULL AND CAST(event['coupon'] AS STRING) IS NULL AS coupon_is_json_null,
       CAST(event['total'] AS STRING) AS total_as_string
FROM restaurant_events;

-- How Do I Cast Typed Columns to a VARIANT?

CREATE TEMPORARY VIEW enriched_events AS
SELECT
  event_id,
  CAST(CAST(ROW(event_id, event_time) AS ROW<event_id INT, event_time TIMESTAMP(3)>) AS VARIANT) AS via_cast,
  PARSE_JSON(JSON_OBJECT('event_id' VALUE event_id, 'event_time' VALUE event_time))              AS via_json
FROM restaurant_events;

SELECT event_id, via_cast FROM enriched_events WHERE event_id = 1;

SELECT CAST(ROW(event_id, event_time) AS VARIANT) AS unnamed FROM restaurant_events WHERE event_id = 1;

SELECT TRY_CAST(via_cast['event_time'] AS TIMESTAMP(3)) AS via_cast,
       TRY_CAST(via_json['event_time'] AS TIMESTAMP(3)) AS via_json
FROM enriched_events WHERE event_id = 1;
