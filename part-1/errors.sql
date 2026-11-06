-- Queries from part 1, "Querying Semi-Structured Data in Flink SQL with VARIANT".
-- Each statement here fails on purpose, with the error shown above it.
-- The SQL client stops a file at the first error, so paste them one at a time.
-- In a new session started with -i setup.sql, create the view first:

CREATE TEMPORARY VIEW restaurant_events AS
SELECT event_id, event_time, PARSE_JSON(js) AS event
FROM events_as_text;

-- How Do I Read a Field?

-- Fails with: ValidationException: SQL validation failed. From line 2, column 8 to line 2, column 12: Table 'event' not found
SELECT event.customer AS customer FROM restaurant_events WHERE event_id = 1;

-- How Do I Get a Typed Value Out?

-- Fails with: TableRuntimeException: Cannot cast the VARIANT object to ROW<`type` STRING, `code` STRING, `phone` STRING> because the field 'phone' is not present in the VARIANT.
SELECT CAST(event AS ROW<type STRING, code STRING, phone STRING>) AS r
FROM restaurant_events WHERE event_id = 4;

-- What Can a VARIANT Value Cast To? The first query prints the same value twice.

-- Fails with: TableRuntimeException: Cannot cast a VARIANT STRING value to INTEGER. A VARIANT cast does not change the type of the stored value, so cast it to its own type first and then convert with a regular cast.
SELECT CAST(PARSE_JSON(js)['stars'] AS INT) AS stars FROM (VALUES ('{"stars":"5"}')) AS t(js);

-- Fails with: TableRuntimeException: Casting the VARIANT value 24.5 to INTEGER would lose precision. Cast it to a type that holds the value exactly first, then narrow if needed.
SELECT CAST(event['total'] AS INT) AS total_int FROM restaurant_events WHERE event_id = 1;

-- How Do I Migrate My JSON String Queries to VARIANT?

-- Fails with: JsonEOFException: Unexpected end-of-input within/between Object entries at [Source: UNKNOWN; line: 1, column: 6]
SELECT PARSE_JSON(js) AS v FROM (VALUES ('{"a":')) AS t(js);

-- What Can't I Do with a VARIANT?

-- Fails with: ValidationException: Column 'customer' of type VARIANT cannot be used as a grouping key, because the type has no equality. Cast the value to a comparable type first.
SELECT event['customer'] AS customer, COUNT(*) AS events
FROM restaurant_events
GROUP BY event['customer'];

-- Fails with: ValidationException: SQL validation failed. From line 2, column 46 to line 2, column 68: Cannot apply '=' to arguments of type '<VARIANT> = <CHAR(5)>'. Supported form(s): '<COMPARABLE_TYPE> = <COMPARABLE_TYPE>'
SELECT event_id FROM restaurant_events WHERE event['type'] = 'order';

-- Fails with: ValidationException: Invalid primary key 'PK_customer'. Column 'customer' of type VARIANT has no equality.
CREATE TABLE customer_events (
  customer VARIANT,
  events   BIGINT,
  PRIMARY KEY (customer) NOT ENFORCED
) WITH (
  'connector' = 'blackhole'
);
