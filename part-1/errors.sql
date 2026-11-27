-- Queries from part 1, "3x Faster Queries on Semi-Structured Data with VARIANT".
-- Each statement here fails on purpose, with the error shown above it.
-- The SQL client stops a file at the first error, so paste them one at a time.

-- How to Read Fields of a VARIANT. The dot form needs parentheses around the VARIANT.

-- Fails with: ValidationException: SQL validation failed. From line 1, column 8 to line 1, column 17: Table 'v.customer' not found
SELECT v.customer.name AS customer
FROM (VALUES (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}'))) AS t(v);

-- Casting VARIANT Fields to Flink SQL Types. The object lacks name.

-- Fails with: TableRuntimeException: Cannot cast the VARIANT object to ROW<`name` STRING, `id` INT> because the field 'name' is not present in the VARIANT.
SELECT CAST(PARSE_JSON('{"id":7}') AS ROW<name STRING, id INT>) AS customer;

-- Casting Rules. v is the paid order from the table in the post.

-- Fails with: TableRuntimeException: Cannot cast a VARIANT BOOLEAN value to INTEGER. A VARIANT cast does not change the type of the stored value, so cast it to its own type first and then convert with a regular cast.
SELECT CAST(v['paid'] AS INT) AS paid
FROM (VALUES (PARSE_JSON('{"type":"order","paid":true,"customer":{"id":3000000000},"total":24.50}'))) AS t(v);

-- Fails with: TableRuntimeException: Casting the VARIANT value 3000000000 to INTEGER overflowed.
SELECT CAST(v['customer']['id'] AS INT) AS customer_id
FROM (VALUES (PARSE_JSON('{"type":"order","paid":true,"customer":{"id":3000000000},"total":24.50}'))) AS t(v);

-- Fails with: TableRuntimeException: Casting the VARIANT value 24.5 to INTEGER would lose precision. Cast it to a type that holds the value exactly first, then narrow if needed.
SELECT CAST(v['total'] AS INT) AS total
FROM (VALUES (PARSE_JSON('{"type":"order","paid":true,"customer":{"id":3000000000},"total":24.50}'))) AS t(v);

-- Limits of VARIANT

-- Fails with: ValidationException: Column 'customer' of type VARIANT cannot be used as a grouping key, because the type has no equality. Cast the value to a comparable type first.
SELECT v['customer'] AS customer, COUNT(*) AS events
FROM (VALUES
  (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}')),
  (PARSE_JSON('{"type":"review","customer":{"id":7,"name":"Alice"},"item":"Pizza","stars":5}'))
) AS t(v)
GROUP BY v['customer'];

-- Fails with: ValidationException: SQL validation failed. From line 3, column 7 to line 3, column 25: Cannot apply '=' to arguments of type '<VARIANT> = <CHAR(5)>'. Supported form(s): '<COMPARABLE_TYPE> = <COMPARABLE_TYPE>'
SELECT v['total'] AS total
FROM (VALUES (PARSE_JSON('{"type":"order","customer":{"name":"Alice","id":7},"items":["Pizza","Pasta"],"total":24.50}'))) AS t(v)
WHERE v['type'] = 'order';

-- Fails with: ValidationException: Invalid primary key 'PK_customer'. Column 'customer' of type VARIANT has no equality.
CREATE TABLE customer_events (
  customer VARIANT,
  events   BIGINT,
  PRIMARY KEY (customer) NOT ENFORCED
) WITH (
  'connector' = 'blackhole'
);
