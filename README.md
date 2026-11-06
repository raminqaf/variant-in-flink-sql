# VARIANT in Flink SQL

Examples for a blog series about the VARIANT type in Apache Flink SQL. A VARIANT holds semi-structured data such as JSON in a binary form, so Flink reads a field without parsing text again.

| Path         | What it holds                                                                                                                                             |
|--------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `part-1/`    | `queries.sql` runs every working query of part 1 in post order. `errors.sql` holds the queries that fail on purpose. `kafka.sql` holds the Kafka section. |
| `setup.sql`  | Session settings and the four restaurant events the posts use, as JSON text.                                                                              |
| `jsonbench/` | The benchmark behind the speedup: reading JSON fields with `JSON_VALUE`, against `PARSE_JSON` and `CAST`.                                                 |

Each post gets its own folder with its queries. To run all working queries of part 1 at once:

```sh
./bin/sql-client.sh -i setup.sql -f part-1/queries.sql
```

The SQL client stops a file at the first error, so the queries that fail on purpose are in `part-1/errors.sql`, to paste one at a time.

## Get a Flink 2.4 SQL prompt

The examples need Flink 2.4 and a JDK 17. Flink 2.4.0 is not released yet, so build the `release-2.4` branch. The build takes a while.

```sh
git clone --branch release-2.4 https://github.com/apache/flink.git
cd flink
./mvnw clean package -DskipTests -Djdk17 -Pjava17-target
```

Start a local cluster, then the SQL client with the setup file:

```sh
cd build-target
./bin/start-cluster.sh
./bin/sql-client.sh -i /path/to/variant-in-flink-sql/setup.sql
```

If you haven't run Flink locally before, see [Local installation](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/getting-started/local_installation/) and the [SQL client](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sqlclient/) docs.

`setup.sql` turns on streaming mode and the tableau result mode, so results print the way the posts show them. It also creates the view `events_as_text`, which holds the four events as JSON text:

```sql
SELECT event_id, js FROM events_as_text;
```
