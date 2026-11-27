# VARIANT in Flink SQL

Examples for a blog series about the VARIANT type in Apache Flink SQL. A VARIANT holds semi-structured data such as JSON in a binary form, so Flink reads a field without parsing text again.

| Path         | What it holds                                                                                                                                                       |
|--------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `part-1/`    | `queries.sql` runs every working query of part 1 in post order. `errors.sql` holds the queries that fail on purpose. `kafka.sql` holds the queries that need Kafka. |
| `setup.sql`  | Session settings, and the view `events_as_text` with four restaurant events as JSON text.                                                                           |
| `jsonbench/` | The benchmark behind the speedup: reading JSON fields with `JSON_VALUE`, against `PARSE_JSON` and `CAST`.                                                           |

Each post gets its own folder with its queries. To run all working queries of part 1 at once:

```sh
./bin/sql-client.sh -i setup.sql -f part-1/queries.sql
```

The SQL client stops a file at the first error, so the queries that fail on purpose are in `part-1/errors.sql`, to paste one at a time.

`part-1/kafka.sql` also needs Kafka on `localhost:9092` and the Kafka SQL connector. We ran it with version 5.1.0-2.3 of the connector, the one for Flink 2.3, which works with 2.4:

```sh
./bin/sql-client.sh --jar flink-sql-connector-kafka-5.1.0-2.3.jar -i setup.sql -f part-1/kafka.sql
```

We ran all three files on the `release-2.4` nightly of 26 November 2026.

## Get a Flink 2.4 SQL prompt

The examples need Flink 2.4 and a JDK 17. Flink 2.4.0 is not released yet, so build the `release-2.4` branch. The build takes a while.

```sh
git clone --branch release-2.4 https://github.com/apache/flink.git
cd flink
./mvnw clean package -DskipTests
```

Start a local cluster, then the SQL client with the setup file:

```sh
cd build-target
./bin/start-cluster.sh
./bin/sql-client.sh -i /path/to/variant-in-flink-sql/setup.sql
```

If you haven't run Flink locally before, see [Local installation](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/getting-started/local_installation/) and the [SQL client](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/sqlclient/) docs.

`setup.sql` turns on streaming mode and the tableau result mode, so results print the way the posts show them. The posts leave out the `op` column where every row is an insert. It also creates the view `events_as_text`, which holds four restaurant events as JSON text:

```sql
SELECT event_id, js FROM events_as_text;
```

## License

The SQL, the code and the docs in this repository are licensed under the [Apache License 2.0](LICENSE).

The five JSONBench queries are the exception. `jsonbench/queries.template.sql` and the `jsonbench/queries-*.sql` files made from it are adapted from [JSONBench](https://github.com/ClickHouse/JSONBench) by ClickHouse, so they stay under its license, [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). The Bluesky events are not part of this repository. `jsonbench/prepare_data.sh` downloads them from JSONBench.
