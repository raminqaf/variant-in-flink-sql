# JSONBench: VARIANT against JSON strings

This benchmark measures how fast Flink SQL reads typed fields out of JSON. One way is `JSON_VALUE` on a JSON string, the other is `PARSE_JSON` followed by `CAST` on a VARIANT. It uses the data and the five queries of [JSONBench](https://github.com/ClickHouse/JSONBench) by ClickHouse: 10 million Bluesky events.

## What it measures

Every setup reads newline-delimited JSON files as one STRING column `j` and parses it inside the query. Only the way a field is read differs:

| Setup                | Flink | Reads a field with                                        |
|----------------------|-------|-----------------------------------------------------------|
| `2.3-string`         | 2.3.0 | `JSON_VALUE(j, '$.commit.collection')`                    |
| `2.3-variant-detour` | 2.3.0 | `JSON_VALUE(JSON_STRING(v['commit']['collection']), '$')` |
| `2.4-string`         | 2.4   | `JSON_VALUE(j, '$.commit.collection')`                    |
| `2.4-variant-cast`   | 2.4   | `CAST(v['commit']['collection'] AS STRING)`               |
| `2.4-variant-detour` | 2.4   | the same detour as on 2.3                                 |

`v` is `PARSE_JSON(j)`. Flink 2.3 has no `CAST` from VARIANT, so the detour through JSON text is its only way to a typed value. Every VARIANT setup pays for `PARSE_JSON` in every query. A VARIANT that was parsed once and stored is the next section.

The JSONBench rules we kept: five fixed queries, three runs per query, loading not timed, and no flattening of the JSON at load time. JSONBench also drops the OS caches before each query. These runs don't, so all numbers are hot runs.

## Run it

You need a JDK 17, Maven, Python 3 and GNU split. On macOS, `brew install coreutils` provides GNU split. On macOS the scripts find the JDK 17 themselves. On Linux they use `JAVA_HOME` if it points to a JDK 17 or later, and `BENCH_JAVA_HOME` overrides both. Until Flink 2.4.0 is released, Maven gets the 2.4 jars from the Apache snapshots repository.

```sh
bash prepare_data.sh 10 18 ~/bench-10m                 # 10 files = 10M events, 18 parts = one per core
bash bench_all.sh ~/bench-10m/parts ~/results-10m 3    # 3 runs per query
```

Once 2.4.0 is out, pass `2.4.0` as the fourth argument of `bench_all.sh`. Try 1 file first as a smoke test. At 1M events each query takes 1 to 4 s, which is too short to compare.

`bench_all.sh` runs each setup in a fresh JVM and ends with `summarize.py`. It first checks that all setups returned the same rows, then prints the best run per query. `gen_queries.py` writes the query and view files from `queries.template.sql`.

`prepare_data.sh` drops lines that are not valid JSON. 3 of the first 10M events hold a raw line break inside a string, so each arrives as two broken lines. `JSON_VALUE` reads them as NULL, while `PARSE_JSON` fails the job.

## A VARIANT parsed once and stored

`bench_stored.sh` measures the case the setups above leave out: the events were parsed into VARIANT once, at load time, and every query reads the stored VARIANT. The filesystem connector splits files at line breaks, and VARIANT bytes contain line breaks. So `StoredBench` stores each event as a framed record, a 4-byte length followed by the bytes, and reads the files with its own reader.

| Setup                   | Reads                                    | Reads a field with                          |
|-------------------------|------------------------------------------|---------------------------------------------|
| `2.4-string`            | JSON lines, filesystem connector         | `JSON_VALUE(j, '$.commit.collection')`      |
| `2.4-variant-cast`      | JSON lines, filesystem connector         | `CAST(v['commit']['collection'] AS STRING)` |
| `framed-string`         | framed JSON text, `StoredBench`          | `JSON_VALUE(j, '$.commit.collection')`      |
| `framed-variant-cast`   | framed JSON text, `StoredBench`          | `CAST(v['commit']['collection'] AS STRING)` |
| `framed-stored-variant` | framed VARIANT bytes, `StoredBench`      | `CAST(v['commit']['collection'] AS STRING)` |

In the first four setups `v` is `PARSE_JSON(j)`, as above. The first two repeat the published run. The two `framed-` text setups show what the reader itself costs. `framed-stored-variant` skips `PARSE_JSON`, because the stored bytes are what `PARSE_JSON` built at load time.

```sh
bash bench_stored.sh ~/bench-10m    # downloads, splits and frames the data first if they are missing
```

The run keeps the Mac awake with `caffeinate`, and writes `run.log` and `summary.txt` to `~/bench-10m/results-stored-<date>-<time>`. The log also shows the machine, the swap in use and the busiest processes at the start.

## Reading from Kafka

`bench_kafka.sh` reads the events from Kafka, where every event is one record. A stored VARIANT then needs no custom reader: the `raw` format reads its bytes with `'raw.variant-encoding' = 'binary'`.

| Setup                  | Reads                                   | Reads a field with                          |
|------------------------|-----------------------------------------|---------------------------------------------|
| `2.4-string`           | JSON lines, filesystem connector        | `JSON_VALUE(j, '$.commit.collection')`      |
| `2.4-variant-cast`     | JSON lines, filesystem connector        | `CAST(v['commit']['collection'] AS STRING)` |
| `kafka-string`         | JSON text topic, `raw` as `STRING`      | `JSON_VALUE(j, '$.commit.collection')`      |
| `kafka-variant-cast`   | JSON text topic, `raw` as `STRING`      | `CAST(v['commit']['collection'] AS STRING)` |
| `kafka-format-variant` | JSON text topic, `raw` as `VARIANT`     | `CAST(v['commit']['collection'] AS STRING)` |
| `kafka-stored-variant` | VARIANT topic, `raw` with binary bytes  | `CAST(v['commit']['collection'] AS STRING)` |

In `kafka-variant-cast` the query runs `PARSE_JSON(j)`. In `kafka-format-variant` the `raw` format parses the JSON while it reads the record. `kafka-stored-variant` parses nothing, because `load-kafka.sql` stored what `PARSE_JSON` built. The table definitions are in the `table-kafka-*.sql` files.

Each Kafka setup also runs R1 after Q5. R1 writes every event to a `blackhole` sink, which drops it: `INSERT INTO sink SELECT v FROM bluesky`, or `SELECT j` in `kafka-string`. It reads no field and casts nothing, so it times reading alone. In `kafka-stored-variant` that is only reading the stored bytes. `summarize.py` prints R1 below the total of Q1 to Q5. The statements are in the `read-*.sql` files.

```sh
bash bench_kafka.sh ~/bench-10m    # downloads Kafka, starts a broker and loads both topics first if needed
```

The script runs one Kafka broker in KRaft mode with its data in `~/bench-10m/kafka`, and stops it at the end. Each topic has one partition per part, so each of the 18 readers reads one partition. The load checks that both topics hold every event and that the partitions are even. The Kafka setups use the same Flink jars as the file setups, plus the Kafka connector from the `kafka` Maven profile.

## Our results

All runs used an Apple M5 Max with 18 cores and 36 GB, in batch mode on a local cluster in one JVM, with parallelism 18, `-Xmx6g` and JDK 17.0.19. Flink 2.4 is the nightly snapshot of `release-2.4` from 26 November 2026, at commit `a008d6f`. The data is 9,999,994 events in 18 parts, 4.9 GB in total. Each number is the best of 3 runs. In every run, all setups returned the same rows.

### JSON string against VARIANT

This run is the one behind the chart in the post. It comes from the first two setups of `bench_kafka.sh`.

| Query        | 2.4-string | 2.4-variant-cast |
|--------------|------------|------------------|
| Q1, 1 field  | 3.70 s     | 1.81 s           |
| Q2, 4 fields | 8.85 s     | 2.60 s           |
| Q3, 5 fields | 8.70 s     | 1.94 s           |
| Q4, 5 fields | 8.19 s     | 1.84 s           |
| Q5, 5 fields | 8.34 s     | 1.83 s           |
| Total        | 37.78 s    | 10.02 s          |
| R1, no field | 0.78 s     | 1.69 s           |

On 2.4, `CAST` on a VARIANT ran the five queries in 10.02 s, against 37.78 s for `JSON_VALUE`. That is 3.8 times faster. The same two setups in the other two runs that day gave 35.15 s against 9.97 s, and 38.84 s against 10.10 s, so 3.5 and 3.8 times. `CAST` stays at 1.8 to 2.6 s per query, however many fields the query reads. `JSON_VALUE` takes 3.7 s for one field and 8.2 to 8.9 s for four or five.

R1 reads every event and no field. Reading the JSON text takes 0.78 s, and running `PARSE_JSON` on every event takes 1.69 s. So the parse costs about 0.9 s per query, a third to half of each `VARIANT` query.

The `JSON_VALUE` side varies more between runs, about 10% in total. The `CAST` side stays within about 1%. The JDK matters too: on JDK 11 the same nightly took 54.65 s for `JSON_VALUE` and 11.08 s for `CAST`. That's why the bench scripts run on a JDK 17.

### A VARIANT parsed once and stored

From `bench_stored.sh`. All three setups read framed files with the same reader.

| Query        | framed-string | framed-variant-cast | framed-stored-variant |
|--------------|---------------|---------------------|-----------------------|
| Q1, 1 field  | 4.44 s        | 1.62 s              | 1.06 s                |
| Q2, 4 fields | 8.77 s        | 2.34 s              | 1.62 s                |
| Q3, 5 fields | 7.78 s        | 1.64 s              | 1.05 s                |
| Q4, 5 fields | 7.50 s        | 1.60 s              | 0.92 s                |
| Q5, 5 fields | 7.42 s        | 1.64 s              | 0.81 s                |
| Total        | 35.91 s       | 8.83 s              | 5.47 s                |
| R1, no field | 0.53 s        | 1.43 s              | 0.53 s                |

Reading the stored VARIANT skips `PARSE_JSON`. The five queries took 5.47 s, against 8.83 s with `PARSE_JSON` in every query and 35.91 s with `JSON_VALUE`. So a stored VARIANT was 1.6 times faster than parsing in every query, and 6.6 times faster than `JSON_VALUE`. R1 shows where the time goes: reading the stored bytes takes 0.53 s, as long as reading the text, while parsing every event takes 1.43 s.

### Reading from Kafka

From `bench_kafka.sh`, with one local broker.

| Query        | kafka-string | kafka-variant-cast | kafka-format-variant | kafka-stored-variant |
|--------------|--------------|--------------------|----------------------|----------------------|
| Q1, 1 field  | 5.85 s       | 6.04 s             | 6.19 s               | 5.94 s               |
| Q2, 4 fields | 9.57 s       | 6.67 s             | 6.90 s               | 6.29 s               |
| Q3, 5 fields | 7.08 s       | 6.03 s             | 6.14 s               | 5.92 s               |
| Q4, 5 fields | 6.73 s       | 5.94 s             | 5.93 s               | 5.87 s               |
| Q5, 5 fields | 6.78 s       | 6.03 s             | 5.91 s               | 5.71 s               |
| Total        | 36.01 s      | 30.71 s            | 31.07 s              | 29.73 s              |
| R1, no field | 5.74 s       | 5.84 s             | 5.74 s               | 5.57 s               |

From Kafka, every setup spends most of its time reading the topic. R1 takes 5.6 to 5.8 s in every setup, so the five queries spend about 28 s just reading. The stored VARIANT was 1.2 times faster than `JSON_VALUE`, 29.73 s against 36.01 s. Parsing the JSON in the `raw` format or with `PARSE_JSON` in the query cost about the same.

### Flink 2.3 against 2.4

An earlier run on 6 November ran all five setups of `bench_all.sh`, with the 2.4 snapshot built from `release-2.4` at commit `937347e`:

| Query        | 2.3-string | 2.3-variant-detour | 2.4-string | 2.4-variant-cast | 2.4-variant-detour |
|--------------|------------|--------------------|------------|------------------|--------------------|
| Q1, 1 field  | 3.29 s     | 3.91 s             | 4.35 s     | 2.15 s           | 4.99 s             |
| Q2, 4 fields | 7.68 s     | 12.62 s            | 9.44 s     | 2.83 s           | 16.44 s            |
| Q3, 5 fields | 18.94 s    | 18.76 s            | 10.56 s    | 2.18 s           | 16.76 s            |
| Q4, 5 fields | 7.74 s     | 10.57 s            | 7.87 s     | 2.01 s           | 12.51 s            |
| Q5, 5 fields | 7.70 s     | 10.71 s            | 7.16 s     | 2.03 s           | 12.81 s            |
| Total        | 45.35 s    | 56.56 s            | 39.39 s    | 11.21 s          | 63.52 s            |

Compare setups on the same version. The step from `2.3-string` to `2.4-string` is not a VARIANT effect. Flink 2.4 also made `JSON_VALUE` calls on the same string share one parse, see [FLINK-39638](https://issues.apache.org/jira/browse/FLINK-39638).
