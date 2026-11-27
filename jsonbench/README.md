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

`v` is `PARSE_JSON(j)`. Flink 2.3 has no `CAST` from VARIANT, so the detour through JSON text is its only way to a typed value. Every VARIANT setup pays for `PARSE_JSON` in every query. The benchmark does not cover a VARIANT that was parsed once and stored.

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

Apple M5 Max with 18 cores and 36 GB, with other apps closed and almost no swapping during the run. Batch mode on a local cluster in one JVM, parallelism 18, `-Xmx6g`. Flink 2.3.0 from Maven Central, and the Flink 2.4 snapshot from the Apache snapshots repository, built from `release-2.4` at commit `937347e`. JDK 17. 9,999,994 events in 18 parts, 4.8 GB in total. Best of 3 runs. All five setups returned the same rows.

| Query        | 2.3-string | 2.3-variant-detour | 2.4-string | 2.4-variant-cast | 2.4-variant-detour |
|--------------|------------|--------------------|------------|------------------|--------------------|
| Q1, 1 field  | 3.29 s     | 3.91 s             | 4.35 s     | 2.15 s           | 4.99 s             |
| Q2, 4 fields | 7.68 s     | 12.62 s            | 9.44 s     | 2.83 s           | 16.44 s            |
| Q3, 5 fields | 18.94 s    | 18.76 s            | 10.56 s    | 2.18 s           | 16.76 s            |
| Q4, 5 fields | 7.74 s     | 10.57 s            | 7.87 s     | 2.01 s           | 12.51 s            |
| Q5, 5 fields | 7.70 s     | 10.71 s            | 7.16 s     | 2.03 s           | 12.81 s            |
| Total        | 45.35 s    | 56.56 s            | 39.39 s    | 11.21 s          | 63.52 s            |

On 2.4, `CAST` on a VARIANT ran all five queries in 11.21 s, against 39.39 s for `JSON_VALUE`. That is 3.5 times faster in this run. Two more runs of the two 2.4 setups gave 38.41 s against 11.56 s, and 35.80 s against 11.27 s, so 3.3 and 3.2 times. `CAST` stays at 2.0 to 2.8 s per query, however many fields the query reads. `JSON_VALUE` takes 4.4 s for one field and 7.2 to 10.6 s for four or five.

Compare setups on the same version. The step from `2.3-string` to `2.4-string` is not a VARIANT effect. Flink 2.4 also made `JSON_VALUE` share one parse per row, see [FLINK-39638](https://issues.apache.org/jira/browse/FLINK-39638).

The `JSON_VALUE` side varies more between runs, up to about 10% in total. The `CAST` side stays within about 3%. An earlier run, on the same laptop while it was swapping, measured 2.7 times. Run on a quiet machine, the `release-2.4` build from that run takes the same time for `CAST` as the current one, so the difference came from the machine.
