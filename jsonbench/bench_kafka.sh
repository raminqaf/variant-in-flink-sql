#!/bin/bash
# Compares reading the JSONBench events from Kafka as JSON text and as stored VARIANT bytes.
#   bash bench_kafka.sh <work-dir> [tries] [flink-version]
# Fills in what <work-dir> lacks: the JSONBench files and parts, Apache Kafka, the two topics and the Flink jars.
# Runs a local broker for the run and stops it at the end. Loading is not timed.
# Results and run.log go to <work-dir>/results-kafka-<date>-<time>.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$1"; tries="${2:-3}"; version="${3:-2.4-SNAPSHOT}"
kafka_version="${KAFKA_VERSION:-4.3.2}"; bootstrap="localhost:9092"
# Keep the Mac awake for the whole run.
if [ -z "${BENCH_AWAKE:-}" ] && command -v caffeinate >/dev/null; then
  BENCH_AWAKE=1 exec caffeinate -i bash "$0" "$work" "$tries" "$version"
fi
mkdir -p "$work"; work="$(cd "$work" && pwd)"
results="$work/results-kafka-$(date +%Y%m%d-%H%M)"
mkdir -p "$results"
exec > >(tee -a "$results/run.log") 2>&1
# Keep the jars in the work dir, so a Flink snapshot installed into ~/.m2 by a local build can't be picked up.
export MAVEN_ARGS="${MAVEN_ARGS:-} -Dmaven.repo.local=${BENCH_M2:-$work/m2}"
# Kafka 4 needs Java 17, and Flink runs on the same JDK. BENCH_JAVA_HOME picks another JDK 17.
export JAVA_HOME="${BENCH_JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || true)}"
[ -n "$JAVA_HOME" ] || { echo "Set BENCH_JAVA_HOME to a JDK 17."; exit 1; }
swap_used() { sysctl -n vm.swapusage 2>/dev/null | sed 's/.*used = \([0-9.]*M\).*/\1/'; }

echo "start $(date)"
echo "machine: $(sysctl -n machdep.cpu.brand_string 2>/dev/null), $(sysctl -n hw.ncpu) cores, $(( $(sysctl -n hw.memsize) / 1073741824 )) GB, macOS $(sw_vers -productVersion 2>/dev/null)"
echo "repo: $(git -C "$here" rev-parse --short HEAD 2>/dev/null) $(git -C "$here" status --short | wc -l | tr -d ' ') changed files"
echo "flink: $version, kafka: $kafka_version, java: $("$JAVA_HOME/bin/java" -version 2>&1 | head -1), tries: $tries, swap used: $(swap_used), load: $(sysctl -n vm.loadavg)"
echo "busiest processes:"; ps -Ao pcpu,rss,comm -r | head -6

parts="$work/parts"
[ -s "$parts/part_000.json" ] || bash "$here/prepare_data.sh" 10 18 "$work" || exit 1
bash "$here/resolve.sh" "$version" || exit 1
bash "$here/resolve.sh" "$version" kafka || exit 1
# The file setups and the Kafka setups must run the same Flink build.
if [ -n "$(comm -23 <(tr ':' '\n' < "$here/build/$version/cp.txt" | sort) <(tr ':' '\n' < "$here/build/$version/cp-kafka.txt" | sort))" ]; then
  echo "build/$version/cp.txt and cp-kafka.txt list different jars. Delete both and run again."; exit 1
fi

# Apache Kafka, checked against the published SHA-512.
kafka="$work/kafka"; dist="$kafka/kafka_2.13-$kafka_version"; tgz="kafka_2.13-$kafka_version.tgz"
if [ ! -x "$dist/bin/kafka-server-start.sh" ]; then
  echo "== downloading Kafka $kafka_version $(date +%T)"
  mkdir -p "$kafka/download"
  for base in https://downloads.apache.org/kafka https://archive.apache.org/dist/kafka; do
    curl -sfL -o "$kafka/download/$tgz" "$base/$kafka_version/$tgz" \
      && curl -sfL -o "$kafka/download/$tgz.sha512" "$base/$kafka_version/$tgz.sha512" && break
  done
  want="$(tr -d ' \n' < "$kafka/download/$tgz.sha512" | grep -oE '[0-9a-fA-F]{128}' | head -1 | tr 'A-F' 'a-f')"
  got="$(shasum -a 512 "$kafka/download/$tgz" | cut -d' ' -f1)"
  [ -n "$want" ] && [ "$want" = "$got" ] || { echo "The SHA-512 of $tgz does not match."; exit 1; }
  tar -xzf "$kafka/download/$tgz" -C "$kafka" || exit 1
fi

# One broker in KRaft mode, with its data in the work dir and no retention limit.
mkdir -p "$kafka/data" "$kafka/logs"
props="$kafka/server.properties"
{ cat "$dist/config/server.properties"; printf '\n# bench_kafka.sh\nlog.dirs=%s\nlog.retention.ms=-1\nauto.create.topics.enable=false\n' "$kafka/data"; } > "$props"
if [ ! -f "$kafka/data/meta.properties" ]; then
  "$dist/bin/kafka-storage.sh" format --standalone -t "$("$dist/bin/kafka-storage.sh" random-uuid)" -c "$props" || exit 1
fi
if nc -z localhost 9092 2>/dev/null || nc -z localhost 9093 2>/dev/null; then
  echo "Port 9092 or 9093 is in use. Stop that process first."; exit 1
fi
echo "== starting Kafka $(date +%T)"
LOG_DIR="$kafka/logs" KAFKA_HEAP_OPTS="-Xmx1g -Xms1g" "$dist/bin/kafka-server-start.sh" "$props" > "$kafka/logs/server.out" 2>&1 &
broker=$!
stop_broker() { [ -n "$broker" ] || return 0; kill "$broker" 2>/dev/null; wait "$broker" 2>/dev/null; broker=""; echo "Kafka stopped $(date +%T)"; }
trap stop_broker EXIT
trap 'stop_broker; exit 1' INT TERM
topics() { "$dist/bin/kafka-topics.sh" --bootstrap-server "$bootstrap" "$@"; }
for _ in $(seq 60); do topics --list >/dev/null 2>&1 && break; sleep 1; done
topics --list >/dev/null 2>&1 || { echo "Kafka did not start, see $kafka/logs/server.out"; exit 1; }

# Load both topics once. A topic that doesn't hold exactly the events of the parts is loaded again.
expected="$(cat "$parts"/*.json | wc -l | tr -d ' ')"
partitions="$(ls "$parts"/*.json | wc -l | tr -d ' ')"
offsets() { "$dist/bin/kafka-get-offsets.sh" --bootstrap-server "$bootstrap" --topic "$1" 2>/dev/null; }
count() { offsets "$1" | awk -F: '{ s += $3 } END { print s + 0 }'; }
if [ "$(count jsonbench-text)" != "$expected" ] || [ "$(count jsonbench-variant)" != "$expected" ]; then
  echo "== loading $expected events into $partitions partitions per topic $(date +%T)"
  for t in jsonbench-text jsonbench-variant; do
    topics --delete --if-exists --topic "$t" >/dev/null 2>&1
    for _ in $(seq 30); do topics --list | grep -qx "$t" || break; sleep 1; done
    topics --create --topic "$t" --partitions "$partitions" --replication-factor 1 --config retention.ms=-1 >/dev/null || exit 1
  done
  bash "$here/run_kafka.sh" "$version" load load-kafka.sql "$parts" "$bootstrap"
fi
for t in jsonbench-text jsonbench-variant; do
  n="$(count "$t")"
  range="$(offsets "$t" | awk -F: 'NR == 1 { min = max = $3 } { if ($3 < min) min = $3; if ($3 > max) max = $3 } END { print min, max }')"
  echo "$t: $n events, $range events per partition (min max), $(du -sch "$kafka/data/$t"-* 2>/dev/null | tail -1 | cut -f1)"
  [ "$n" = "$expected" ] || { echo "$t holds $n events, expected $expected."; exit 1; }
  # Each partition should hold one part. An uneven topic makes the slowest reader decide every query.
  set -- $range
  [ "$2" -le $(( $1 + $1 / 100 )) ] || { echo "$t is uneven across partitions. Check the fixed partitioner in load-kafka.sql."; exit 1; }
done

# One fresh JVM per setup. The first two repeat the published run through the filesystem connector.
setup() {
  local name="$1"; shift
  echo "== $name $(date +%T) swap used: $(swap_used)"
  "$@" > "$results/$name.txt"
  echo "   $(grep -m1 '^INFO' "$results/$name.txt") runs: $(grep -c '^TIME' "$results/$name.txt")"
  grep -m3 -E "Exception|Error" "$results/$name.txt"
  sleep 20
}
# Each Kafka setup also runs R1 from the read file after Q5: every event into a blackhole sink, no field and no CAST.
kb() { bash "$here/run_kafka.sh" "$version" bench "$1" "$2" "$3" "$tries" "$parts" "$bootstrap" "$4"; }
setup 2.4-string           bash "$here/run.sh" "$version" "$parts" view-string.sql queries-string.sql "$tries" read-string.sql
setup 2.4-variant-cast     bash "$here/run.sh" "$version" "$parts" view-variant.sql queries-variant-cast.sql "$tries" read-variant.sql
setup kafka-string         kb table-kafka-text.sql view-string.sql queries-string.sql read-string.sql
setup kafka-variant-cast   kb table-kafka-text.sql view-variant.sql queries-variant-cast.sql read-variant.sql
setup kafka-format-variant kb table-kafka-text-variant.sql view-stored.sql queries-variant-cast.sql read-variant.sql
setup kafka-stored-variant kb table-kafka-variant.sql view-stored.sql queries-variant-cast.sql read-variant.sql

python3 -I "$here/summarize.py" "$results" | tee "$results/summary.txt"
echo "end $(date)"
