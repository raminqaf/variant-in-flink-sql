#!/bin/bash
# Runs KafkaBench on one Flink version 2.4 or later, with the Kafka connector on the classpath.
#   bash run_kafka.sh <flink-version> load <load.sql> <parts-dir> <bootstrap>
#   bash run_kafka.sh <flink-version> bench <table.sql> <view.sql> <queries.sql> <tries> <parts-dir> <bootstrap> [read.sql]
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
version="$1"; mode="$2"; shift 2
java_home="${JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || true)}"
[ -n "$java_home" ] || { echo "Set JAVA_HOME to a JDK 17." >&2; exit 1; }
out="$here/build/$version/kafka"
bash "$here/resolve.sh" "$version" kafka
cp="$(cat "$here/build/$version/cp-kafka.txt")"
mkdir -p "$out"
if [ ! -f "$out/KafkaBench.class" ] || [ "$here/KafkaBench.java" -nt "$out/KafkaBench.class" ] \
   || [ "$here/Bench.java" -nt "$out/KafkaBench.class" ] || [ "$here/build/$version/cp-kafka.txt" -nt "$out/KafkaBench.class" ]; then
  "$java_home/bin/javac" -nowarn -cp "$cp" -d "$out" "$here/Bench.java" "$here/KafkaBench.java"
fi
run() {
  "$java_home/bin/java" -Xmx6g --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED \
    -Dlog4j2.level=OFF -cp "$out:$cp" KafkaBench "$@" 2>&1
}
if [ "$mode" = load ]; then
  run load "$here/$1" "$(cd "$2" && pwd)" "$3" | grep -E '^INFO |Exception|Error' || true
else
  run bench "$here/$1" "$here/$2" "$here/$3" "$4" "$(cd "$5" && pwd)" "$6" ${7:+"$here/$7"} | grep -E '^(INFO|TIME|ROW) |Exception|Error' || true
fi
