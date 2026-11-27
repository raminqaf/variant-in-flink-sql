#!/bin/bash
# Runs StoredBench on one Flink version 2.4 or later.
#   bash run_stored.sh <flink-version> prepare <parts-dir> <out-dir>
#   bash run_stored.sh <flink-version> bench <framed-dir> <text|variant> <view.sql> <queries.sql> [tries] [read.sql]
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
version="$1"; mode="$2"; shift 2
java_home="${JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || true)}"
[ -n "$java_home" ] || { echo "Set JAVA_HOME to a JDK 17." >&2; exit 1; }
out="$here/build/$version"
bash "$here/resolve.sh" "$version"
cp="$(cat "$out/cp.txt")"
if [ ! -f "$out/StoredBench.class" ] || [ "$here/StoredBench.java" -nt "$out/StoredBench.class" ] \
   || [ "$here/Bench.java" -nt "$out/StoredBench.class" ] || [ "$out/cp.txt" -nt "$out/StoredBench.class" ]; then
  "$java_home/bin/javac" -nowarn -cp "$cp" -d "$out" "$here/Bench.java" "$here/StoredBench.java"
fi
run() {
  "$java_home/bin/java" -Xmx6g --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED \
    -Dlog4j2.level=OFF -cp "$out:$cp" StoredBench "$@" 2>&1
}
if [ "$mode" = prepare ]; then
  run prepare "$(cd "$1" && pwd)" "$2"
else
  run bench "$(cd "$1" && pwd)" "$2" "$here/$3" "$here/$4" "${5:-3}" ${6:+"$here/$6"} | grep -E '^(INFO|TIME|ROW) |Exception|Error' || true
fi
