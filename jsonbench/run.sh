#!/bin/bash
# Runs one setup on one Flink version: bash run.sh <flink-version> <parts-dir> <view.sql> <queries.sql> [tries] [read.sql]
# Resolves the Flink jars with Maven once per version and keeps them under build/<version>.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
version="$1"; data="$(cd "$2" && pwd)"; view="$3"; queries="$4"; tries="${5:-3}"; read="${6:-}"
java_home="${JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || true)}"
[ -n "$java_home" ] || { echo "Set JAVA_HOME to a JDK 17." >&2; exit 1; }
out="$here/build/$version"
bash "$here/resolve.sh" "$version"
cp="$(cat "$out/cp.txt")"
if [ ! -f "$out/Bench.class" ] || [ "$here/Bench.java" -nt "$out/Bench.class" ] || [ "$out/cp.txt" -nt "$out/Bench.class" ]; then
  "$java_home/bin/javac" -nowarn -cp "$cp" -d "$out" "$here/Bench.java"
fi
"$java_home/bin/java" -Xmx6g --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED \
  -Dlog4j2.level=OFF -cp "$out:$cp" Bench "$data" "$here/$view" "$here/$queries" "$tries" ${read:+"$here/$read"} 2>&1 \
  | grep -E '^(INFO|TIME|ROW) |Exception|Error' || true
