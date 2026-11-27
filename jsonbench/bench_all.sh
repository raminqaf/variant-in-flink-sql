#!/bin/bash
# Runs the five standard setups, one fresh JVM each, and writes one result file per setup.
#   bash bench_all.sh <parts-dir> <results-dir> [tries] [new-version]
# The fifth argument swaps 2.4-SNAPSHOT for another Flink version that has CAST from VARIANT.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
data="$1"; results="$2"; tries="${3:-3}"; new="${4:-2.4-SNAPSHOT}"
# Flink runs on JDK 17. BENCH_JAVA_HOME picks another JDK 17.
export JAVA_HOME="${BENCH_JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || true)}"
[ -n "$JAVA_HOME" ] || { echo "Set BENCH_JAVA_HOME to a JDK 17."; exit 1; }
mkdir -p "$results"
for s in "2.3.0 view-string.sql queries-string.sql 2.3-string" \
         "2.3.0 view-variant.sql queries-variant-detour.sql 2.3-variant-detour" \
         "$new view-string.sql queries-string.sql 2.4-string" \
         "$new view-variant.sql queries-variant-cast.sql 2.4-variant-cast" \
         "$new view-variant.sql queries-variant-detour.sql 2.4-variant-detour"; do
  set -- $s
  echo "== $4 $(date +%T) swap used: $(sysctl -n vm.swapusage 2>/dev/null | sed 's/.*used = \([0-9.]*M\).*/\1/')"
  bash "$here/run.sh" "$1" "$data" "$2" "$3" "$tries" > "$results/$4.txt"
  echo "   runs: $(grep -c '^TIME' "$results/$4.txt")"
  grep -m3 -E "Exception|Error" "$results/$4.txt"
  sleep 20
done
python3 -I "$here/summarize.py" "$results"
