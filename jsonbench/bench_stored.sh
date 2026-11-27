#!/bin/bash
# Compares CAST on a VARIANT that was parsed once and stored with reading JSON text in every query.
#   bash bench_stored.sh <work-dir> [tries] [flink-version]
# Fills in what <work-dir> lacks: the JSONBench files, the parts, the framed files and the Flink jars.
# Loading is not timed. Results and run.log go to <work-dir>/results-stored-<date>-<time>.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$1"; tries="${2:-3}"; version="${3:-2.4-SNAPSHOT}"
# Keep the Mac awake for the whole run.
if [ -z "${BENCH_AWAKE:-}" ] && command -v caffeinate >/dev/null; then
  BENCH_AWAKE=1 exec caffeinate -i bash "$0" "$work" "$tries" "$version"
fi
mkdir -p "$work"; work="$(cd "$work" && pwd)"
results="$work/results-stored-$(date +%Y%m%d-%H%M)"
mkdir -p "$results"
exec > >(tee -a "$results/run.log") 2>&1
# Keep the jars in the work dir, so a Flink snapshot installed into ~/.m2 by a local build can't be picked up.
export MAVEN_ARGS="${MAVEN_ARGS:-} -Dmaven.repo.local=$work/m2"
# Flink runs on JDK 17. BENCH_JAVA_HOME picks another JDK 17.
export JAVA_HOME="${BENCH_JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || true)}"
[ -n "$JAVA_HOME" ] || { echo "Set BENCH_JAVA_HOME to a JDK 17."; exit 1; }
swap_used() { sysctl -n vm.swapusage 2>/dev/null | sed 's/.*used = \([0-9.]*M\).*/\1/'; }

echo "start $(date)"
echo "machine: $(sysctl -n machdep.cpu.brand_string 2>/dev/null), $(sysctl -n hw.ncpu) cores, $(( $(sysctl -n hw.memsize) / 1073741824 )) GB, macOS $(sw_vers -productVersion 2>/dev/null)"
echo "repo: $(git -C "$here" rev-parse --short HEAD 2>/dev/null) $(git -C "$here" status --short | wc -l | tr -d ' ') changed files"
echo "flink: $version, java: $("$JAVA_HOME/bin/java" -version 2>&1 | head -1), tries: $tries, swap used: $(swap_used), load: $(sysctl -n vm.loadavg)"
echo "busiest processes:"; ps -Ao pcpu,rss,comm -r | head -6

[ -s "$work/parts/part_000.json" ] || bash "$here/prepare_data.sh" 10 18 "$work" || exit 1
bash "$here/resolve.sh" "$version" || exit 1
if [ ! -s "$work/framed/DONE" ]; then
  echo "== framing the parts $(date +%T)"
  bash "$here/run_stored.sh" "$version" prepare "$work/parts" "$work/framed" || exit 1
fi
echo "framed: $(cat "$work/framed/DONE"), text $(du -sh "$work/framed/text" | cut -f1), variant $(du -sh "$work/framed/variant" | cut -f1)"

# One fresh JVM per setup. The first two repeat the published run through the filesystem connector.
setup() {
  local name="$1"; shift
  echo "== $name $(date +%T) swap used: $(swap_used)"
  "$@" > "$results/$name.txt"
  echo "   $(grep -m1 '^INFO' "$results/$name.txt") runs: $(grep -c '^TIME' "$results/$name.txt")"
  grep -m3 -E "Exception|Error" "$results/$name.txt"
  sleep 20
}
setup 2.4-string            bash "$here/run.sh" "$version" "$work/parts" view-string.sql queries-string.sql "$tries" read-string.sql
setup 2.4-variant-cast      bash "$here/run.sh" "$version" "$work/parts" view-variant.sql queries-variant-cast.sql "$tries" read-variant.sql
setup framed-string         bash "$here/run_stored.sh" "$version" bench "$work/framed/text" text view-string.sql queries-string.sql "$tries" read-string.sql
setup framed-variant-cast   bash "$here/run_stored.sh" "$version" bench "$work/framed/text" text view-variant.sql queries-variant-cast.sql "$tries" read-variant.sql
setup framed-stored-variant bash "$here/run_stored.sh" "$version" bench "$work/framed/variant" variant view-stored.sql queries-variant-cast.sql "$tries" read-variant.sql

python3 -I "$here/summarize.py" "$results" | tee "$results/summary.txt"
echo "end $(date)"
