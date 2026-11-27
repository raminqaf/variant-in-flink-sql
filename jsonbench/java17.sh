#!/bin/bash
# Prints the home of the JDK that the bench scripts run Flink and Kafka on.
# BENCH_JAVA_HOME wins. Otherwise the JDK 17 that macOS knows, or JAVA_HOME if it is a JDK 17 or later.
if [ -n "${BENCH_JAVA_HOME:-}" ]; then echo "$BENCH_JAVA_HOME"; exit 0; fi
for h in "$(/usr/libexec/java_home -v 17 2>/dev/null)" "${JAVA_HOME:-}"; do
  [ -x "$h/bin/java" ] || continue
  v="$("$h/bin/java" -XshowSettings:properties -version 2>&1 | awk -F' = ' '/java.specification.version/ { print $2 }')"
  [ "${v%%.*}" -ge 17 ] 2>/dev/null && { echo "$h"; exit 0; }
done
echo "No JDK 17 found. Set BENCH_JAVA_HOME or JAVA_HOME to one." >&2
exit 1
