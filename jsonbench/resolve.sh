#!/bin/bash
# Resolves the Flink jars of one version with Maven and keeps the classpath in build/<version>/cp.txt.
#   bash resolve.sh <flink-version> [profile]
# A profile, such as kafka, adds its jars and writes build/<version>/cp-<profile>.txt instead.
# Resolves again when a listed jar is gone, for example after the local Maven repository was cleaned.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
version="$1"; profile="${2:-}"
out="$here/build/$version"
cpfile="$out/cp${profile:+-$profile}.txt"
mkdir -p "$out"
stale() { [ -s "$1" ] || return 0; local j; for j in $(tr ':' ' ' < "$1"); do [ -f "$j" ] || return 0; done; return 1; }
if stale "$cpfile"; then
  (cd "$here" && mvn -q dependency:build-classpath -Dflink.version="$version" ${profile:+-P"$profile"} \
    -Dmdep.outputFile="$cpfile" -Dmdep.includeScope=runtime)
fi
