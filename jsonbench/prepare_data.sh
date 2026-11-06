#!/bin/bash
# Downloads JSONBench's Bluesky files, drops invalid lines and splits the rest into parts.
#   bash prepare_data.sh <files: 1 for 1m, 10 for 10m> <parts: one per core> <out-dir>
# Loading is not timed under JSONBench's rules, so this step can take its time.
set -euo pipefail
files="${1:-1}"; parts="${2:-$(sysctl -n hw.ncpu 2>/dev/null || nproc)}"; out="$3"
# Round-robin splitting needs GNU split. On macOS, `brew install coreutils` provides it as gsplit.
split_cmd="$(command -v gsplit || command -v split)"
mkdir -p "$out/gz" "$out/parts"
for i in $(seq -f "%04g" 1 "$files"); do
  [ -s "$out/gz/file_$i.json.gz" ] || curl -s -o "$out/gz/file_$i.json.gz" "https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_$i.json.gz"
done
# 3 of the first 10M events hold a raw line break inside a string and arrive as two invalid lines.
# JSON_VALUE reads them as NULL but PARSE_JSON fails the job, so every setup must read the same valid lines.
for f in "$out"/gz/*.json.gz; do gunzip -c "$f"; done \
  | python3 -I -c 'import json, sys
dropped = 0
for line in sys.stdin.buffer:
    try:
        json.loads(line)
    except ValueError:
        dropped += 1
        continue
    sys.stdout.buffer.write(line)
print(f"dropped {dropped} invalid lines", file=sys.stderr)' \
  | "$split_cmd" -n "r/$parts" -d -a 3 --additional-suffix=.json - "$out/parts/part_"
echo "$(cat "$out"/parts/*.json | wc -l) events in $(ls "$out/parts" | wc -l) parts, $(du -sh "$out/parts" | cut -f1)"
