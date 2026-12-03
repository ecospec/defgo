#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

COUNT="${COUNT:-5}"
BENCH="${BENCH:-.}"
BENCHTIME="${BENCHTIME:-500ms}"
OUT="${OUT:-}"

args=(-run='^$' -bench="$BENCH" -benchmem -count="$COUNT" -benchtime="$BENCHTIME")
args+=("$@")

cpu="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || awk -F: '/model name/{gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null || uname -m)"
echo "==> defgo benchmark suite ($(go version); $(uname -sm); ${cpu}; count=${COUNT} benchtime=${BENCHTIME})"
if [ -n "$OUT" ]; then
  go test "${args[@]}" ./... | tee "$OUT"
else
  go test "${args[@]}" ./...
fi
