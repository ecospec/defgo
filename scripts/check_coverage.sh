#!/usr/bin/env bash
set -euo pipefail
export GOWORK=off
RACE="${RACE--race}"
tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT

cd "$(dirname "$0")/.."
modules=(. adapter/ws-coder adapter/req adapter/resty oteldefgo cmd/defgo bench)
guardrails=true
while [ "$#" -gt 0 ]; do
  case "$1" in
    --module)
      if [ "$#" -lt 2 ]; then
        echo 'Missing directory after --module' >&2
        exit 2
      fi
      module=${2%/}
      module=${module#./}
      case "$module" in
        .|adapter/ws-coder|adapter/req|adapter/resty|oteldefgo|cmd/defgo|bench)
          modules=("$module") ;;
        *) echo "Unknown module: $2" >&2; exit 2 ;;
      esac
      shift 2
      ;;
    --skip-guardrails) guardrails=false; shift ;;
    *) echo "Unknown option: $1" >&2; exit 2 ;;
  esac
done

if "$guardrails"; then
  formatting=$(gofmt -l .)
  if [ -n "$formatting" ]; then
    printf 'Files requiring gofmt:\n%s\n' "$formatting" >&2
    exit 1
  fi
  test "$(GOWORK=off go list -m all)" = 'github.com/defjs/defgo'
  if grep -RnE --include='*.go' '"encoding/json"([^/]|$)|json:",format:|,format:|\bOpt\[|DiscriminatedRegistry|defgo/concurrent|\bt\.Skip' .; then
    echo 'Red-line matches found' >&2
    exit 1
  else
    test "$?" -eq 1
  fi
fi

printf 'package | covered/total | pct%% | threshold\n'
for module in "${modules[@]}"; do
  (
    cd "$module"
    echo "Checking module: $module"
    GOWORK=off go vet ./...
    test_args=(-json -count=1)
    if [ "$module" != bench ]; then
      GOWORK=off go list ./... > "$tmpdir/packages"
      test -s "$tmpdir/packages"
      test_args+=("-coverprofile=$tmpdir/coverage.out")
    fi

    test_status=0
    # RACE intentionally splits into flags; an explicit empty value disables it.
    GOWORK=off go test "${test_args[@]}" $RACE ./... > "$tmpdir/test.json" 2>&1 || test_status=$?
    skip_status=0
    grep -E '^\{"Time":"[^"]*","Action":"skip"' "$tmpdir/test.json" > /dev/null || skip_status=$?
    if [ "$test_status" -ne 0 ] || [ "$skip_status" -ne 1 ]; then
      cat "$tmpdir/test.json"
      echo "FAIL: $module (go test exit=$test_status, skip scan exit=$skip_status; expected 0 and 1)" >&2
      exit 1
    fi

    if [ "$module" = bench ]; then
      echo 'bench | n/a | n/a | tests pass, zero skips'
      exit 0
    fi
    threshold=100
    if [ "$module" = cmd/defgo ]; then threshold=90; fi
    if ! awk -v threshold="$threshold" -v module="$module" '
      FNR == NR {
        packages[++count] = $0
        listed[$0] = 1
        next
      }
      FNR == 1 { next }
      {
        package = $1
        sub(/\/[^\/]*$/, "", package)
        total[package] += $2
        if ($3 > 0) covered[package] += $2
      }
      END {
        if (module == ".") {
          root = "github.com/defjs/defgo"
          required[1] = root
          n = split("balancer bind defgotest internal/resilience internal/testutil middleware openapiexport sse ws", suffixes, " ")
          for (i = 1; i <= n; i++) required[i + 1] = root "/" suffixes[i]
          for (i = 1; i <= n + 1; i++) {
            if (!(required[i] in listed)) {
              print "FAIL: missing required package " required[i]
              failed = 1
            }
          }
        }
        for (i = 1; i <= count; i++) {
          package = packages[i]
          statements = total[package] + 0
          hits = covered[package] + 0
          pct = statements > 0 ? hits * 100 / statements : 0
          printf "%s | %d/%d | %.1f%% | %d%%\n", package, hits, statements, pct, threshold
          if (statements <= 0 || (threshold == 100 ? hits != statements : hits * 10 < statements * 9)) {
            print "FAIL: missing statement coverage or below threshold: " package
            failed = 1
          }
        }
        exit failed
      }
    ' "$tmpdir/packages" "$tmpdir/coverage.out"; then
      cat "$tmpdir/test.json"
      exit 1
    fi
  )
done
