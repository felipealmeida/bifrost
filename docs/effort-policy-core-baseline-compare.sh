#!/bin/sh
# Compare the core test failures of the current tree with the recorded baseline
# (docs/effort-policy-core-baseline-failures.txt). Prints NEW failures (block the merge) and
# baseline entries that now pass. Needs Go and jq; run from the repository root.
#   sh docs/effort-policy-core-baseline-compare.sh [path/to/existing-go-test.json]
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
JSON=${1:-}
if [ -z "$JSON" ]; then
  JSON=$(mktemp /tmp/effort-policy-core.XXXXXX.json)
  (cd "$ROOT/core" && go test ./... -count=1 -json > "$JSON" 2>&1) || true
fi
TIP=$(mktemp); BASE=$(mktemp)
jq -r 'select(.Action=="fail" and .Test!=null and (.Test|contains("/")|not)) | .Package+" "+.Test' "$JSON" | sort -u > "$TIP"
grep -v '^#' "$ROOT/docs/effort-policy-core-baseline-failures.txt" | cut -f1 | sort -u > "$BASE"
echo "failures: $(wc -l < "$TIP") (baseline $(wc -l < "$BASE"))"
echo "NEW (not in baseline):"; comm -23 "$TIP" "$BASE"
echo "baseline entries that now pass:"; comm -13 "$TIP" "$BASE"
NEW=$(comm -23 "$TIP" "$BASE" | wc -l)
rm -f "$TIP" "$BASE"
[ "$NEW" -eq 0 ]
