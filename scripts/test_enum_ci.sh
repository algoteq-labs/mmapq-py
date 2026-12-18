#!/usr/bin/env bash
# A local checkout without headers can opt out. CI always needs the headers.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export MMAPQ_SKIP_C_GATES=1
for mode in normal self-test; do
    args=()
    if [ "$mode" = self-test ]; then args=(--self-test); fi
    export MMAPQ_C_DIR="$tmp/missing"
    CI= bash scripts/check_enum_sync.sh "${args[@]}" >"$tmp/out" 2>&1
    grep -q '^WARNING: .*MMAPQ_SKIP_C_GATES' "$tmp/out"
    rc=0
    CI=true bash scripts/check_enum_sync.sh "${args[@]}" >"$tmp/out" 2>&1 || rc=$?
    [ "$rc" = 1 ] && grep -q '^ERROR: .*C headers not found' "$tmp/out" ||
        { echo "FAIL: $mode should reject missing headers in CI"; exit 1; }
    echo "PASS enum $mode: local opt-out, CI refusal"
done
