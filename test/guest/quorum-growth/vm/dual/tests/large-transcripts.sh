#!/bin/bash
# Exercise the real offline verifier with paired synthetic transcripts.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
[ "$#" = 0 ] || { echo 'usage: large-transcripts.sh' >&2; exit 2; }
scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-dual-large-transcripts.XXXXXX")
trap 'rm -r -- "$scratch"' EXIT
scratch=$(cd -- "$scratch" && pwd -P)
# Swift executable statements belong in main.swift. Retain the real
# launcher implementation only, then supply the fixture as the entry point.
entry="$here/host/main.swift"
[ "$(grep -c '^do {$' "$entry")" -eq 1 ] || exit 1
sed '/^do {$/,$d' "$entry" >"$scratch/Launcher.swift"
# Reuse the independent wire and workload vectors from the focused tests.
for fixture in LargeConfigFixture LargeProbeFixture; do
    sed '/^@main$/,$d' "$here/host/tests/$fixture.swift"
done >"$scratch/main.swift"
cat "$here/tests/large-transcripts.swift" >>"$scratch/main.swift"
sources=()
for file in "$here"/host/*.swift; do
    if [ "$file" != "$entry" ]; then sources+=("$file"); fi
done
repair=("$here/host/tests/LiveRepairFixture.swift" "$here/host/tests/RepairReportsFixture.swift")
xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
    -module-cache-path "$scratch/swift-cache" "${sources[@]}" "$here/../host/PendingEvidence.swift" \
    "${repair[@]}" "$scratch/Launcher.swift" "$scratch/main.swift" -o "$scratch/test-launch"
# Use the actual command parser for bad arity and legacy disk-loss launch forms.
xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
    -module-cache-path "$scratch/swift-cache" "${sources[@]}" "$here/../host/PendingEvidence.swift" \
    "$entry" -o "$scratch/dual-host"
"$scratch/test-launch" "$scratch/trial" "$scratch/dual-host"
