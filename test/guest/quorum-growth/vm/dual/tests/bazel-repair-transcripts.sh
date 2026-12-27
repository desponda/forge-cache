#!/bin/bash
# Standalone synthetic serial acceptance fixture. No staging images or VM.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
[ "$#" = 0 ] || { echo 'usage: bazel-repair-transcripts.sh' >&2; exit 2; }
scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-dual-bazel-repair.XXXXXXXX")
trap 'rm -r -- "$scratch"' EXIT

entry=$here/host/main.swift
[ "$(grep -c '^do {$' "$entry")" = 1 ]
sed '/^do {$/,$d' "$entry" >"$scratch/Launcher.swift"

sources=()
for file in "$here"/host/*.swift; do
    if [ "$file" != "$entry" ]; then sources+=("$file"); fi
done
xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
    -module-cache-path "$scratch/swift-cache" "${sources[@]}" \
    "$here/../host/PendingEvidence.swift" "$scratch/Launcher.swift" \
    "$here/host/tests/LiveRepairFixture.swift" "$here/host/tests/BazelRepairFixture.swift" \
    -o "$scratch/bazel-repair-transcripts"
"$scratch/bazel-repair-transcripts"
