#!/bin/bash
# Run the real Launcher initializer with a synthetic trial. The test program
# has no production CLI entry point and never configures or starts a VM.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
[ "$#" = 0 ] || { echo 'usage: large-launch.sh' >&2; exit 2; }
scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-dual-large-launch.XXXXXX")
trap 'rm -r -- "$scratch"' EXIT
scratch=$(cd -- "$scratch" && pwd -P)
# Swift executable statements belong in main.swift. Retain the real
# launcher implementation only, then supply the fixture as the entry point.
entry="$here/host/main.swift"
[ "$(grep -c '^do {$' "$entry")" -eq 1 ] || exit 1
sed '/^do {$/,$d' "$entry" >"$scratch/Launcher.swift"
cp -- "$here/tests/large-launch.swift" "$scratch/main.swift"
sources=()
for file in "$here"/host/*.swift; do
    if [ "$file" != "$entry" ]; then sources+=("$file"); fi
done
xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
    -module-cache-path "$scratch/swift-cache" "${sources[@]}" "$here/../host/PendingEvidence.swift" \
    "$scratch/Launcher.swift" "$scratch/main.swift" -o "$scratch/test-launch"
"$scratch/test-launch" "$scratch/trial"
