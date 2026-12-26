#!/bin/bash
# Exercise the Swift launcher's stage check using the pinned ARM64 Linux kit.
set -euo pipefail
umask 077
export LC_ALL=C
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
[ "$#" = 1 ] || { echo 'usage: bazel-stage-host.sh KIT_BIN' >&2; exit 2; }
scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-dual-bazel-stage-host.XXXXXXXX")
trap 'rm -r -- "$scratch"' EXIT
scratch=$(cd -- "$scratch" && pwd -P)
root=$scratch/pilot
mkdir -p "$root"/{inputs,fresh/bin,reopen/bin,disk-loss/bin,live-loss/bin,live-repair/bin} \
    "$scratch/stock"/{inputs,live-repair/bin}
printf 'stock setting\n' >"$scratch/stock/live-repair/bin/settings"
/bin/bash "$here/large/bazel-live-repair-stage.sh" stage "$1" "$root"
(
    cd "$root"
    cp inputs/bazel-* live-repair/bin/
    printf 'stock setting\n' >live-repair/bin/settings
    printf 'unrelated staged input\n' >source-commit
    shasum -a 256 -- inputs/* source-commit >inputs.sha256
    shasum -a 256 -- live-repair/bin/* >live-repair-inputs.sha256
)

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
    "$here/host/tests/BazelStageFixture.swift" -o "$scratch/bazel-stage-host"
"$scratch/bazel-stage-host" "$root" "$scratch/stock"
