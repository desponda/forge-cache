#!/bin/bash
# Build only the fixture. Use an existing offline Rust cache and Apple SDK.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
[ "$#" = 1 ] && [ ! -e "$1" ] && [ ! -L "$1" ] || {
    printf 'usage: %s NEW_TOOL_DIRECTORY\n' "$0" >&2
    exit 2
}
mkdir -- "$1"
output=$(cd -- "$1" && pwd -P)
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
cargo build --offline --locked --release --target aarch64-unknown-linux-musl \
    --bin dual-client --bin dual-relay \
    --manifest-path "$here/tools/Cargo.toml" --target-dir "$output/target"
for tool in dual-client dual-relay; do
    install -m 0555 "$output/target/aarch64-unknown-linux-musl/release/$tool" "$output/$tool"
done
xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
    -module-cache-path "$output/swift-cache" "$here"/host/*.swift "$here/../host/PendingEvidence.swift" -o "$output/dual-host"
codesign --force --sign - --entitlements "$here/../host/virtualization.plist" "$output/dual-host"
codesign --verify --strict "$output/dual-host"
"$output/dual-host" self-test
