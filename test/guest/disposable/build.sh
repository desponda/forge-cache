#!/bin/bash
# Build the offline lab utilities with an installed Apple SDK and Rust target.
set -euo pipefail
umask 077

usage() { printf 'usage: %s ABS_NEW_TOOL_DIRECTORY\n' "$0"; }
fail() { printf 'disposable build: %s\n' "$*" >&2; exit 1; }

if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 1 || $1 != /* || -e $1 || -L $1 ]]; then usage >&2; exit 2; fi
[[ $(uname -s) == Darwin && $(uname -m) == arm64 ]] || fail 'requires arm64 macOS'
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
entitlements=$here/../quorum-growth/vm/host/virtualization.plist
swift_sources=("$here"/host/*.swift)
scripts=(run.sh probe.sh)
if [[ -e $here/fleet.sh || -L $here/fleet.sh ]]; then
    scripts+=(fleet.sh)
fi
for source in "$here/relay.rs" "$entitlements" "${swift_sources[@]}"; do
    [[ -f $source ]] || fail "missing input $source"
done
for script in "${scripts[@]}"; do
    [[ -f $here/$script ]] || fail "missing input $here/$script"
    sh -n "$here/$script"
done

mkdir -- "$1"
out=$(cd -- "$1" && pwd -P)
export RUSTUP_AUTO_INSTALL=0
rust_flags=(--edition=2024 --target=aarch64-unknown-linux-musl -C linker=rust-lld -D warnings)
rustc --test "${rust_flags[@]}" "$here/relay.rs" -o "$out/test-relay"
rustc -O "${rust_flags[@]}" "$here/relay.rs" -o "$out/relay"

xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
    -module-cache-path "$out/swift-cache" "${swift_sources[@]}" -o "$out/host"
codesign --force --sign - --entitlements "$entitlements" "$out/host"
codesign --verify --strict "$out/host"

for script in "${scripts[@]}"; do
    install -m 0555 "$here/$script" "$out/$script"
done
(
    cd -- "$out"
    shasum -a 256 host test-relay relay "${scripts[@]}" >inputs.sha256.tmp
    mv -- inputs.sha256.tmp inputs.sha256
)
