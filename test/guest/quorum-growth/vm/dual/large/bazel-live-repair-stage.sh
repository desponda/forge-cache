#!/bin/bash
# Local staging and verification of the opt-in live-repair inputs.
set -euo pipefail
umask 077
export LC_ALL=C
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
bazel_sha=2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099
rootfs_sha=a91d5a93010193712d346d761372b7c9db6dfcf093893161c64ca107f05914f2
artifact_sha=34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3
assets=(bazel-live-repair-plan bazel-live-repair.sh bazel-hit.sh bazel-pins bazel-input.bin bazel-linux-arm64 bazel-rootfs.tgz)
fail() { echo "Bazel live-repair stage: $*" >&2; exit 2; }
plain() { [ -f "$1" ] && [ ! -L "$1" ] && [ -s "$1" ] || fail "expected regular input $1"; }
sha() { shasum -a 256 -- "$1" | cut -d ' ' -f 1; }
pin() {
    plain "$1"
    [ "$(stat -f '%z' -- "$1")" = "$2" ] && [ "$(sha "$1")" = "$3" ] ||
        fail "wrong size or digest for $1"
}
kit() {
    pin "$1/bazel" 56211933 "$bazel_sha"
    pin "$1/rootfs.tgz" 29936675 "$rootfs_sha"
    file -b -- "$1/bazel" | grep -Fq 'ARM aarch64' || fail 'Bazel must be ARM64 Linux'
}
selector() { printf 'shared-large-bazel-live-repair-v1 owner=4\n'; }
pins() { printf '%s %s\n' "$bazel_sha" "$rootfs_sha"; }
exact_once() {
    awk -v entry="$2" '$2 == entry {n++} END {exit n != 1}' "$1" ||
        fail "missing or duplicate manifest entry $2"
}
absent() {
    local dir name
    for dir in "$@"; do
        for name in "${assets[@]}"; do
            [ ! -e "$dir/$name" ] && [ ! -L "$dir/$name" ] ||
                fail "unexpected pilot input $dir/$name"
        done
    done
}

case "${1:-}" in
    check-kit)
        [ "$#" = 2 ] || fail 'usage: check-kit KIT_BIN'
        kit "$2"
        ;;
    stage)
        [ "$#" = 3 ] || fail 'usage: stage KIT_BIN ROOT'
        root=$3
        absent "$root/inputs"
        install -m 0444 "$2/bazel" "$root/inputs/bazel-linux-arm64"
        install -m 0444 "$2/rootfs.tgz" "$root/inputs/bazel-rootfs.tgz"
        pin "$root/inputs/bazel-linux-arm64" 56211933 "$bazel_sha"
        pin "$root/inputs/bazel-rootfs.tgz" 29936675 "$rootfs_sha"
        install -m 0444 "$here/bazel-live-repair.sh" "$root/inputs/"
        install -m 0555 "$here/bazel-hit.sh" "$root/inputs/"
        sh "$here/bazel-hit.sh" artifact "$root/inputs/bazel-input.bin"
        pin "$root/inputs/bazel-input.bin" 16777253 "$artifact_sha"
        selector >"$root/inputs/bazel-live-repair-plan"
        pins >"$root/inputs/bazel-pins"
        chmod 0444 "$root/inputs/"{bazel-live-repair-plan,bazel-pins,bazel-input.bin}
        ;;
    check|absent)
        [ "$#" = 2 ] || fail 'usage: check|absent ROOT'
        root=$2
        absent "$root/"{fresh,reopen,disk-loss,live-loss}"/bin"
        if [ "$1" = absent ]; then
            absent "$root/inputs" "$root/live-repair/bin"
            exit 0
        fi
        plain "$root/inputs.sha256"
        plain "$root/live-repair-inputs.sha256"
        for name in "${assets[@]}"; do
            plain "$root/inputs/$name"
            plain "$root/live-repair/bin/$name"
            exact_once "$root/inputs.sha256" "inputs/$name"
            exact_once "$root/live-repair-inputs.sha256" "live-repair/bin/$name"
            cmp -s "$root/inputs/$name" "$root/live-repair/bin/$name" ||
                fail "pilot input differs across shares: $name"
        done
        selector | cmp -s - "$root/inputs/bazel-live-repair-plan" || fail 'wrong pilot selector'
        pins | cmp -s - "$root/inputs/bazel-pins" || fail 'wrong pilot asset pins'
        pin "$root/inputs/bazel-linux-arm64" 56211933 "$bazel_sha"
        pin "$root/inputs/bazel-rootfs.tgz" 29936675 "$rootfs_sha"
        pin "$root/inputs/bazel-input.bin" 16777253 "$artifact_sha"
        ;;
    *) fail 'usage: check-kit KIT_BIN | stage KIT_BIN ROOT | check|absent ROOT' ;;
esac
