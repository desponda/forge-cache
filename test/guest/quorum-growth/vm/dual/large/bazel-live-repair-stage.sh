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
case "$(uname -s)" in
    Linux) bytes() { stat -c '%s' -- "$1"; } ;;
    Darwin) bytes() { stat -f '%z' -- "$1"; } ;;
    *) fail 'unsupported host for file-size checks' ;;
esac
pin() {
    plain "$1"
    [ "$(bytes "$1")" = "$2" ] && [ "$(sha "$1")" = "$3" ] ||
        fail "wrong size or digest for $1"
}
kit() {
    pin "$1/bazel" 56211933 "$bazel_sha"
    pin "$1/rootfs.tgz" 29936675 "$rootfs_sha"
    file -b -- "$1/bazel" | grep -Fq 'ARM aarch64' || fail 'Bazel must be ARM64 Linux'
}
selector() { printf 'shared-large-bazel-live-repair-v1 owner=4\n'; }
pins() { printf '%s %s\n' "$bazel_sha" "$rootfs_sha"; }
# Restrict every path before handing the manifest to shasum. In particular,
# a mislabeled phase, symlink, or FIFO must never become a checksum input.
stage_manifest() {
    local root=$1 manifest=$2 names entry limit
    plain "$root/$manifest"
    [ "$(bytes "$root/$manifest")" -le 16384 ] ||
        fail "oversized pilot manifest $manifest"
    [ "$(tail -c 1 "$root/$manifest" | od -An -tx1 | tr -d '[:space:]')" = 0a ] ||
        fail "unterminated pilot manifest $manifest"
    names=$(awk -v manifest="$manifest" '
        {
            digest=substr($0,1,64)
            path=substr($0,67)
            leaf="[A-Za-z0-9][A-Za-z0-9._-]*"
            if (manifest=="inputs.sha256")
                allowed=path ~ ("^inputs/" leaf "$") || path ~ /^(Image|initrd|dual-host|source-commit)$/
            else if (manifest=="phase-inputs.sha256")
                allowed=path ~ ("^(fresh|reopen)/bin/" leaf "$") && path !~ /\/bazel-/
            else
                allowed=path ~ ("^live-repair/bin/" leaf "$")
            if (!allowed || NR>128 || digest !~ /^[a-f0-9]+$/ ||
                length(digest)!=64 || substr($0,65,2)!="  " || seen[path]++) exit 1
            print path
        }
        END {if (NR==0) exit 1}
    ' "$root/$manifest") || fail "invalid path, count or hash in pilot manifest $manifest"
    while IFS= read -r entry; do
        plain "$root/$entry"
        case "${entry##*/}" in
            bazel-live-repair-plan) limit=128 ;;
            bazel-pins) limit=130 ;;
            bazel-hit.sh|bazel-live-repair.sh) limit=32768 ;;
            bazel-input.bin) limit=16777253 ;;
            bazel-linux-arm64) limit=56211933 ;;
            bazel-rootfs.tgz) limit=29936675 ;;
            *) limit=100663296 ;;
        esac
        [ "$(bytes "$root/$entry")" -le "$limit" ] ||
            fail "oversized pilot manifest input $entry"
    done <<<"$names"
}
manifest_hash() {
    awk -v entry="$2" '$2 == entry {hash=$1; n++} END {if (n!=1) exit 1; print hash}' "$1" ||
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
        [ -d "$root/inputs" ] && [ ! -L "$root/inputs" ] || fail 'invalid staging input directory'
        absent "$root/inputs"
        kit "$2"
        install -m 0444 "$2/bazel" "$root/inputs/bazel-linux-arm64"
        install -m 0444 "$2/rootfs.tgz" "$root/inputs/bazel-rootfs.tgz"
        pin "$root/inputs/bazel-linux-arm64" 56211933 "$bazel_sha"
        pin "$root/inputs/bazel-rootfs.tgz" 29936675 "$rootfs_sha"
        install -m 0444 "$here/bazel-live-repair.sh" "$root/inputs/"
        install -m 0555 "$here/bazel-hit.sh" "$root/inputs/"
        (
            scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-bazel-input.XXXXXXXX")
            trap 'rm -f -- "$scratch/writer"; rmdir -- "$scratch"' EXIT
            rustc --edition=2024 -O -D warnings "$here/../tools/bazel_input.rs" -o "$scratch/writer"
            "$scratch/writer" "$root/inputs/bazel-input.bin"
        )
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
        for dir in inputs fresh fresh/bin reopen reopen/bin live-repair live-repair/bin; do
            [ -d "$root/$dir" ] && [ ! -L "$root/$dir" ] || fail "invalid pilot directory $dir"
        done
        for manifest in inputs.sha256 phase-inputs.sha256 live-repair-inputs.sha256; do
            stage_manifest "$root" "$manifest"
        done
        for name in "${assets[@]}"; do
            hash=$(manifest_hash "$root/inputs.sha256" "inputs/$name")
            share_hash=$(manifest_hash "$root/live-repair-inputs.sha256" "live-repair/bin/$name")
            [ "$hash" = "$share_hash" ] || fail "pilot input pin differs across shares: $name"
            # Only open paths covered by the regular-file and size checks
            # in stage_manifest. An unlisted path could block on open.
            case "$name" in
                bazel-live-repair-plan)
                    selector | cmp -s - "$root/inputs/$name" || fail 'wrong pilot selector'
                    continue ;;
                bazel-pins)
                    pins | cmp -s - "$root/inputs/$name" || fail 'wrong pilot asset pins'
                    continue ;;
                bazel-linux-arm64) expected=$bazel_sha; size=56211933 ;;
                bazel-rootfs.tgz) expected=$rootfs_sha; size=29936675 ;;
                bazel-input.bin) expected=$artifact_sha; size=16777253 ;;
                *) continue ;;
            esac
            [ "$hash" = "$expected" ] &&
                [ "$(bytes "$root/inputs/$name")" = "$size" ] &&
                [ "$(bytes "$root/live-repair/bin/$name")" = "$size" ] ||
                fail "wrong size or digest for $name"
        done
        (cd "$root" &&
            for manifest in inputs.sha256 phase-inputs.sha256 live-repair-inputs.sha256; do
                shasum -a 256 -c "$manifest" --quiet || fail "pilot checksum mismatch in $manifest"
            done)
        ;;
    *) fail 'usage: check-kit KIT_BIN | stage KIT_BIN ROOT | check|absent ROOT' ;;
esac
