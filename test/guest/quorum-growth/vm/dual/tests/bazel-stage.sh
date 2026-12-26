#!/bin/bash
# Refusal-only checks. All payloads are small text fixtures.
set -euo pipefail
umask 077
export LC_ALL=C
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
helper=$here/large/bazel-live-repair-stage.sh
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-bazel-stage.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
checked=0

reject() {
    local message=$1
    shift
    if /usr/bin/timeout -k 1 5 /bin/bash "$helper" "$@" >"$tmp/out" 2>"$tmp/err"; then
        printf 'unexpected success for %s\n' "$*" >&2
        exit 1
    fi
    if ! grep -Fq -- "$message" "$tmp/err"; then
        printf 'expected refusal %s for %s\n' "$message" "$*" >&2
        cat "$tmp/err" >&2
        exit 1
    fi
    checked=$((checked + 1))
}

fixture() {
    root=$tmp/$1
    mkdir -p "$root"/{inputs,fresh/bin,reopen/bin,live-repair/bin}
    local asset
    for asset in bazel-live-repair.sh bazel-hit.sh bazel-input.bin bazel-linux-arm64 bazel-rootfs.tgz; do
        printf 'text-only %s\n' "$asset" >"$root/inputs/$asset"
    done
    printf 'shared-large-bazel-live-repair-v1 owner=4\n' >"$root/inputs/bazel-live-repair-plan"
    printf '%s %s\n' \
        2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099 \
        a91d5a93010193712d346d761372b7c9db6dfcf093893161c64ca107f05914f2 >"$root/inputs/bazel-pins"
    cp "$root/inputs/"* "$root/live-repair/bin/"
    printf 'fresh\n' >"$root/fresh/bin/settings"
    printf 'reopen\n' >"$root/reopen/bin/settings"
    printf 'live-repair\n' >"$root/live-repair/bin/settings"
    (
        cd "$root"
        shasum -a 256 -- inputs/* >inputs.sha256
        shasum -a 256 -- fresh/bin/* reopen/bin/* >phase-inputs.sha256
        shasum -a 256 -- live-repair/bin/* >live-repair-inputs.sha256
    )
}

reject 'usage: check|absent ROOT' check
reject 'usage: check|absent ROOT' absent "$tmp" unexpected
mkdir -p "$tmp/stock/fresh/bin"
printf 'fresh\n' >"$tmp/stock/fresh/bin/settings"
/bin/bash "$helper" absent "$tmp/stock"

fixture mixed
reject 'unexpected pilot input' absent "$root"
ln "$root/inputs/bazel-hit.sh" "$root/fresh/bin/bazel-hit.sh"
reject 'fresh/bin/bazel-hit.sh' check "$root"
rm -- "$root/fresh/bin/bazel-hit.sh"
ln -s nowhere "$root/reopen/bin/bazel-pins"
reject 'reopen/bin/bazel-pins' check "$root"

fixture cross-phase-manifest
(cd "$root" && shasum -a 256 -- live-repair/bin/bazel-pins >>phase-inputs.sha256)
reject 'invalid path, count or hash in pilot manifest phase-inputs.sha256' check "$root"

fixture oversized-manifest
head -c 16385 /dev/zero >"$root/inputs.sha256"
reject 'oversized pilot manifest inputs.sha256' check "$root"

fixture excessive-rows
digest=$(cd "$root" && shasum -a 256 -- inputs/bazel-pins | cut -d ' ' -f 1)
for ((i=1; i<=129; i++)); do
    printf '%s  inputs/unused-%s\n' "$digest" "$i"
done >"$root/inputs.sha256"
reject 'invalid path, count or hash in pilot manifest inputs.sha256' check "$root"

fixture duplicate
cp "$root/live-repair-inputs.sha256" "$tmp/duplicate-line"
head -n 1 "$tmp/duplicate-line" >>"$root/live-repair-inputs.sha256"
reject 'invalid path, count or hash in pilot manifest live-repair-inputs.sha256' check "$root"

fixture missing
awk '$2 != "inputs/bazel-hit.sh"' "$root/inputs.sha256" >"$tmp/without-hit"
mv -- "$tmp/without-hit" "$root/inputs.sha256"
reject 'missing or duplicate manifest entry inputs/bazel-hit.sh' check "$root"

# These two inputs are opened directly for comparison. An unlisted FIFO
# must be refused before the comparison can wait for a writer.
for asset in bazel-live-repair-plan bazel-pins; do
    fixture "omitted-$asset"
    awk -v path="inputs/$asset" '$2 != path' "$root/inputs.sha256" >"$tmp/manifest"
    mv -- "$tmp/manifest" "$root/inputs.sha256"
    rm -- "$root/inputs/$asset"
    mkfifo "$root/inputs/$asset"
    reject "missing or duplicate manifest entry inputs/$asset" check "$root"
done

fixture traversal
printf '%s  inputs/../phase-inputs.sha256\n' "$digest" >>"$root/inputs.sha256"
reject 'invalid path, count or hash in pilot manifest inputs.sha256' check "$root"

fixture nonregular
rm -- "$root/live-repair/bin/bazel-input.bin"
mkfifo "$root/live-repair/bin/bazel-input.bin"
reject 'expected regular input' check "$root"

fixture relocated-share
mv -- "$root/live-repair/bin" "$root/live-repair/elsewhere"
ln -s elsewhere "$root/live-repair/bin"
reject 'invalid pilot directory live-repair/bin' check "$root"

fixture oversized-script
head -c 32769 /dev/zero >"$root/inputs/bazel-hit.sh"
reject 'oversized pilot manifest input inputs/bazel-hit.sh' check "$root"

fixture wrong-selector
printf 'shared-large-bazel-live-repair-v1 owner=5\n' >"$root/inputs/bazel-live-repair-plan"
reject 'wrong pilot selector' check "$root"

fixture asymmetric-pins
printf 'changed script\n' >"$root/live-repair/bin/bazel-hit.sh"
(cd "$root" && shasum -a 256 -- live-repair/bin/* >live-repair-inputs.sha256)
reject 'pilot input pin differs across shares: bazel-hit.sh' check "$root"

fixture substitute
reject 'wrong size or digest for bazel-input.bin' check "$root"

mkdir -p "$tmp/kit" "$tmp/empty-stage/inputs"
printf 'text-only launcher\n' >"$tmp/kit/bazel"
printf 'text-only archive\n' >"$tmp/kit/rootfs.tgz"
reject 'wrong size or digest for' stage "$tmp/kit" "$tmp/empty-stage"
[ ! -e "$tmp/empty-stage/inputs/bazel-linux-arm64" ]

printf 'Bazel staging passed %d refusal checks\n' "$checked"
