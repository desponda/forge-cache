#!/bin/bash
# One fresh boot and one cold replay of a disposable cache.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
fail() { echo "disposable rehearsal: $*" >&2; exit 1; }
[[ $# == 5 || ( $# == 6 && $6 == --fleet ) ]] ||
    fail 'usage: rehearse.sh NEW_LAB TOOLS STOCK BOOT EMPTY_EXT4_IMAGE [--fleet]'
lab=$1 tools=$2 stock=$3 boot=$4 empty=$5
shift 5
[[ $lab = /* && ! -e $lab && ! -L $lab ]] || fail 'expected a new absolute trial path'
[[ $(uname -sm) = 'Darwin arm64' ]] || fail 'requires Apple silicon virtualization'
file_ok() {
    [[ -f $1 && ! -L $1 && -s $1 && $(stat -f '%z' "$1") -le $2 ]] || fail "bad input $1"
}
digest() { shasum -a 256 -- "$1" | cut -d ' ' -f 1; }
check() {
    file_ok "$1/$2" 134217728
    grep -Fqx "$(digest "$1/$2")  $2" "$1/$3" || fail "input mismatch for $2"
}
slots=(1 2 3 4 5 6)
guest_inputs=(run.sh probe.sh relay)
stable_markers=(members)
verify=$here/verify.sh
if [[ $# == 1 ]]; then
    slots+=(7)
    guest_inputs+=(fleet.sh)
    stable_markers+=(candidate roots)
    verify=$here/fleet-verify.sh
    [[ -f $verify ]] || fail "missing fleet verifier $verify"
    sh -n "$verify"
fi
file_ok "$tools/inputs.sha256" 1024
for name in host test-relay "${guest_inputs[@]}"; do check "$tools" "$name" inputs.sha256; done
codesign --verify --strict "$tools/host"
file_ok "$stock/SHA256SUMS" 256
file_ok "$stock/source-commit" 41
[[ $(cat "$stock/source-commit") =~ ^[0-9a-f]{40}$ ]] || fail 'missing service revision'
for name in forge-service quorum-probe; do check "$stock" "$name" SHA256SUMS; done
file_ok "$boot/Image" 50331648
file_ok "$boot/initrd" 16777216
file_ok "$empty" 805306368
[[ $(stat -f '%z' "$empty") = 805306368 &&
   $(od -An -v -j 1068 -N 4 -tx1 "$empty" | tr -d '[:space:]') = 00000000 &&
   $(od -An -v -j 1080 -N 2 -tx1 "$empty" | tr -d '[:space:]') = 53ef ]] ||
    fail 'expected a never-mounted 768 MiB ext4 template'

# Only the fresh clones are ever writable by the guests.
mkdir -- "$lab"
cp -c "$boot/Image" "$boot/initrd" "$tools/host" "$stock/source-commit" "$lab/"
for i in "${slots[@]}"; do
    mkdir -p "$lab/images/node$i"
    cp -c "$empty" "$lab/images/node$i/disk.img"
    chmod 0600 "$lab/images/node$i/disk.img"
done
for phase in fresh reopen; do
    bin=$lab/$phase/bin
    mkdir -p "$bin"
    cp -c "$stock/forge-service" "$stock/quorum-probe" "$bin/"
    for name in "${guest_inputs[@]}"; do cp -c "$tools/$name" "$bin/"; done
done
cd -- "$lab"
codesign --verify --strict host
shasum -a 256 Image initrd host source-commit fresh/bin/* reopen/bin/* >inputs.sha256
for phase in fresh reopen; do
    shasum -a 256 -c inputs.sha256 --quiet
    if ! ./host "$PWD" "$phase" "$@" >"$phase/host.log" 2>&1; then
        tail -n 12 "$phase/host.log" >&2
        fail "inspect $PWD/$phase"
    fi
    shasum -a 256 -c inputs.sha256 --quiet
    shasum -a 256 "$phase/"*.log "$phase/bin/"* >"$phase/evidence.sha256"
done
for marker in "${stable_markers[@]}"; do
    cmp "fresh/bin/$marker" "reopen/bin/$marker" || fail "$marker changed across boots"
done
shasum -a 256 -c fresh/evidence.sha256 --quiet
shasum -a 256 -c reopen/evidence.sha256 --quiet
sh "$verify" "$PWD"
