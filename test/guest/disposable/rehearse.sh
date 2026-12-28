#!/bin/bash
# Replay disposable cache profiles across fresh, cold and recovery boots.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
fail() { echo "disposable rehearsal: $*" >&2; exit 1; }
[[ $# == 5 || ( $# == 6 && $6 == --fleet ) ||
   ( $# == 8 && ( $6 == --bazel || $6 == --bazel-live ) && $7 = /* && $8 =~ ^[0-9a-f]{40}$ ) ||
   ( $# == 7 && $6 == --rolling && $7 =~ ^[0-9a-f]{40}$ ) ]] ||
    fail 'usage: rehearse.sh NEW_LAB TOOLS STOCK BOOT EMPTY_EXT4_IMAGE [--fleet|--bazel|--bazel-live ABS_BUNDLE EXPECTED_REVISION|--rolling EXPECTED_REVISION]'
lab=$1 tools=$2 stock=$3 boot=$4 empty=$5
shift 5
phases=(fresh reopen)
bundle=
reviewed=
verify_mode=()
if [[ ${1:-} == --rolling ]]; then
    reviewed=$2
    phases+=(steady)
    set -- --rolling
fi
[[ $lab = /* && ! -e $lab && ! -L $lab ]] || fail 'expected a new absolute trial path'
[[ $(uname -sm) = 'Darwin arm64' ]] || fail 'requires Apple silicon virtualization'
file_ok() {
    [[ -f $1 && ! -L $1 && -s $1 && $(stat -f '%z' "$1") -le $2 ]] || fail "bad input $1"
}
digest() { shasum -a 256 -- "$1" | cut -d ' ' -f 1; }
check() {
    local name=$2 manifest=$1/$3 source=$1/$2
    file_ok "$source" 134217728
    grep -Fqx "$(digest "$source")  $name" "$manifest" || fail "input mismatch for $name"
    if [[ $# == 4 ]]; then
        cmp "$source" "$4/$name" || fail "staged file differs for $name"
    fi
}
slots=(1 2 3 4 5 6)
guest_inputs=(run.sh probe.sh relay)
stable_markers=(members)
verify=$here/verify.sh
if [[ ${1:-} == --bazel || ${1:-} == --bazel-live ]]; then
    slots+=(7)
    phases+=(restored)
    guest_inputs+=(bazel-run.sh bootstrap.sh client.sh fixture.sh BUILD.bazel refusal-proof)
    bundle=$2
    reviewed=$3
    if [[ $1 == --bazel-live ]]; then
        slots+=(8 9)
        phases+=(steady)
        guest_inputs+=(fleet.sh live.sh)
        verify_mode=(--live)
    fi
    set -- "$1"
    verify=$here/bazel/verify.sh
    sh -n "$verify"
    file_ok "$bundle/inputs.sha256" 65536
    for name in bazel rootfs.tgz; do check "$bundle" "$name" inputs.sha256; done
    [[ $(digest "$bundle/bazel") = 2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099 ]] ||
        fail 'expected the pinned Bazel 7.6.1 linux-arm64 binary'
elif [[ $# == 1 ]]; then
    slots+=(7)
    guest_inputs+=(fleet.sh)
    stable_markers+=(candidate roots)
    verify=$here/fleet-verify.sh
    if [[ $1 == --rolling ]]; then
        guest_inputs+=(rolling.sh)
        stable_markers+=(original-1 original-2)
        verify=$here/rolling-verify.sh
    fi
    [[ -f $verify ]] || fail "missing verifier $verify"
    sh -n "$verify"
fi
file_ok "$tools/inputs.sha256" 2048
for name in host test-relay "${guest_inputs[@]}"; do check "$tools" "$name" inputs.sha256; done
codesign --verify --strict "$tools/host"
file_ok "$stock/SHA256SUMS" 256
file_ok "$stock/source-commit" 41
[[ $(cat "$stock/source-commit") =~ ^[0-9a-f]{40}$ ]] || fail 'missing service revision'
if [[ -n $reviewed ]]; then
    printf '%s\n' "$reviewed" | cmp -s - "$stock/source-commit" || fail 'unexpected service revision'
fi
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
if [[ -n $bundle ]]; then
    cmp "$boot/Image" "$lab/Image" || fail 'staged kernel differs from boot input'
    cmp "$boot/initrd" "$lab/initrd" || fail 'staged initrd differs from boot input'
fi
cmp "$stock/source-commit" "$lab/source-commit" || fail 'staged revision differs'
check "$tools" host inputs.sha256 "$lab"
for i in "${slots[@]}"; do
    mkdir -p "$lab/images/node$i"
    cp -c "$empty" "$lab/images/node$i/disk.img"
    chmod 0600 "$lab/images/node$i/disk.img"
done
for phase in "${phases[@]}"; do
    bin=$lab/$phase/bin
    mkdir -p "$bin"
    if [[ -n $bundle ]]; then
        cp -c "$bundle/bazel" "$bundle/rootfs.tgz" "$bin/"
        for name in bazel rootfs.tgz; do
            cmp "$bundle/$name" "$bin/$name" || fail "staged bundle file differs: $phase/bin/$name"
        done
    fi
    cp -c "$stock/forge-service" "$stock/quorum-probe" "$bin/"
    for name in forge-service quorum-probe; do check "$stock" "$name" SHA256SUMS "$bin"; done
    for name in "${guest_inputs[@]}"; do
        cp -c "$tools/$name" "$bin/"
        check "$tools" "$name" inputs.sha256 "$bin"
    done
done
cd -- "$lab"
codesign --verify --strict host
inputs=(Image initrd host source-commit)
for phase in "${phases[@]}"; do inputs+=("$phase/bin/"*); done
shasum -a 256 "${inputs[@]}" >inputs.sha256
preboot_inputs_sha256=
if [[ -n $bundle ]]; then
    preboot_inputs_sha256=$(digest inputs.sha256)
    printf 'FORGE_DISPOSABLE_BAZEL_PREBOOT sha256=%s revision=%s\n' \
        "$preboot_inputs_sha256" "$reviewed"
fi
check_preboot_inputs() {
    [[ $(digest inputs.sha256) == "$preboot_inputs_sha256" ]] || fail 'preboot inputs.sha256 changed during the trial'
}
check_phase() {
    if [[ -z $bundle ]]; then
        shasum -a 256 -c inputs.sha256 --quiet
        return
    fi
    # Only this boot's files and common inputs are attached. Verify the
    # complete manifest again when replaying the three archived receipts.
    awk -v prefix="$1/bin/" '!index($2,"/") || index($2,prefix)==1' inputs.sha256 |
        shasum -a 256 -c --quiet
}
for phase in "${phases[@]}"; do
    if [[ -n $bundle ]]; then check_preboot_inputs; fi
    check_phase "$phase"
    if [[ $phase == steady && -z $bundle ]]; then
        shasum -a 256 -c reopen/evidence.sha256 --quiet
        cmp fresh/bin/members reopen/bin/members || fail 'membership changed before replacement'
        cp -c reopen/bin/members steady/bin/retired-map
        cmp reopen/bin/members steady/bin/retired-map || fail 'retired slot identity was lost'
        shasum -a 256 steady/bin/retired-map >>inputs.sha256
    fi
    if ! ./host "$PWD" "$phase" "$@" >"$phase/host.log" 2>&1; then
        tail -n 12 "$phase/host.log" >&2
        fail "inspect $PWD/$phase"
    fi
    if [[ -n $bundle ]]; then check_preboot_inputs; fi
    check_phase "$phase"
    if [[ -n $bundle ]]; then
        (cd "$phase"; shasum -a 256 ./*.log bin/* | sed 's|  \./|  |' >evidence.sha256)
    else
        shasum -a 256 "$phase/"*.log "$phase/bin/"* >"$phase/evidence.sha256"
    fi
done
if [[ -n $bundle ]]; then exec sh "$verify" "$PWD" "$reviewed" "$preboot_inputs_sha256" ${verify_mode[@]+"${verify_mode[@]}"}; fi
for marker in "${stable_markers[@]}"; do
    cmp "fresh/bin/$marker" "reopen/bin/$marker" || fail "$marker changed across boots"
done
if [[ -n $reviewed ]]; then
    for marker in members candidate roots active-1 active-2; do
        cmp "reopen/bin/$marker" "steady/bin/$marker" || fail "$marker changed after replacement"
    done
fi
for phase in "${phases[@]}"; do shasum -a 256 -c "$phase/evidence.sha256" --quiet; done
sh "$verify" "$PWD"
