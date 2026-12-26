#!/bin/bash
# Stage exactly one new pair using only trusted local inputs.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
vm=$here/..
growth=$vm/..
fail() { echo "dual stage: $*" >&2; exit 1; }
profile=
if [ "${1:-}" = --large ]; then profile=shared-large-append-v1; shift; fi
[ "$#" = 6 ] || fail 'usage: stage.sh [--large] NEW_TRIAL STOCK_DIR BOOT_DIR ETCD_DIR IMAGE_TEMPLATES TOOL_DIR'
state=$1 stock=$2 boot=$3 etcd=$4 templates=$5 tools=$6
[ ! -e "$state" ] && [ ! -L "$state" ] || fail 'trial already exists'
bytes() { stat -f '%z' "$1"; }
digest() { shasum -a 256 -- "$1" | cut -d ' ' -f 1; }
hexbytes() { od -An -v -j "$2" -N "$3" -tx1 "$1" | tr -d '[:space:]'; }
input() {
    [ -f "$1" ] && [ ! -L "$1" ] && [ "$(bytes "$1")" -gt 0 ] &&
        [ "$(bytes "$1")" -le "$2" ] || fail "invalid $1"
}
elf() {
    input "$1" "$2"
    file -b -- "$1" | grep -Eq 'ELF 64-bit LSB executable, ARM aarch64,.*statically linked' ||
        fail "$1 is not a static ARM64 executable"
}
input "$stock/source-commit" 41
revision=$(cat "$stock/source-commit")
[[ "$revision" =~ ^[a-f0-9]{40}$ ]] || fail 'expected exact source SHA'
manifest=$stock/SHA256SUMS
input "$manifest" 256
[ "$(wc -l <"$manifest")" -eq 2 ] || fail 'stock manifest must contain exactly two rows'
for tool in forge-service quorum-growth-probe; do
    elf "$stock/$tool" 100663296
    grep -Fqx "$(digest "$stock/$tool")  $tool" "$manifest" || fail "stock hash mismatch: $tool"
done
input "$boot/Image" 50331648
input "$boot/initrd" 16777216
elf "$etcd/etcd" 33554432
elf "$etcd/etcdctl" 25165824
elf "$tools/dual-relay" 4194304
elf "$tools/dual-client" 8388608
input "$tools/dual-host" 4194304
codesign --verify --strict "$tools/dual-host"

parent=$(cd -- "$(dirname -- "$state")" && pwd -P)
available=$(df -Pk "$parent" | awk 'NR==2 {print $4}')
[[ "$available" =~ ^[0-9]+$ && "$available" -ge 1171875 ]] || fail 'reserve 1.2 GB of physical scratch'
if [ -n "$profile" ]; then
    [ "$available" -ge 3670016 ] || fail 'reserve 3.5 GiB of physical scratch for shared-large'
fi
images=()
uuid_list=
for slot in {1..12}; do
    disk=$templates/node$slot/disk.img
    input "$disk" 805306368
    [ "$(bytes "$disk")" = 805306368 ] &&
        [ "$(stat -f '%b' "$disk")" -le 4096 ] &&
        [ "$(hexbytes "$disk" 1068 4)" = 00000000 ] &&
        [ "$(hexbytes "$disk" 1080 2)" = 53ef ] ||
        fail "expected pristine sparse ext4 template for slot $slot"
    uuid=$(hexbytes "$disk" 1128 16)
    [[ "${#uuid}" = 32 && "$uuid" != 00000000000000000000000000000000 && " $uuid_list " != *" $uuid "* ]] ||
        fail "duplicate or invalid filesystem identity at slot $slot"
    images+=("$disk")
    uuid_list="$uuid_list $uuid"
done

mkdir -- "$state"
mkdir -p "$state"/{fresh,reopen}/bin "$state/inputs" "$state/fresh/images"
cp -- "$boot/Image" "$boot/initrd" "$stock/source-commit" "$state/"
install -m 0555 "$tools/dual-host" "$state/dual-host"
codesign --verify --strict "$state/dual-host"
for tool in forge-service quorum-growth-probe; do
    install -m 0555 "$stock/$tool" "$state/inputs/$tool"
    grep -Fqx "$(digest "$state/inputs/$tool")  $tool" "$manifest" || fail "input changed while staging: $tool"
done
install -m 0555 "$etcd/etcd" "$etcd/etcdctl" "$state/inputs/"
install -m 0555 "$tools/dual-client" "$state/inputs/client"
install -m 0555 "$tools/dual-relay" "$state/inputs/relay"
install -m 0444 "$here"/guest/*.sh "$state/inputs/"
install -m 0444 "$vm"/{outage-control,outage}.sh "$growth"/{outage-evidence,debt}.sh "$state/inputs/"
# Reuse the stock lifecycle scripts. Wire only their fixed executable
# references into the private guest tool directory, including voter health.
for tool in forge-service etcd etcdctl; do
    if [ "$tool" = forge-service ]; then script=owner; else script=voter; fi
    [ "$(grep -Ec "/host/$tool([[:space:]]|$)" "$vm/$script.sh")" -eq 2 ] ||
        fail "unexpected $script executable wiring for $tool"
done
sed -e 's|/host/forge-service guest-owner|"$DUAL_TOOLS_DIR/forge-service" guest-owner|' \
    -e 's|\[ -x /host/forge-service \]|[ -x "$DUAL_TOOLS_DIR/forge-service" ]|' \
    "$vm/owner.sh" >"$state/inputs/owner.sh"
sed -e 's|/host/etcdctl \\|"$DUAL_TOOLS_DIR/etcdctl" \\|' \
    -e 's|start_daemon /host/etcd |start_daemon "$DUAL_TOOLS_DIR/etcd" |' \
    -e 's|\[ -x /host/etcd \] \&\& \[ -x /host/etcdctl \]|[ -x "$DUAL_TOOLS_DIR/etcd" ] \&\& [ -x "$DUAL_TOOLS_DIR/etcdctl" ]|' \
    "$vm/voter.sh" >"$state/inputs/voter.sh"
for tool in forge-service etcd etcdctl; do
    if [ "$tool" = forge-service ]; then script=owner; else script=voter; fi
    [ "$(grep -Fc "\$DUAL_TOOLS_DIR/$tool\"" "$state/inputs/$script.sh")" -eq 2 ] ||
        fail "could not redirect $script executable $tool"
done
if [ -n "$profile" ]; then
    printf '%s\n' "$profile" >"$state/inputs/profile"
    chmod 0444 "$state/inputs/profile"
    install -m 0444 "$here/large/control-large.sh" "$here/large/spool.sh" "$state/inputs/"
    sh "$here/large/owner-profile.sh" "$state/inputs/owner.sh" >"$state/inputs/owner.large"
    mv -- "$state/inputs/owner.large" "$state/inputs/owner.sh"
fi
chmod 0444 "$state/inputs/"{owner,voter}.sh
for tool in forge-service quorum-growth-probe etcd etcdctl client relay; do
    path=$state/inputs/$tool
    printf '%s %s %s\n' "$tool" "$(bytes "$path")" "$(digest "$path")"
done >"$state/inputs/executables"
chmod 0444 "$state/inputs/executables"
install -m 0444 "$growth/run.sh" "$state/inputs/growth.sh"
chmod 0444 "$state/"{Image,initrd,source-commit}
for i in "${!images[@]}"; do
    path=$state/fresh/images/node$((i+1))
    mkdir "$path"
    "$state/dual-host" clone "${images[$i]}" "$path/disk.img"
    chmod 0600 "$path/disk.img"
done
for phase in fresh reopen; do
    for item in "$state/inputs/"*; do ln -- "$item" "$state/$phase/bin/"; done
    printf '%s\n' "$phase" >"$state/$phase/bin/settings"
    if [ -z "$profile" ]; then : >"$state/$phase/bin/outage-mode"; fi
done
(
    cd "$state"
    shasum -a 256 -- Image initrd dual-host source-commit inputs/* >inputs.sha256
    shasum -a 256 -- fresh/bin/* reopen/bin/* >phase-inputs.sha256
)
printf 'staged %s source=%s\n' "$state" "$revision"
