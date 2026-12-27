#!/bin/bash
# Stage exactly one new pair using only trusted local inputs.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
vm=$here/..
growth=$vm/..
fail() { echo "dual stage: $*" >&2; exit 1; }
profile= disk_loss= live_loss= live_repair= bazel_live_repair= kit=
usage() {
    fail 'usage: stage.sh [--large|--large-disk-loss|--large-live-loss|--large-live-repair|--large-bazel-live-repair KIT_BIN] NEW_TRIAL STOCK_DIR BOOT_DIR ETCD_DIR IMAGE_TEMPLATES TOOL_DIR'
}
case "${1:-}" in
    --large-bazel-live-repair)
        [ "$#" = 8 ] && [ -n "$2" ] || usage
        profile=shared-large-append-v1; live_repair=1; bazel_live_repair=1; kit=$2
        shift 2
        ;;
    --large-live-repair) profile=shared-large-append-v1; live_repair=1; shift ;;
    --large-live-loss) profile=shared-large-append-v1; live_loss=1; shift ;;
    --large-disk-loss) profile=shared-large-append-v1; disk_loss=1; shift ;;
    --large) profile=shared-large-append-v1; shift ;;
esac
[ "$#" = 6 ] || usage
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
if [ -n "$bazel_live_repair" ]; then
    bash "$here/large/bazel-live-repair-stage.sh" check-kit "$kit"
fi

parent=$(cd -- "$(dirname -- "$state")" && pwd -P)
available=$(df -Pk "$parent" | awk 'NR==2 {print $4}')
[[ "$available" =~ ^[0-9]+$ && "$available" -ge 1171875 ]] || fail 'reserve 1.2 GB of physical scratch'
if [ -n "$profile" ]; then
    [ "$available" -ge 3670016 ] || fail 'reserve 3.5 GiB of physical scratch for shared-large'
fi
images=()
uuid_list=
slots=12
if [ -n "$disk_loss" ]; then slots=13; fi
for ((slot=1; slot<=slots; slot++)); do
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
if [ -n "$disk_loss" ]; then
    mkdir -p "$state/disk-loss/bin" "$state/disk-loss/images/node5"
    install -m 0444 "$here/large/disk-loss.sh" "$state/inputs/"
    printf 'shared-large-disk-loss-v1 owner=4\n' >"$state/inputs/disk-loss-plan"
    chmod 0444 "$state/inputs/disk-loss-plan"
fi
if [ -n "$live_loss" ]; then
    mkdir -p "$state/live-loss/bin"
    install -m 0444 "$here/large/live-loss.sh" "$state/inputs/"
    printf 'shared-large-live-loss-v1 owner=4\n' >"$state/inputs/live-loss-plan"
    chmod 0444 "$state/inputs/live-loss-plan"
fi
if [ -n "$live_repair" ]; then
    mkdir -p "$state/live-repair/bin"
    install -m 0444 "$here/large/live-repair.sh" "$here/large/repair-relay.sh" "$state/inputs/"
    printf 'shared-large-live-repair-v1 owner=4\n' >"$state/inputs/live-repair-plan"
    chmod 0444 "$state/inputs/live-repair-plan"
    if [ -n "$bazel_live_repair" ]; then
        bash "$here/large/bazel-live-repair-stage.sh" stage "$kit" "$state"
    fi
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
    if [ "$i" = 12 ]; then
        path=$state/disk-loss/images/node5
    else
        path=$state/fresh/images/node$((i+1))
        mkdir "$path"
    fi
    "$state/dual-host" clone "${images[$i]}" "$path/disk.img"
    chmod 0600 "$path/disk.img"
done
phases=(fresh reopen)
if [ -n "$disk_loss" ]; then phases+=(disk-loss); fi
if [ -n "$live_loss" ]; then phases+=(live-loss); fi
if [ -n "$live_repair" ]; then phases+=(live-repair); fi
for phase in "${phases[@]}"; do
    for item in "$state/inputs/"*; do
        case "$phase:${item##*/}" in
            live-repair:*) ;;
            *:live-repair-plan|*:live-repair.sh|*:repair-relay.sh|*:bazel-*) continue ;;
        esac
        ln -- "$item" "$state/$phase/bin/"
    done
    printf '%s\n' "$phase" >"$state/$phase/bin/settings"
    if [ -z "$profile" ]; then : >"$state/$phase/bin/outage-mode"; fi
done
(
    cd "$state"
    shasum -a 256 -- Image initrd dual-host source-commit inputs/* >inputs.sha256
    shasum -a 256 -- fresh/bin/* reopen/bin/* >phase-inputs.sha256
    if [ -n "$disk_loss" ]; then shasum -a 256 -- disk-loss/bin/* >disk-loss-inputs.sha256; fi
    if [ -n "$live_loss" ]; then shasum -a 256 -- live-loss/bin/* >live-loss-inputs.sha256; fi
    if [ -n "$live_repair" ]; then shasum -a 256 -- live-repair/bin/* >live-repair-inputs.sha256; fi
)
printf 'staged %s source=%s\n' "$state" "$revision"
