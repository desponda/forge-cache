#!/bin/zsh
# Stage a controller-only preflight from a verified, stopped dual-large run.
# stage only checks/copies inputs and builds the small host adapter.
# launch is the separate operator-authorized VM action.
set -euo pipefail
umask 077
export LC_ALL=C
unset CDPATH
bazel_sha=2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099
rootfs_sha=a91d5a93010193712d346d761372b7c9db6dfcf093893161c64ca107f05914f2
here=${0:A:h}
dual=${here:h}
fail() { print -u2 -- "Bazel preflight: $*"; exit 1; }
sha() { shasum -a 256 -- "$1" | cut -d ' ' -f 1; }
bytes() { stat -f '%z' -- "$1"; }
disk_id() { stat -f '%d:%i:%z:%m' -- "$1"; }
plain() { [[ -f $1 && ! -L $1 && -s $1 ]] || fail "expected regular input $1"; }
headroom() {
    local kib
    kib=$(df -Pk -- "$1" | awk 'NR==2 {print $4}')
    [[ $kib == <-> && $kib -ge 1048576 ]] || fail 'reserve 1 GiB of free APFS scratch'
}
pinned() {
    local root=$1 name=$2 expected
    plain "$root/$name"
    expected=$(awk -v name="$name" '$2==name {n++; print $1} END {if(n!=1) exit 1}' "$root/inputs.sha256")
    [[ $(sha "$root/$name") == "$expected" ]] || fail "source manifest mismatch for $name"
}

[[ $(uname -s) == Darwin && $(uname -m) == arm64 ]] ||
    fail 'requires an Apple silicon host'
case "${1:-}" in
    stage)
        [[ $# == 5 ]] || fail 'usage: stage NEW_STAGE STOPPED_DUAL_ROOT KIT_BIN SHARED_WORKER_LOCK'
        root=${2:A} source=${3:A} kit=${4:A} lock_arg=$5
        [[ ! -e $2 && ! -L $2 && -d ${root:h} ]] || fail 'stage must be a new directory'
        ;;
    launch)
        [[ $# == 3 ]] || fail 'usage: launch STAGE SHARED_WORKER_LOCK'
        root=${2:A} lock_arg=$3
        [[ -d $2 && ! -L $2 ]] || fail 'missing private stage'
        ;;
    *) fail 'usage: stage NEW_STAGE STOPPED_DUAL_ROOT KIT_BIN LOCK | launch STAGE LOCK';;
esac
[[ -f $lock_arg && ! -L $lock_arg ]] || fail "expected existing lock $lock_arg"
lock=${lock_arg:A}
zmodload zsh/system
zsystem flock -t 1 -f worker "$lock" || fail 'shared guest worker is busy'
headroom "${root:h}"
set -o noclobber

if [[ $1 == launch ]]; then
    [[ $(cat "$root/worker-lock.id") == "$(stat -f '%d:%i' -- "$lock")" ]] ||
        fail 'launch must hold the same shared lock as staging'
    [[ ! -e "$root/serial.log" && ! -L "$root/serial.log" ]] || fail 'stage was already launched'
    plain "$root/disk.img"
    [[ $(disk_id "$root/disk.img") == "$(cat "$root/clone.id")" ]] ||
        fail 'staged image changed before launch'
    (cd "$root" && shasum -a 256 -c stage.sha256 --quiet)
    codesign --verify --strict "$root/preflight-vm"
    /usr/bin/timeout -k 5 155 "$root/preflight-vm" "$root" >"$root/host.log" 2>"$root/host.err" ||
        fail "preflight VM failed; preserve $root"
    # hvc0 emits CRLF. Normalize one trailing CR, never interior bytes.
    awk -v bazel="$bazel_sha" -v runtime="$rootfs_sha" '
        { sub(/\r$/, "") }
        /^DUAL_BAZEL stage=prepare / {
            boot=$3
            if (stage!=0 || boot!~/^boot=[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/ ||
                $0!="DUAL_BAZEL stage=prepare " boot " bazel_sha=" bazel " rootfs_sha=" runtime) bad=1
            stage=1
            next
        }
        /^DUAL_BAZEL stage=preflight / {
            if (stage!=1 || $3!=boot || NF!=14 ||
                $0!~/^DUAL_BAZEL stage=preflight boot=[a-f0-9-]+ endpoint=none hits=0 local=1 sha256=34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3 size=16777253 generation=none placement_revision=none receipt_revision=none free_with_base_kib=[1-9][0-9]* free_kib=[1-9][0-9]* elapsed_seconds=[0-9]+$/) bad=1
            stage=2
            next
        }
        /^DUAL_BAZEL_PREFLIGHT_UNMOUNTED$/ {if(stage!=2) bad=1; stage=3; next}
        /^FORGE_VM_EXIT=/ {if(stage!=3 || $0!="FORGE_VM_EXIT=0") bad=1; stage=4; next}
        /^(DUAL_BAZEL|FORGE_VM_EXIT)/ {bad=1}
        END {exit (bad || stage!=4)}
    ' "$root/serial.log" || fail "missing clean local-build and poweroff receipts in $root/serial.log"
    grep '^DUAL_BAZEL stage=preflight ' "$root/serial.log"
    exit 0
fi

plain "$source/inputs.sha256"
[[ $(bytes "$source/inputs.sha256") -le 16384 ]] || fail 'oversized source manifest'
for name in Image initrd dual-host inputs/forge-service inputs/profile; do pinned "$source" "$name"; done
printf 'shared-large-append-v1\n' | cmp -s - "$source/inputs/profile" || fail 'expected the shared-large stage'
codesign --verify --strict "$source/dual-host"
disk=$source/fresh/images/node1/disk.img
plain "$disk"
[[ $(bytes "$disk") == 805306368 && $(stat -f '%l' -- "$disk") == 1 ]] ||
    fail 'expected one independent 768 MiB controller image'

plain "$kit/bazel"
plain "$kit/rootfs.tgz"
[[ $(bytes "$kit/bazel") == 56211933 && $(sha "$kit/bazel") == "$bazel_sha" &&
    $(bytes "$kit/rootfs.tgz") == 29936675 && $(sha "$kit/rootfs.tgz") == "$rootfs_sha" ]] ||
    fail 'expected the pinned installed-kit ARM64 Bazel and Debian rootfs'
file -b -- "$kit/bazel" | grep -Fq 'ARM aarch64' || fail 'Bazel must be ARM64 Linux'

mkdir -- "$root"
mkdir "$root/bin"
/usr/bin/timeout -k 2 20 "$source/dual-host" verify-large "$source" >"$root/source.verification" ||
    fail 'source lacks a complete stopped large reopen'
id_before=$(disk_id "$disk")
"$source/dual-host" clone "$disk" "$root/disk.img"
clone_id=$(disk_id "$root/disk.img")
[[ $(disk_id "$disk") == "$id_before" && ${clone_id%:*:*} != "${id_before%:*:*}" &&
    $(bytes "$root/disk.img") == 805306368 ]] || fail 'expected an unchanged source and a different clone inode'
printf '%s\n' "$id_before" >"$root/source-disk.id"
printf '%s\n' "$clone_id" >"$root/clone.id"
printf '%s\n' "$(stat -f '%d:%i' -- "$lock")" >"$root/worker-lock.id"
for name in Image initrd; do install -m 0444 "$source/$name" "$root/$name"; done
install -m 0555 "$source/inputs/forge-service" "$root/bin/forge-service"
install -m 0444 "$kit/bazel" "$root/bin/bazel-linux-arm64"
install -m 0444 "$kit/rootfs.tgz" "$root/bin/bazel-rootfs.tgz"
install -m 0555 "$here/bazel-hit.sh" "$root/bin/bazel-hit.sh"
sh "$here/bazel-hit.sh" artifact "$root/bin/bazel-input.bin"
chmod 0444 "$root/bin/bazel-input.bin"
printf '%s %s\n' "$bazel_sha" "$rootfs_sha" >"$root/bin/bazel-pins"
for name in Image initrd; do
    pinned "$source" "$name"
    cmp -s "$source/$name" "$root/$name"
done
pinned "$source" inputs/forge-service
cmp -s "$source/inputs/forge-service" "$root/bin/forge-service"
[[ $(sha "$root/bin/bazel-linux-arm64") == "$bazel_sha" &&
    $(sha "$root/bin/bazel-rootfs.tgz") == "$rootfs_sha" ]] || fail 'runtime inputs changed during staging'
cat >"$root/bin/run.sh" <<'GUEST'
#!/bin/sh
set -efu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin
mounted=0
cleanup() {
    code=$?
    trap - EXIT
    if [ "$code" -ne 0 ]; then
        for name in version.err build.log; do
            evidence=/data/bazel-hit/root/lab/out/preflight/$name
            if [ -f "$evidence" ]; then tail -c 3072 "$evidence" >&2; fi
        done
    fi
    if [ "$mounted" = 1 ]; then
        timeout -k 1 8 sync || code=1
        timeout -k 1 8 umount /data || code=1
    fi
    if [ "$code" -eq 0 ]; then printf 'DUAL_BAZEL_PREFLIGHT_UNMOUNTED\n'; fi
    exit "$code"
}
trap cleanup EXIT
trap 'exit 143' TERM HUP
for driver in virtio_blk ext4; do timeout -k 1 8 modprobe "$driver"; done
mkdir -p /data
timeout -k 1 12 mount -t ext4 -o rw,noatime /dev/vda /data
mounted=1
read -r bazel rootfs </host/bazel-pins
sh /host/bazel-hit.sh prepare "$bazel" "$rootfs"
sh /host/bazel-hit.sh preflight
GUEST
chmod 0444 "$root/bin/run.sh" "$root/bin/bazel-pins"
xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
    -module-cache-path "$root/swift-cache" "$here/bazel-preflight.swift" \
    "$dual/host/SerialCapture.swift" -o "$root/preflight-vm"
codesign --force --sign - --entitlements "${dual:h}/host/virtualization.plist" "$root/preflight-vm"
codesign --verify --strict "$root/preflight-vm"
(cd "$root" && shasum -a 256 -- Image initrd preflight-vm clone.id worker-lock.id bin/* >stage.sha256)
print -r -- "$root"
