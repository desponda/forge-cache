#!/bin/sh
set -eu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/sbin TMPDIR=/run
fail() { printf 'DUAL_FAIL slot=%s %s\n' "${id:-?}" "$*" >&2; exit 1; }
id= groups= owner4_rejoin=
IFS= read -r cmdline </proc/cmdline
for word in $cmdline; do
    case "$word" in
        forgeid=[1-9]|forgeid=1[012]) [ -z "$id" ] || fail 'duplicate slot'; id=${word#*=};;
        forgegroups=4) [ -z "$groups" ] || fail 'duplicate topology'; groups=4;;
        forgeowner4rejoin=1) [ -z "$owner4_rejoin" ] || fail 'duplicate owner rejoin selector'; owner4_rejoin=1;;
        forgeowner4rejoin=*) fail 'invalid owner rejoin selector';;
        forgeid=*|forgegroups=*) fail 'invalid topology';;
    esac
done
[ -n "$id" ] && [ "$groups" = 4 ] || fail 'missing private topology'
phase=$(cat /host/settings)
case "$phase" in fresh|reopen|disk-loss|live-loss|live-repair) ;; *) fail 'unexpected phase';; esac
case "$owner4_rejoin:$phase:$id" in
    :*) ;;
    1:live-repair:5) ;;
    *) fail 'owner rejoin selector is valid only on slot 5 in live-repair';;
esac
read -r boot </proc/sys/kernel/random/boot_id
mkdir -p /run /data
awk '$2=="/host" && $3=="virtiofs" && $4 ~ /(^|,)ro(,|$)/ {n++}
     $2=="/data" || $2 ~ /^\/data\// {bad=1}
     END {exit n!=1 || bad}' /proc/mounts || fail 'unexpected mount layout'
DUAL_PROFILE=standard
if [ -e /host/profile ] || [ -L /host/profile ]; then
    [ -f /host/profile ] && [ ! -L /host/profile ] &&
        printf '%s\n' shared-large-append-v1 | cmp -s - /host/profile || fail 'invalid profile marker'
    [ ! -e /host/outage-mode ] && [ ! -L /host/outage-mode ] ||
        fail 'standard outage markers are incompatible with shared-large'
    DUAL_PROFILE=shared-large-append-v1
fi
export DUAL_PROFILE
role_phase=$phase
if [ "$phase" = disk-loss ]; then
    [ "$DUAL_PROFILE" = shared-large-append-v1 ] &&
        [ -f /host/disk-loss-plan ] && [ ! -L /host/disk-loss-plan ] &&
        printf 'shared-large-disk-loss-v1 owner=4\n' | cmp -s - /host/disk-loss-plan ||
        fail 'invalid disk-loss selector'
    role_phase=reopen
    if [ "$id" = 5 ]; then role_phase=fresh; fi
elif [ "$phase" = live-loss ]; then
    [ "$DUAL_PROFILE" = shared-large-append-v1 ] &&
        [ -f /host/settings ] && [ ! -L /host/settings ] &&
        printf 'live-loss\n' | cmp -s - /host/settings &&
        [ -f /host/live-loss-plan ] && [ ! -L /host/live-loss-plan ] &&
        printf 'shared-large-live-loss-v1 owner=4\n' | cmp -s - /host/live-loss-plan ||
        fail 'invalid live-loss selector'
    role_phase=reopen
elif [ "$phase" = live-repair ]; then
    [ "$DUAL_PROFILE" = shared-large-append-v1 ] &&
        [ -f /host/live-repair-plan ] && [ ! -L /host/live-repair-plan ] &&
        printf 'shared-large-live-repair-v1 owner=4\n' | cmp -s - /host/live-repair-plan ||
        fail 'invalid live-repair selector'
    if [ "$owner4_rejoin" = 1 ]; then
        for marker in owner4-cut owner4-routes-closed; do
            [ -f "/host/$marker" ] && [ ! -L "/host/$marker" ] && [ ! -s "/host/$marker" ] ||
                fail "missing owner rejoin fence $marker"
        done
        for marker in owner4-rejoined owner4-routes-ready owner4-repair-complete; do
            [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] ||
                fail "stale owner rejoin marker $marker"
        done
    else
        for marker in owner4-cut owner4-routes-closed owner4-rejoined owner4-routes-ready owner4-repair-complete; do
            [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] ||
                fail "stale live-repair marker $marker"
        done
    fi
    role_phase=reopen
    unset DUAL_OWNER4_REJOIN
    if [ "$owner4_rejoin" = 1 ]; then export DUAL_OWNER4_REJOIN=1; fi
fi
DUAL_BAZEL_LIVE_REPAIR=0
bazel_plan=/host/bazel-live-repair-plan
if [ -e "$bazel_plan" ] || [ -L "$bazel_plan" ]; then
    [ "$phase" = live-repair ] && [ "$DUAL_PROFILE" = shared-large-append-v1 ] &&
        [ -f "$bazel_plan" ] && [ ! -L "$bazel_plan" ] &&
        printf 'shared-large-bazel-live-repair-v1 owner=4\n' | cmp -s - "$bazel_plan" ||
        fail 'invalid Bazel live-repair selector'
    DUAL_BAZEL_LIVE_REPAIR=1
fi
DUAL_PHASE=$phase
export DUAL_PHASE DUAL_BAZEL_LIVE_REPAIR
for mod in virtio_blk virtio_net ext4; do timeout -k 1 8 modprobe "$mod"; done
timeout -k 1 12 mount -t ext4 -o rw,noatime /dev/vda /data
printf 'DUAL_BOOT slot=%s phase=%s boot=%s\n' "$id" "$phase" "$boot"

if [ "$DUAL_PROFILE" = shared-large-append-v1 ]; then
    printf 'DUAL_LARGE_PROFILE slot=%s phase=%s boot=%s profile=%s\n' "$id" "$phase" "$boot" "$DUAL_PROFILE"
fi

# The initrd supplies /tmp as tmpfs. Keep binary copies off the test disks
# and fail closed if a different initrd does not provide that layout.
awk '$2 == "/tmp" && $3 == "tmpfs" && $4 ~ /(^|,)rw(,|$)/ && $4 !~ /(^|,)noexec(,|$)/ {n++}
     END {exit n!=1}' /proc/mounts || fail 'requires executable guest tmpfs at /tmp'
case "$id" in
    1) role=controller ;;
    [2-7]) role=owner ;;
    8|9|10) role=voter ;;
    11|12) role=router ;;
esac
DUAL_TOOLS_DIR=$(mktemp -d /tmp/forge-dual-tools.XXXXXX)
export DUAL_TOOLS_DIR
timeout -k 1 20 sh /host/stage-tools.sh "$role" "$role_phase" /host "$DUAL_TOOLS_DIR" ||
    fail 'could not stage verified guest executables'

iface() {
    expected_mac=$(printf '02:46:43:00:%02x:%02x' "$id" "$1")
    found=
    for link in /sys/class/net/eth*; do
        [ -r "$link/address" ] || continue
        read -r mac <"$link/address"
        if [ "$mac" = "$expected_mac" ]; then
            [ -z "$found" ] || fail 'duplicate private interface'
            found=${link##*/}
        fi
    done
    [ -n "$found" ] || fail "missing MAC $expected_mac"
    ip link set "$found" up
    dev=$found
}

case "$id" in
    1)
        ip link set lo up
        for net in 0 1; do
            iface "$net"
            for octet in 1 5 9; do ip addr add "192.0.2.$((12 * net + octet))/30" dev "$dev"; done
        done
        iface 2; ip addr add 198.51.100.1/24 dev "$dev"
        iface 3; ip addr add 203.0.113.10/24 dev "$dev"
        if [ "$DUAL_PROFILE" = shared-large-append-v1 ]; then
            sh /host/control-large.sh "$phase" "$boot"
        else
            sh /host/control.sh "$phase" "$boot"
        fi
        ;;
    [2-7]) sh /host/owner.sh "$((id - 1))" "$role_phase";;
    8|9|10) sh /host/voter.sh "$((id - 7))" "$role_phase";;
    11|12)
        ip link set lo up
        iface 3; ip addr add "203.0.113.$id/24" dev "$dev"
        sh /host/router.sh "$id" "$role_phase" "$boot"
        ;;
esac
timeout -k 1 8 sync
timeout -k 1 12 umount /data
