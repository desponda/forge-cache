#!/bin/sh
# Independent ext4 volumes with a single read-only share for executables
# and host signals. The host has no interface on the three guest networks.
set -efu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin
fail() { printf 'GROWTH_BOOT_FAIL %s\n' "$*" >&2; exit 1; }
[ "$#" = 0 ] || fail 'unexpected boot arguments'
id= groups=
IFS= read -r cmdline </proc/cmdline
for field in $cmdline; do
    case "$field" in
        forgeid=[1-9]|forgeid=10) [ -z "$id" ] || fail 'duplicate id'; id=${field#*=} ;;
        forgegroups=3) [ -z "$groups" ] || fail 'duplicate network count'; groups=3 ;;
        forgeid=*|forgegroups=*) fail 'invalid boot topology' ;;
    esac
done
[ "$groups" = 3 ] && [ -n "$id" ] || fail 'require ten guests on three networks'
[ -f /host/settings ] && [ ! -L /host/settings ] && [ "$(wc -c </host/settings)" -le 8 ] ||
    fail 'missing launcher phase'
phase=$(cat /host/settings)
case "$phase" in fresh|reopen) ;; *) fail 'unknown phase' ;; esac
for marker in go stop; do
    [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] || fail "stale $marker"
done
for module in virtio_blk virtio_net ext4; do timeout -k 1 10 modprobe "$module"; done
mkdir -p /run /data
awk '$2=="/data" || $2 ~ /^\/data\// {bad=1}
     $2=="/host" {n++; if ($3=="virtiofs" && $4 ~ /(^|,)ro(,|$)/) ro++}
     END {exit bad || n!=1 || ro!=1}' /proc/mounts || fail 'unexpected mounts'
timeout -k 1 15 mount -t ext4 -o rw,noatime /dev/vda /data

mode=guest
if [ -e /host/outage-mode ] || [ -L /host/outage-mode ]; then
    [ -f /host/outage-mode ] && [ ! -L /host/outage-mode ] &&
        [ ! -s /host/outage-mode ] || fail 'invalid outage mode marker'
    mode=guest-repair
fi

if [ -e /host/pooled-mode ] || [ -L /host/pooled-mode ]; then
    [ "$mode" = guest-repair ] && [ -f /host/pooled-mode ] && [ ! -L /host/pooled-mode ] &&
        [ ! -s /host/pooled-mode ] || fail 'invalid pooled outage mode marker'
    mode=guest-pool-repair
fi

if [ -e /host/continuity-mode ] || [ -L /host/continuity-mode ]; then
    [ "$mode" = guest-pool-repair ] && [ -f /host/continuity-mode ] &&
        [ ! -L /host/continuity-mode ] && [ ! -s /host/continuity-mode ] ||
        fail 'invalid pooled continuity mode marker'
    mode=guest-pool-continuity
fi

if [ -e /host/pending-order ] || [ -L /host/pending-order ]; then
    [ "$mode" = guest-repair ] && [ -f /host/pending-order ] && [ ! -L /host/pending-order ] &&
        [ "$(wc -c </host/pending-order)" -le 19 ] || fail 'invalid pending-loss marker'
    IFS= read -r mode </host/pending-order
    case "$mode" in guest-batch-first|guest-stream-first) ;; *) fail 'unknown pending-loss order' ;; esac
    [ "$(wc -c </host/pending-order)" = "$((${#mode} + 1))" ] || fail 'unexpected pending-loss marker length'
fi

if [ -e /host/traffic-plan ] || [ -L /host/traffic-plan ]; then
    [ "$phase" = fresh ] && [ "$mode" = guest ] &&
        [ -f /host/traffic-plan ] && [ ! -L /host/traffic-plan ] ||
        fail 'traffic trial requires fresh guests and no outage marker'
    [ "$(wc -c </host/traffic-plan)" = 10 ] || fail 'invalid traffic plan'
    IFS= read -r plan </host/traffic-plan
    case "$plan" in 'initial 0'|'initial 1'|'present 0'|'present 1') ;; *) fail 'unknown traffic plan' ;; esac
    # Bind every guest to the same read-only workload before readiness.
    # Only the plan differs within a quartet. No hashing during measurement.
    hashes=$(cd /host && sha256sum forge-service quorum-growth-probe etcd etcdctl \
        run.sh growth.sh owner.sh voter.sh traffic.sh traffic-trial.sh)
    suite=$(printf '%s\n' "$hashes" | sha256sum)
    printf 'TRAFFIC_GUEST id=%s cohort=%s local_verify=%s suite=%s\n' \
        "$id" "${plan% *}" "${plan#* }" "${suite%% *}"
    if [ "$id" = 1 ]; then printf '%s\n' "$hashes"; fi
fi

control() {
    [ ! -e /sys/class/net/eth3 ] || fail 'unexpected control interface'
    ip link set lo up
    for net in 0 1 2; do
        # Locate each network by its fixed MAC suffix, independent of
        # enumeration order across boots.
        name=
        for dev in eth0 eth1 eth2; do
            IFS= read -r mac <"/sys/class/net/$dev/address"
            if [ "$mac" = "02:46:43:00:01:0$net" ]; then name=$dev; fi
        done
        [ -n "$name" ] || fail "missing control network $net"
        ip link set "$name" up
        if [ "$net" = 2 ]; then
            ip addr add 198.51.100.1/24 dev "$name"
        else
            for part in 1 5 9; do ip addr add "192.0.2.$((12 * net + part))/30" dev "$name"; done
        fi
    done
    ip -4 route show | awk '
        /^192\.0\.2\.(0|4|8|12|16|20)\/30 / || /^198\.51\.100\.0\/24 / {localnet++; next}
        /^127\.0\.0\.0\/8 / {next}
        NF {bad=1}
        END {exit bad || localnet!=7}' || fail 'unexpected local routes'
    IFS= read -r boot </proc/sys/kernel/random/boot_id
    printf 'CONTROL_READY phase=%s boot=%s\n' "$phase" "$boot"
    timeout -k 1 70 sh -c 'until test -f /host/go; do sleep .1; done'
    export TMPDIR=/data
    if [ "$phase" = fresh ]; then
        sh /host/growth.sh "$mode"
        case "$mode" in
            guest-repair|guest-pool-repair|guest-pool-continuity) cat /data/evidence/outage.out ;;
        esac
        case "$mode" in
            guest-pool-*) cat /data/evidence/pool-respawn.out ;;
        esac
        sha256sum /data/catalog.conf
        case "$mode" in
            guest-*-first)
                sha256sum /data/evidence/route-committed.bin
                for receipt in loss-before loss-trigger loss-trigger-status loss-continue \
                    loss-written loss-reopened loss-audit loss-final loss-final-probe; do
                    cat "/data/evidence/$receipt.out"
                done
                cat /data/evidence/direct-all.jsonl
                ;;
            *) cat /data/evidence/grow.out ;;
        esac
        if [ -f /host/traffic-plan ]; then
            cat /data/evidence/traffic-before.nic /data/evidence/traffic-after.nic
            for state in pending committed; do
                label=/data/evidence/route-$state
                printf 'TRAFFIC_ROUTE phase=%s revision=%s\n' "$state" "$(cat "$label.revision")"
                sed -n '1,2p' "$label.pins"
            done
            if [ "${plan% *}" = present ]; then
                cat /data/evidence/traffic-prestage.jsonl /data/evidence/traffic-prestaged.out
            else
                cat /data/evidence/traffic-empty.err
            fi
            cat /data/evidence/traffic-postflight.jsonl /data/evidence/traffic-direct.jsonl
        fi
        case "$mode" in guest-repair|guest-pool-*)
            # Bind the cold checks to the actual generation and ordered
            # owner identities that completed the fresh repair.
            printf 'OUTAGE_CATALOG '
            cat /data/evidence/active.out
            printf 'OUTAGE_COPIES '
            cat /data/evidence/direct-all.jsonl
            ;;
        esac
    else
        case "$mode" in
            guest-*-first) sh /host/reopen.sh "$mode" ;;
            *) sh /host/reopen.sh ;;
        esac
    fi
    printf 'CONTROL_COMPLETE phase=%s boot=%s\n' "$phase" "$boot"
}

case "$id" in
    1) control ;;
    [2-7]) sh /host/owner.sh "$((id-1))" "$phase" ;;
    8|9|10) sh /host/voter.sh "$((id-7))" "$phase" ;;
esac
timeout -k 1 10 sync
timeout -k 1 15 umount /data
