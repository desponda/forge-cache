#!/bin/sh
# Stage as /host/traffic.sh. Invoke once after the host publishes a regular
# /host/traffic-* marker. This takes a snapshot, without waiting for markers.
# Match guest, boot, network, interface, MAC and ifindex before taking deltas.
# Counters include all NIC traffic and are read sequentially.
set -efu
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin

fail() { printf 'QUORUM_TRAFFIC_FAIL %s\n' "$*" >&2; exit 1; }

[ "$#" -eq 1 ] || fail 'usage: sh traffic.sh traffic-MARKER'
marker=$1
case "$marker" in
    traffic-|*[!a-zA-Z0-9_-]*) fail 'invalid marker name' ;;
    traffic-*) ;;
    *) fail 'invalid marker name' ;;
esac
[ "${#marker}" -le 48 ] && [ -f "/host/$marker" ] && [ ! -L "/host/$marker" ] ||
    fail 'expected an explicit regular launcher marker'
awk '$2 == "/host" { mounts++; if ($3 == "virtiofs" && $4 ~ /(^|,)ro(,|$)/) share++ }
     END { exit !(mounts == 1 && share == 1) }' /proc/mounts ||
    fail 'expected the read-only lab share'

id= groups=
IFS= read -r cmdline </proc/cmdline
for arg in $cmdline; do
    case "$arg" in
        forgeid=[1-9]|forgeid=10)
            [ -z "$id" ] || fail 'duplicate guest ID'
            id=${arg#*=} ;;
        forgegroups=3)
            [ -z "$groups" ] || fail 'duplicate network count'
            groups=3 ;;
        forgeid=*|forgegroups=*) fail 'invalid guest layout' ;;
    esac
done
[ -n "$id" ] && [ "$groups" = 3 ] || fail 'expected the ten-guest layout'
IFS= read -r phase </host/settings
case "$phase" in fresh|reopen) ;; *) fail 'invalid phase' ;; esac
IFS= read -r boot </proc/sys/kernel/random/boot_id
case "$boot" in
    ????????-????-????-????-????????????) ;;
    *) fail 'invalid boot ID' ;;
esac
case "$boot" in *[!0-9a-f-]*) fail 'invalid boot ID' ;; esac

counter() {
    IFS= read -r value <"$1" || return 1
    case "$value" in ''|*[!0-9]*) return 1 ;; esac
    [ "${#value}" -le 20 ] || return 1
    printf '%s\n' "$value"
}

sample() {
    iface=$1 network=$2
    sys=/sys/class/net/$iface
    IFS=' ' read -r start _ </proc/uptime || return 1
    IFS= read -r mac <"$sys/address" || return 1
    ifindex=$(counter "$sys/ifindex") || return 1
    [ "$ifindex" != 0 ] || return 1
    rx=$(counter "$sys/statistics/rx_bytes") || return 1
    tx=$(counter "$sys/statistics/tx_bytes") || return 1
    rx_packets=$(counter "$sys/statistics/rx_packets") || return 1
    tx_packets=$(counter "$sys/statistics/tx_packets") || return 1
    [ "$(counter "$sys/ifindex")" = "$ifindex" ] || return 1
    IFS=' ' read -r end _ </proc/uptime || return 1
    printf 'QUORUM_TRAFFIC marker=%s phase=%s guest=%s role=%s slot=%s boot=%s network=%s iface=%s mac=%s ifindex=%s start=%s end=%s rx_bytes=%s tx_bytes=%s rx_packets=%s tx_packets=%s\n' \
        "$marker" "$phase" "$id" "$role" "$slot" "$boot" "$network" "$iface" "$mac" "$ifindex" \
        "$start" "$end" "$rx" "$tx" "$rx_packets" "$tx_packets"
}

snapshot() {
    case "$id" in
        1)
            role=control slot=1
            for net in 0 1 2; do
                nic=
                for dev in eth0 eth1 eth2; do
                    IFS= read -r address </sys/class/net/"$dev"/address || return 1
                    if [ "$address" = "02:46:43:00:01:0$net" ]; then
                        [ -z "$nic" ] || return 1
                        nic=$dev
                    fi
                done
                [ -n "$nic" ] && sample "$nic" "$net" || return 1
            done ;;
        [2-7]) role=owner slot=$((id - 1)); sample eth0 "$(( (slot - 1) / 3 ))" ;;
        *) role=voter slot=$((id - 7)); sample eth0 2 ;;
    esac
}

# Withhold the entire snapshot if a required interface or counter vanished.
rows=$(snapshot) || fail 'incomplete NIC snapshot'
printf '%s\n' "$rows"
