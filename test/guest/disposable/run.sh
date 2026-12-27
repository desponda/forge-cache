#!/bin/sh
set -eu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin TMPDIR=/run
slot= phase= boot= fleet=
fail() { printf 'disposable lab slot=%s phase=%s: %s\n' "$slot" "$phase" "$*" >&2; exit 1; }
emit() { printf 'DLAB_%s slot=%s boot=%s phase=%s%s\n' "$1" "$slot" "$boot" "$phase" "${2-}"; }

IFS= read -r cmdline </proc/cmdline
set -f
for word in $cmdline; do
    case "$word" in
        forgeid=[1-7]) [ -z "$slot" ] || fail 'duplicate slot'; slot=${word#*=} ;;
        forgephase=fresh|forgephase=reopen) [ -z "$phase" ] || fail 'duplicate phase'; phase=${word#*=} ;;
        forgefleet=1) [ -z "$fleet" ] || fail 'duplicate fleet selector'; fleet=1 ;;
        forgeid=*|forgephase=*|forgefleet=*) fail 'invalid boot selector' ;;
    esac
done
set +f
[ -n "$slot" ] && [ -n "$phase" ] || fail 'missing boot selector'
[ "$slot" != 7 ] || [ "$fleet" = 1 ] || fail 'slot 7 requires fleet mode'
IFS= read -r boot </proc/sys/kernel/random/boot_id
printf '%s\n' "$boot" | grep -Eq '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' ||
    fail 'invalid kernel boot ID'

awk '
    $2 == "/host" { host++; if ($3 == "virtiofs" && $4 ~ /(^|,)ro(,|$)/) ro++ }
    $2 == "/data" || $2 ~ /^\/data\// { data++ }
    END { exit host != 1 || ro != 1 || data }
' /proc/mounts || fail 'expected read-only virtiofs and an unused data mount'
for file in relay forge-service quorum-probe; do
    [ -f "/host/$file" ] && [ ! -L "/host/$file" ] && [ -x "/host/$file" ] ||
        fail "missing staged executable $file"
done
[ -f /host/probe.sh ] && [ ! -L /host/probe.sh ] || fail 'missing staged probe script'
for marker in go ac0-cut routes-closed finish; do
    [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] || fail "stale marker $marker"
done
if [ "$fleet" = 1 ]; then
    [ -f /host/fleet.sh ] && [ ! -L /host/fleet.sh ] || fail 'missing staged fleet script'
    for marker in candidate roots prepare-2 prepared-1 prepared-2 mixed active-1 active-2 all-active; do
        [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] || fail "stale fleet marker $marker"
    done
fi

seconds() (
    IFS=' ' read -r uptime unused </proc/uptime
    printf '%s\n' "${uptime%%.*}"
)
boot_deadline=$(($(seconds) + 300))
mounted=0
service_pid= relay_pid=
mkdir -p /run /data
out=$(mktemp -d /run/disposable.XXXXXX)
layout=$out/layout
forge=/host/forge-service

stop_process() {
    # The supervising shell owns the child and must reap it itself.
    stop_pid=$1
    stop_allowed=$2
    stop_limit=$(($(seconds) + 10))
    stop_forced=0
    kill -TERM "$stop_pid" 2>/dev/null || return 1
    while kill -0 "$stop_pid" 2>/dev/null; do
        if [ "$(seconds)" -ge "$stop_limit" ]; then
            kill -KILL "$stop_pid" 2>/dev/null || :
            stop_forced=1
            break
        fi
        sleep .1
    done
    stop_limit=$(($(seconds) + 2))
    while kill -0 "$stop_pid" 2>/dev/null; do
        [ "$(seconds)" -lt "$stop_limit" ] || return 1
        sleep .1
    done
    stop_rc=0
    wait "$stop_pid" || stop_rc=$?
    [ "$stop_forced" = 0 ] && { [ "$stop_rc" = 0 ] || [ "$stop_rc" = "$stop_allowed" ]; }
}

clean() {
    result=0
    if [ -n "$relay_pid" ]; then
        stop_process "$relay_pid" 143 || result=1
        relay_pid=
    fi
    if [ -n "$service_pid" ]; then
        stop_process "$service_pid" 0 || result=1
        service_pid=
    fi
    if [ "$mounted" = 1 ]; then
        timeout -k 1 8 sync || result=1
        if timeout -k 1 12 umount /data; then mounted=0; else result=1; fi
    fi
    return "$result"
}

on_exit() {
    rc=$?
    trap - 0
    trap '' HUP INT TERM
    clean || rc=1
    if [ "$rc" != 0 ]; then
        for log in layout bind prepare service relay; do
            [ -f "$out/$log.err" ] || continue
            printf '%s stderr:\n' "$log" >&2
            tail -c 2048 "$out/$log.err" >&2
            printf '\n' >&2
        done
        if [ "$fleet" = 1 ] && [ -n "${fleet_log:-}" ] && [ -f "$out/$fleet_log.err" ]; then
            printf '%s stderr:\n' "$fleet_log" >&2
            tail -c 2048 "$out/$fleet_log.err" >&2
            printf '\n' >&2
        fi
    fi
    exit "$rc"
}
trap on_exit 0
trap 'exit 130' INT
trap 'exit 143' HUP TERM

for module in virtio_blk virtio_net ext4; do timeout -k 1 8 modprobe "$module"; done
[ -b /dev/vda ] || fail 'missing disposable guest disk'
timeout -k 1 12 mount -t ext4 -o rw,noatime /dev/vda /data
mounted=1
emit BOOT

iface=
for link in /sys/class/net/*; do
    [ -r "$link/address" ] || continue
    IFS= read -r mac <"$link/address"
    [ "$mac" = "02:46:43:00:01:0$slot" ] || continue
    [ -z "$iface" ] || fail 'duplicate private LAN MAC'
    iface=${link##*/}
done
[ -n "$iface" ] || fail 'missing private LAN interface'
ip link set lo up
ip link set "$iface" up
ip addr add "203.0.113.1$slot/24" dev "$iface"
[ -z "$(ip -4 route list default)" ] && [ -z "$(ip -6 route list default)" ] ||
    fail 'unexpected default route'

case "$slot" in
    1|2) role=edge; port=19000 ;;
    3|4) role=cas; port=$((19098 + slot)) ;;
    5|6) role=action; port=$((19196 + slot)) ;;
    7) role=cas; port=19103 ;;
esac
store=/data/store
pin_file=/data/member.pin
member_pin=
if [ "$role" != edge ]; then
    [ ! -e /host/members ] && [ ! -L /host/members ] || fail 'members were published before this pin'
    if [ "$phase" = fresh ]; then
        [ ! -e "$pin_file" ] && [ ! -L "$pin_file" ] || fail 'fresh disk already has a pin'
        mkdir "$store" || fail 'fresh disk already has a store'
        timeout -k 1 15 env -i PATH="$PATH" LC_ALL=C TMPDIR=/run "$forge" prepare-member "$store" >"$out/prepared.pin" 2>"$out/prepare.err"
        mv "$out/prepared.pin" "$pin_file"
    fi
    [ -d "$store" ] && [ ! -L "$store" ] &&
        [ -f "$pin_file" ] && [ ! -L "$pin_file" ] &&
        [ "$(wc -c <"$pin_file")" -eq 65 ] &&
        IFS= read -r member_pin <"$pin_file" &&
        printf '%s\n' "$member_pin" | grep -Eq '^[0-9a-f]{64}$' || fail 'invalid persisted member pin'
    emit PIN " pin=$member_pin"
fi

alive() {
    if [ -n "$relay_pid" ]; then kill -0 "$relay_pid" 2>/dev/null || fail 'relay exited'; fi
    if [ -n "$service_pid" ]; then kill -0 "$service_pid" 2>/dev/null || fail 'service exited'; fi
}

wait_marker() (
    name=$1
    until [ -e "/host/$name" ] || [ -L "/host/$name" ]; do
        alive
        [ "$(seconds)" -lt "$boot_deadline" ] || fail "deadline waiting for $name"
        sleep .1
    done
    alive
    [ "$(seconds)" -lt "$boot_deadline" ] || fail "deadline waiting for $name"
    [ -f "/host/$name" ] && [ ! -L "/host/$name" ] || fail "invalid marker $name"
    [ "$name" = members ] || [ "${2-}" = data ] || [ ! -s "/host/$name" ] || fail "nonempty marker $name"
)

wait_line() (
    limit=$(($(seconds) + 20))
    while [ "$(seconds)" -lt "$limit" ] && [ "$(seconds)" -lt "$boot_deadline" ]; do
        alive
        if grep -Fxq -- "$2" "$1"; then return; fi
        sleep .1
    done
    fail "deadline waiting for $2"
)

wait_marker members
[ "$(wc -c </host/members)" -eq 284 ] || fail 'wrong members length'
{
    IFS= read -r cas_members
    IFS= read -r action_members
} </host/members
printf '%s\n' "$cas_members" | grep -Eq '^19101=[0-9a-f]{64},19102=[0-9a-f]{64}$' ||
    fail 'invalid CAS roster'
printf '%s\n' "$action_members" | grep -Eq '^19201=[0-9a-f]{64},19202=[0-9a-f]{64}$' ||
    fail 'invalid action roster'
if [ "$fleet" = 1 ]; then
    . /host/fleet.sh
    fleet_candidate
fi
case "$slot" in
    3) expected=${cas_members%%,*} ;;
    4) expected=${cas_members#*,} ;;
    5) expected=${action_members%%,*} ;;
    6) expected=${action_members#*,} ;;
    7) expected=$candidate ;;
    *) expected= ;;
esac
if [ "$role" != edge ]; then
    [ "$expected" = "$port=$member_pin" ] || fail 'host roster does not match the local member pin'
fi
timeout -k 1 15 env -i PATH="$PATH" LC_ALL=C TMPDIR=/run "$forge" disposable-layout "$layout" "$cas_members" "$action_members" \
    >"$out/layout.out" 2>"$out/layout.err"
layout_sha=$(sha256sum "$layout")
layout_sha=${layout_sha%% *}
printf '%s\n' "$layout_sha" | grep -Eq '^[0-9a-f]{64}$' || fail 'invalid layout fingerprint'

if [ "$role" = action ] && [ "$phase" = fresh ]; then
    timeout -k 1 15 env -i PATH="$PATH" LC_ALL=C TMPDIR=/run "$forge" disposable-bind "$layout" "$port" "$store" >"$out/bind.out" 2>"$out/bind.err"
fi

if [ "$fleet" = 1 ]; then
    /host/relay "$slot" --fleet >"$out/relay.out" 2>"$out/relay.err" &
else
    /host/relay "$slot" >"$out/relay.out" 2>"$out/relay.err" &
fi
relay_pid=$!
wait_line "$out/relay.out" "RELAY_READY slot=$slot"
case "$role" in
    edge)
        if [ "$fleet" = 1 ]; then
            fleet_setup_edge
            set -- "$forge" disposable-live-edge "$layout" "$fleet_root" "$port" --fleet "$fleet_sha"
        else
            set -- "$forge" disposable-edge "$layout" "$port"
        fi
        ;;
    cas)
        set -- FORGE_REQUIRE_EXISTING_STORE=1 "$forge" "$store" "$port"
        # Fleet growth probes writable capacity on the pinned CAS service.
        if [ "$fleet" = 1 ]; then set -- FORGE_PREFILL_SOURCE=1 "$@"; fi
        ;;
    action) set -- "$forge" disposable-actions "$layout" "$port" "$store" ;;
esac
env -i PATH="$PATH" LC_ALL=C TMPDIR=/run "$@" >"$out/service.out" 2>"$out/service.err" &
service_pid=$!
wait_line "$out/service.out" "127.0.0.1:$port"
emit READY " layout=$layout_sha"

run_probe() (
    remaining=$((boot_deadline - $(seconds)))
    [ "$remaining" -gt 0 ] || fail "deadline before probe $1"
    if [ "$remaining" -gt 90 ]; then remaining=90; fi
    timeout -k 2 "$remaining" sh /host/probe.sh "$1" || fail "probe $1 failed"
    alive
)

wait_marker go
if [ "$fleet" = 1 ]; then
    if [ "$role" = edge ]; then fleet_run; fi
elif [ "$slot" = 1 ]; then
    run_probe "$phase"
    emit CHECKED
fi
if [ -z "$fleet" ] && [ "$phase" = reopen ] && [ "$role" = edge ]; then
    wait_marker ac0-cut
    wait_line "$out/relay.out" "RELAY_CLOSED slot=$slot"
    emit CLOSED
    wait_marker routes-closed
    if [ "$slot" = 1 ]; then
        run_probe down
        emit DEGRADED
    fi
fi
wait_marker finish
clean || fail 'guest shutdown did not complete cleanly'
emit DONE
