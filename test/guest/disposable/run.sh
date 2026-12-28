#!/bin/sh
set -eu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin TMPDIR=/run
slot= phase= boot= fleet= bazel=
fail() { printf 'disposable lab slot=%s phase=%s: %s\n' "$slot" "$phase" "$*" >&2; exit 1; }
emit() { printf 'DLAB_%s slot=%s boot=%s phase=%s%s\n' "$1" "$slot" "$boot" "$phase" "${2-}"; }

IFS= read -r cmdline </proc/cmdline
set -f
for word in $cmdline; do
    case "$word" in
        forgeid=[1-9]) [ -z "$slot" ] || fail 'duplicate slot'; slot=${word#*=} ;;
        forgephase=fresh|forgephase=reopen|forgephase=restored|forgephase=steady) [ -z "$phase" ] || fail 'duplicate phase'; phase=${word#*=} ;;
        forgefleet=[12]) [ -z "$fleet" ] || fail 'duplicate fleet selector'; fleet=${word#*=} ;;
        forgebazel=[12]) [ -z "$bazel" ] || fail 'duplicate Bazel selector'; bazel=${word#*=} ;;
        forgeid=*|forgephase=*|forgefleet=*|forgebazel=*) fail 'invalid boot selector' ;;
    esac
done
set +f
[ -n "$slot" ] && [ -n "$phase" ] || fail 'missing boot selector'
[ "$slot" != 7 ] || [ -n "$fleet$bazel" ] || fail 'slot 7 requires fleet or Bazel mode'
[ "$phase" != restored ] || [ -n "$bazel" ] || fail 'restored requires Bazel'
[ -z "$fleet" ] || [ -z "$bazel" ] || fail 'incompatible trials'
[ "$slot" -le 7 ] || [ "$bazel" = 2 ] || fail 'extra slots require live Bazel mode'
if [ "$phase" = steady ] && [ "$bazel" != 2 ]; then
    [ "$fleet" = 2 ] && [ "$slot" != 3 ] || fail 'steady requires a surviving rolling slot'
fi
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
for marker in go ac0-cut cas0-cut routes-closed finish; do
    [ ! -e "/host/$marker" ] && [ ! -L "/host/$marker" ] || fail "stale marker $marker"
done
if [ -n "$fleet" ]; then
    [ -f /host/fleet.sh ] && [ ! -L /host/fleet.sh ] || fail 'missing staged fleet script'
    set -- candidate roots prepared-1 prepared-2 active-1 active-2 all-active
    if [ "$fleet" = 1 ]; then
        set -- "$@" prepare-2 mixed
    else
        [ -f /host/rolling.sh ] && [ ! -L /host/rolling.sh ] || fail 'missing staged rolling script'
        set -- "$@" original-1 original-2 cas0-cut substitute
        if [ "$phase" = steady ]; then
            [ -f /host/retired-map ] && [ ! -L /host/retired-map ] &&
                [ "$(wc -c </host/retired-map)" -eq 284 ] || fail 'invalid original member map'
        fi
    fi
    for marker do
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
        if { [ -n "$fleet" ] || [ "$bazel" = 2 ]; } && [ -n "${fleet_log:-}" ] && [ -f "$out/$fleet_log.err" ]; then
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
    7) if [ -n "$bazel" ]; then role=client; else role=cas; port=19103; fi ;;
    8|9) role=cas; port=$((19095 + slot)) ;;
esac
store=/data/store
pin_file=/data/member.pin
member_pin=
if [ "$role" = cas ] || [ "$role" = action ]; then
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
if [ "$phase" = steady ] && [ "$bazel" != 2 ]; then
    cmp -s /host/members /host/retired-map || fail 'steady member map differs from the original'
fi
{
    IFS= read -r cas_members
    IFS= read -r action_members
} </host/members
printf '%s\n' "$cas_members" | grep -Eq '^19101=[0-9a-f]{64},19102=[0-9a-f]{64}$' ||
    fail 'invalid CAS roster'
printf '%s\n' "$action_members" | grep -Eq '^19201=[0-9a-f]{64},19202=[0-9a-f]{64}$' ||
    fail 'invalid action roster'
if [ -n "$fleet" ]; then
    . /host/fleet.sh
    fleet_candidate
    if [ "$fleet" = 2 ]; then . /host/rolling.sh; fi
fi
if [ "$bazel" = 2 ]; then
    . /host/fleet.sh
    . /host/live.sh
    live_candidates
fi
case "$slot" in
    3) expected=${cas_members%%,*} ;;
    4) expected=${cas_members#*,} ;;
    5) expected=${action_members%%,*} ;;
    6) expected=${action_members#*,} ;;
    7) expected=${candidate-} ;;
    8) expected=$candidate1 ;;
    9) expected=$candidate2 ;;
    *) expected= ;;
esac
if [ "$role" = cas ] || [ "$role" = action ]; then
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

if [ "$bazel" = 2 ]; then
    /host/relay "$slot" --bazel-live >"$out/relay.out" 2>"$out/relay.err" &
elif [ "$bazel" = 1 ]; then
    /host/relay "$slot" --bazel >"$out/relay.out" 2>"$out/relay.err" &
elif [ "$fleet" = 1 ]; then
    /host/relay "$slot" --fleet >"$out/relay.out" 2>"$out/relay.err" &
elif [ "$fleet" = 2 ] && [ "$phase" = steady ]; then
    /host/relay "$slot" --steady >"$out/relay.out" 2>"$out/relay.err" &
elif [ "$fleet" = 2 ]; then
    /host/relay "$slot" --rolling >"$out/relay.out" 2>"$out/relay.err" &
else
    /host/relay "$slot" >"$out/relay.out" 2>"$out/relay.err" &
fi
relay_pid=$!
wait_line "$out/relay.out" "RELAY_READY slot=$slot"
if [ "$role" = client ]; then
    . /host/bazel-run.sh
    run_client
    exit 0
fi
case "$role" in
    edge)
        if [ -n "$fleet" ] || [ "$bazel" = 2 ]; then
            if [ "$fleet" = 2 ] || [ "$bazel" = 2 ]; then fleet_setup_edge --rolling; else fleet_setup_edge --fleet; fi
            set -- "$forge" disposable-live-edge "$layout" "$fleet_root" "$port" --fleet "$fleet_sha"
        else
            set -- "$forge" disposable-edge "$layout" "$port"
        fi
        ;;
    cas)
        set -- FORGE_REQUIRE_EXISTING_STORE=1 "$forge" "$store" "$port"
        # Fleet growth probes writable capacity on the pinned CAS service.
        if [ -n "$fleet" ] || [ "$bazel" = 2 ]; then set -- FORGE_PREFILL_SOURCE=1 "$@"; fi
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
if [ "$bazel" = 2 ]; then
    if [ "$role" = edge ]; then live_run_edge; fi
elif [ "$fleet" = 2 ]; then
    if [ "$role" = edge ]; then rolling_run; fi
elif [ "$fleet" = 1 ]; then
    if [ "$role" = edge ]; then fleet_run; fi
elif [ -z "$bazel" ] && [ "$slot" = 1 ]; then
    run_probe "$phase"
    emit CHECKED
fi
if [ -z "$fleet" ] && [ "$phase" = reopen ] && [ "$role" = edge ]; then
    if [ -n "$bazel" ]; then wait_marker cas0-cut; else wait_marker ac0-cut; fi
    wait_line "$out/relay.out" "RELAY_CLOSED slot=$slot"
    emit CLOSED
    wait_marker routes-closed
    if [ -z "$bazel" ] && [ "$slot" = 1 ]; then
        run_probe down
        emit DEGRADED
    fi
fi
wait_marker finish
clean || fail 'guest shutdown did not complete cleanly'
emit DONE
