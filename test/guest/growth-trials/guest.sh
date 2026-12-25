#!/bin/sh
set -efu
export PATH=/host:/bin:/usr/bin:/sbin:/usr/sbin
unset CDPATH

fail() { echo "$*" >&2; exit 1; }

{
    IFS= read -r phase && IFS= read -r profile &&
    IFS= read -r trial && IFS= read -r capture || fail 'Incomplete guest settings'
    if IFS= read -r extra || [ -n "${extra-}" ]; then fail 'Extra guest settings'; fi
} </host/settings
case "$phase" in exp|re|au) ;; *) fail 'Invalid phase';; esac
case "$trial" in u[123]|p[123]) ;; *) fail 'Invalid trial';; esac
case "$capture" in ????????) ;; *) fail 'Invalid capture ID';; esac
case "$capture" in *[!a-zA-Z0-9]*) fail 'Invalid capture ID';; esac
case "$profile" in
    small) seed=512 reads=128 writes=64 ;;
    wide) seed=2048 reads=1024 writes=512 ;;
    *) fail 'Invalid profile' ;;
esac
precutover=$((seed + writes))
total=$((precutover + 64))
id= groups=
for arg in $(cat /proc/cmdline); do
    case "$arg" in
        forgeid=[1-7]) [ -z "$id" ] || fail 'Repeated forgeid'; id=${arg#*=} ;;
        forgegroups=2) [ -z "$groups" ] || fail 'Repeated forgegroups'; groups=2 ;;
        forgeid=*|forgegroups=*) fail 'Invalid guest kernel arguments' ;;
    esac
done
case "$id" in [1-7]) ;; *) fail 'Invalid guest slot';; esac
[ "$groups" = 2 ] || fail 'Expected forgegroups=2'
awk '$1=="/dev/vda" && $2=="/data" && $3=="ext4" &&
     $4 ~ /(^|,)rw(,|$)/ && $4 ~ /(^|,)noatime(,|$)/ {found=1}
     END {exit !found}' /proc/mounts || fail 'Expected disposable /dev/vda ext4 mounted at /data with rw,noatime'
[ "$(awk '/^processor[[:space:]]*:/ {n++} END {print n+0}' /proc/cpuinfo)" = 2 ] ||
    fail 'Expected two guest vCPUs'
default_route=$(ip -4 route show default)
[ -z "$default_route" ] || fail 'Expected isolated guest links'
addresses=$(ip -4 -o addr show)
if [ "$id" = 1 ]; then
    octets='1 5 9 13 17 21'
else
    octets=$((2 + 4 * (id - 2)))
fi
for octet in $octets; do
    printf '%s\n' "$addresses" | awk -v addr="192.0.2.$octet/30" '$4==addr {found=1} END {exit !found}' ||
        fail "Expected 192.0.2.$octet/30"
done

scratch=$(mktemp -d /tmp/forge-growth.XXXXXXXX)
pid= grow= reader=
cleanup() {
    for child in "$reader" "$grow" "$pid"; do
        [ -z "$child" ] || kill -TERM "$child" 2>/dev/null || :
    done
    if [ -n "$reader$grow$pid" ]; then sleep 2; fi
    for child in "$reader" "$grow" "$pid"; do
        if [ -n "$child" ]; then
            kill -KILL "$child" 2>/dev/null || :
            wait "$child" 2>/dev/null || :
        fi
    done
    rm -rf "$scratch"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

printf 'capture=%s trial=%s slot=%s\n' "$capture" "$trial" "$id" >"$scratch/identity"
volume=/data/.forge-growth-volume
if [ "$phase" = exp ]; then
    existing=$(find /data -mindepth 1 -maxdepth 1 ! -name lost+found -print)
    [ -z "$existing" ] || fail 'Expansion requires a fresh volume'
    cp "$scratch/identity" "$volume"
    if [ "$id" = 1 ]; then mkdir /data/actions; else mkdir /data/store; fi
    strict=0
else
    [ -f "$volume" ] && [ ! -L "$volume" ] && cmp "$scratch/identity" "$volume" ||
        fail 'Volume belongs to another capture, trial or guest'
    strict=1
fi
if [ "$id" = 1 ]; then store=/data/actions; else store=/data/store; fi
[ -d "$store" ] && [ ! -L "$store" ] || fail "Missing volume directory $store"

echo "id=$id groups=$groups boot=$(cat /proc/sys/kernel/random/boot_id)"
head -1 /proc/meminfo
printf '%s\n' "$addresses"

bounded() { env -i PATH="$PATH" timeout -k 2s "$@"; }
uptime_now() {
    read -r clock rest </proc/uptime
    printf '%s\n' "$clock"
}
seconds() { now=$(uptime_now); printf '%s\n' "${now%%.*}"; }
mark() { printf 'growth-mark %s %s\n' "$(uptime_now)" "$1"; }

wait_flag() {
    deadline=$(($(seconds) + $2))
    while [ ! -f "/host/$1" ]; do
        if [ -n "${3-}" ] && ! kill -0 "$3" 2>/dev/null; then
            cat "$scratch/append"
            fail "Growth exited before $1"
        fi
        [ "$(seconds)" -lt "$deadline" ] || fail "Timed out waiting for $1"
        sleep .1
    done
}

ready() {
    deadline=$(($(seconds) + 15))
    until grep -Fxq "$addr" "$scratch/service"; do
        if ! kill -0 "$pid" 2>/dev/null || [ "$(seconds)" -ge "$deadline" ]; then
            cat "$scratch/service"
            fail "Service did not bind $addr"
        fi
        sleep .1
    done
    printf '%s\n' "$addr"
}

snapshot() {
    bounded 20s sync
    cat /sys/class/block/vda/stat >"$scratch/$1.disk"
    bounded 5s guest-usage "$pid" >"$scratch/$1.process"
}

finish() {
    snapshot last
    bounded 5s guest-usage "$scratch/start.process" "$scratch/last.process"
    bounded 5s disk-deltas "$scratch/start.disk" "$scratch/last.disk" 0
    kill -TERM "$pid"
    deadline=$(($(seconds) + 15))
    while kill -0 "$pid" 2>/dev/null; do
        [ "$(seconds)" -lt "$deadline" ] || fail 'Service did not shut down cleanly'
        sleep .1
    done
    if wait "$pid"; then status=0; else status=$?; fi
    pid=
    [ "$status" = 0 ] || fail "Service exited with status $status"
    bounded 20s sync
}

if [ "$id" = 1 ]; then
    if [ "$phase" != au ]; then
        wait_flag go 45
        if [ "$phase" = exp ]; then active=1; else active=2; fi
        addr=127.0.0.1:19000
        env -i PATH="$PATH" FORGE_REQUIRE_EXISTING_STORE="$strict" FORGE_CLUSTER_PARALLEL=1 \
            FORGE_MIRROR_ACKS=3 forge-service guest-router "$store" "$active" >"$scratch/service" 2>&1 &
        pid=$!
        ready
        bounded 15s forge-service guest-health "$store"
        if [ "$phase" = exp ]; then
            mark seed
            bounded 90s guest-load scale seed 19000 0 "$seed" 1
            bounded 90s guest-load verify 19000 0 "$seed"
            snapshot start
            cp "$store/members.v1" "$scratch/initial"
            mark begin-live
            env -i PATH="$PATH" timeout -k 2s 240s forge-service grow-live "$store" 1 1 19104,19105,19106 \
                >"$scratch/append" 2>&1 &
            grow=$!
            wait_flag copying 30 "$grow"
            kill -0 "$grow" 2>/dev/null || fail 'Growth exited before foreground traffic'
            mark observed-target-bytes
            env -i PATH="$PATH" timeout -k 2s 45s guest-load scale verify 19000 0 "$reads" 2 >"$scratch/read" &
            reader=$!
            bounded 45s guest-load scale seed 19000 "$seed" "$writes" 1 >"$scratch/write"
            if wait "$reader"; then status=0; else status=$?; fi
            reader=
            [ "$status" = 0 ] || fail "Foreground reader exited with status $status"
            cat "$scratch/read" "$scratch/write"
            bounded 45s guest-load verify 19000 "$seed" "$writes"
            mark foreground-complete
            cmp "$store/members.v1" "$scratch/initial" || fail 'Layout changed before the foreground checkpoint'
            kill -0 "$grow" 2>/dev/null || fail 'Growth exited before the foreground checkpoint'
            if wait "$grow"; then outcome=0; else outcome=$?; fi
            grow=
            cat "$scratch/append"
            [ "$outcome" = 0 ] && grep -q '^generation=2 ' "$scratch/append" ||
                fail 'Generation 2 publication failed'
            mark published
            bounded 15s forge-service inspect-cluster "$store"
            bounded 15s forge-service guest-health "$store"
            bounded 45s guest-load seed 19000 "$precutover" 64
        else
            snapshot start
        fi
        bounded 90s guest-load verify 19000 0 "$total"
        mark verified
        finish
    fi
    echo ROUTER_COMPLETE
else
    if [ "$phase" = au ]; then
        addr=127.0.0.1:19090
        env -i PATH="$PATH" FORGE_REQUIRE_EXISTING_STORE=1 forge-service "$store" 19090 >"$scratch/service" 2>&1 &
    else
        port=$((19100 + id - 1))
        addr=192.0.2.$octets:$port
        env -i PATH="$PATH" FORGE_PREFILL_SOURCE=1 FORGE_REQUIRE_EXISTING_STORE="$strict" \
            forge-service guest-owner "$store" "$port" >"$scratch/service" 2>&1 &
    fi
    pid=$!
    ready
    snapshot start
    echo OWNER_READY
    if [ "$phase" = au ]; then
        group=$(((id - 2) / 3))
        if [ "$group" = 0 ]; then
            bounded 90s guest-load verify 19090 0 "$precutover"
        else
            bounded 90s guest-load audit-append 19090 0 "$precutover" 1 1
        fi
        bounded 45s guest-load audit-append 19090 "$precutover" 64 "$group" 1
    else
        if [ "$id" = 7 ] && [ "$phase" = exp ]; then
            deadline=$(($(seconds) + 270))
            until [ -s "$store/payload.v1.seg" ]; do
                [ "$(seconds)" -lt "$deadline" ] || fail 'No destination payload bytes observed'
                sleep .1
            done
            echo FIRST_DESTINATION_BYTES
        fi
        wait_flag finish 550
    fi
    finish
fi
