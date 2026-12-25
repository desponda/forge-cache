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
if [ "$id" = 1 ]; then vcpus=3; else vcpus=1; fi
[ "$(awk '/^processor[[:space:]]*:/ {n++} END {print n+0}' /proc/cpuinfo)" = "$vcpus" ] ||
    fail "Expected $vcpus vCPUs for guest $id"

bounded() { env -i PATH="$PATH" timeout -k 2s "$@"; }
scratch=$(mktemp -d /tmp/forge-growth.XXXXXXXX)
pid= grow= reader= mounted=0

report_diagnostics() {
    for log in service service.err append append.err read read.err write write.err command.out command.err; do
        if [ -s "$scratch/$log" ]; then
            printf '\n--- %s (last 2048 bytes) ---\n' "$log" >&2
            tail -c 2048 "$scratch/$log" >&2
        fi
    done
}

cleanup() {
    status=$?
    trap - EXIT HUP INT TERM
    if [ "$status" -ne 0 ]; then report_diagnostics || :; fi
    for child in "$reader" "$grow" "$pid"; do
        [ -z "$child" ] || kill -TERM "$child" 2>/dev/null || :
    done
    # Let the timeout wrappers propagate TERM and their own kill grace.
    if [ -n "$reader$grow" ]; then sleep 3; elif [ -n "$pid" ]; then sleep 1; fi
    for child in "$reader" "$grow" "$pid"; do
        if [ -n "$child" ]; then
            kill -KILL "$child" 2>/dev/null || :
            wait "$child" 2>/dev/null || :
        fi
    done
    if [ "$mounted" = 1 ]; then bounded 15s umount /data || :; fi
    rm -rf "$scratch"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

bounded 5s modprobe virtio_blk
bounded 5s modprobe ext4
bounded 5s modprobe virtio_net
[ "$(cat /sys/class/block/vda/size)" = 1572864 ] || fail 'Expected a 768 MiB disposable /dev/vda'
mkdir -p /data
bounded 15s mount -t ext4 -o noatime /dev/vda /data
mounted=1
awk '$1=="/dev/vda" && $2=="/data" && $3=="ext4" &&
     $4 ~ /(^|,)rw(,|$)/ && $4 ~ /(^|,)noatime(,|$)/ {found=1}
     END {exit !found}' /proc/mounts || fail 'Expected /dev/vda ext4 mounted at /data with rw,noatime'

# The bridge encodes the link index in the last byte of each NIC MAC.
set +f
for net in /sys/class/net/eth*; do
    read -r mac <"$net/address"
    case "${mac##*:}" in 0[0-5]) index=$((0x${mac##*:})) ;; *) fail "Invalid lab NIC $mac";; esac
    eth=${net##*/}
    ip link set "$eth" up
    if [ "$id" = 1 ]; then
        [ "$index" -le 1 ] || fail "Invalid router NIC $mac"
        octet=$((index * 12 + 1))
        for alias in "$octet" "$((octet + 4))" "$((octet + 8))"; do
            ip addr add "192.0.2.$alias/30" dev "$eth"
        done
    else
        [ "$index" = "$((id - 2))" ] || fail "Invalid owner NIC $mac"
        ip addr add "192.0.2.$((index * 4 + 2))/30" dev "$eth"
    fi
done
set -f
ip link set lo up
default_route=$(ip -4 route show default)
[ -z "$default_route" ] || fail 'Expected isolated guest links'
addresses=$(ip -4 addr show)
if [ "$id" = 1 ]; then octets='1 5 9 13 17 21'; else octets=$((2 + 4 * (id - 2))); fi
for octet in $octets; do
    printf '%s\n' "$addresses" | awk -v addr="192.0.2.$octet/30" '$1=="inet" && $2==addr {found=1} END {exit !found}' ||
        fail "Expected 192.0.2.$octet/30"
done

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

checked() {
    if ! bounded "$@" >"$scratch/command.out" 2>"$scratch/command.err"; then fail "Failed command: $*"; fi
    receipt command.out
}
receipt() {
    [ "$(wc -c <"$scratch/$1")" -le 4096 ] || fail "Oversized $1 receipt"
    cat "$scratch/$1"
}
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
            fail "Service did not bind $addr"
        fi
        sleep .1
    done
    printf '%s\n' "$addr"
}

snapshot() {
    checked 20s sync
    cat /sys/class/block/vda/stat >"$scratch/$1.disk"
    checked 5s guest-usage "$pid" >"$scratch/$1.process"
}

finish() {
    snapshot last
    checked 5s guest-usage "$scratch/start.process" "$scratch/last.process"
    checked 5s disk-deltas "$scratch/start.disk" "$scratch/last.disk" 0
    kill -TERM "$pid"
    deadline=$(($(seconds) + 15))
    while kill -0 "$pid" 2>/dev/null; do
        [ "$(seconds)" -lt "$deadline" ] || fail 'Service did not shut down cleanly'
        sleep .1
    done
    if wait "$pid"; then status=0; else status=$?; fi
    pid=
    [ "$status" = 0 ] || fail "Service exited with status $status"
    checked 20s sync
}

if [ "$id" = 1 ]; then
    if [ "$phase" != au ]; then
        wait_flag go 45
        if [ "$phase" = exp ]; then active=1; else active=2; fi
        addr=127.0.0.1:19000
        env -i PATH="$PATH" FORGE_REQUIRE_EXISTING_STORE="$strict" FORGE_CLUSTER_PARALLEL=1 \
            FORGE_MIRROR_ACKS=3 forge-service guest-router "$store" "$active" >"$scratch/service" 2>"$scratch/service.err" &
        pid=$!
        ready
        checked 15s forge-service guest-health "$store"
        if [ "$phase" = exp ]; then
            mark seed
            checked 90s guest-load scale seed 19000 0 "$seed" 1
            checked 90s guest-load verify 19000 0 "$seed"
            snapshot start
            cp "$store/members.v1" "$scratch/initial"
            mark begin-live
            env -i PATH="$PATH" timeout -k 2s 240s forge-service grow-live "$store" 1 1 19104,19105,19106 \
                >"$scratch/append" 2>"$scratch/append.err" &
            grow=$!
            wait_flag copying 30 "$grow"
            kill -0 "$grow" 2>/dev/null || fail 'Growth exited before foreground traffic'
            mark observed-target-bytes
            env -i PATH="$PATH" timeout -k 2s 45s guest-load scale verify 19000 0 "$reads" 2 >"$scratch/read" 2>"$scratch/read.err" &
            reader=$!
            bounded 45s guest-load scale seed 19000 "$seed" "$writes" 1 >"$scratch/write" 2>"$scratch/write.err" ||
                fail 'Foreground writer failed'
            if wait "$reader"; then status=0; else status=$?; fi
            reader=
            [ "$status" = 0 ] || fail "Foreground reader exited with status $status"
            receipt read
            receipt write
            checked 45s guest-load verify 19000 "$seed" "$writes"
            mark foreground-complete
            cmp "$store/members.v1" "$scratch/initial" || fail 'Layout changed before the foreground checkpoint'
            kill -0 "$grow" 2>/dev/null || fail 'Growth exited before the foreground checkpoint'
            if wait "$grow"; then outcome=0; else outcome=$?; fi
            grow=
            [ "$outcome" = 0 ] && grep -q '^generation=2 ' "$scratch/append" ||
                fail 'Generation 2 publication failed'
            receipt append
            mark published
            checked 15s forge-service inspect-cluster "$store"
            checked 15s forge-service guest-health "$store"
            checked 45s guest-load seed 19000 "$precutover" 64
        else
            snapshot start
        fi
        checked 90s guest-load verify 19000 0 "$total"
        mark verified
        finish
    fi
else
    if [ "$phase" = au ]; then
        addr=127.0.0.1:19090
        env -i PATH="$PATH" FORGE_REQUIRE_EXISTING_STORE=1 forge-service "$store" 19090 >"$scratch/service" 2>"$scratch/service.err" &
    else
        port=$((19100 + id - 1))
        addr=192.0.2.$octets:$port
        env -i PATH="$PATH" FORGE_PREFILL_SOURCE=1 FORGE_REQUIRE_EXISTING_STORE="$strict" \
            forge-service guest-owner "$store" "$port" >"$scratch/service" 2>"$scratch/service.err" &
    fi
    pid=$!
    ready
    snapshot start
    echo OWNER_READY
    if [ "$phase" = au ]; then
        group=$(((id - 2) / 3))
        if [ "$group" = 0 ]; then
            checked 90s guest-load verify 19090 0 "$precutover"
        else
            checked 90s guest-load audit-append 19090 0 "$precutover" 1 1
        fi
        checked 45s guest-load audit-append 19090 "$precutover" 64 "$group" 1
    else
        if [ "$id" = 7 ] && [ "$phase" = exp ]; then
            deadline=$(($(seconds) + 270))
            until [ -s "$store/payload.v1.seg" ]; do
                [ ! -f /host/finish ] || fail 'Router stopped before destination progress'
                [ "$(seconds)" -lt "$deadline" ] || fail 'No destination payload bytes observed'
                sleep .1
            done
            echo FIRST_DESTINATION_BYTES
        fi
        wait_flag finish 550
    fi
    finish
fi

bounded 15s umount /data
mounted=0
if [ "$id" = 1 ]; then echo ROUTER_COMPLETE; fi
