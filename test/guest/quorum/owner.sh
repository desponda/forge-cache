#!/bin/sh
set -eu
slot=$1
phase=$2
case "$slot" in 1|2|3) ;; *) exit 2 ;; esac
case "$phase" in
    fresh) existing=0; mkdir /data/store ;;
    reopen) existing=1 ;;
    *) exit 2 ;;
esac
addr=192.0.2.$((2+4*(slot-1)))
port=$((19100+slot))
pid=
cleanup() {
    if [ -n "$pid" ]; then
        kill -KILL "$pid" 2>/dev/null || :
        wait "$pid" 2>/dev/null || :
    fi
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
start() {
    FORGE_REQUIRE_EXISTING_STORE=$existing forge-service guest-owner /data/store "$port" >/tmp/service 2>&1 &
    pid=$!
    i=0
    until grep -Fxq "$addr:$port" /tmp/service; do
        i=$((i+1))
        if [ "$i" -ge 150 ] || ! kill -0 "$pid" 2>/dev/null; then
            tail -c 2048 /tmp/service
            exit 1
        fi
        sleep .1
    done
}
expect() {
    i=0
    until [ -f "/host/$1" ]; do
        i=$((i+1))
        [ "$i" -lt 2600 ] || exit 1
        if [ -n "$pid" ]; then kill -0 "$pid"; fi
        sleep .1
    done
}
start
echo "OWNER_READY slot=$slot"
if [ "$slot" = 3 ] && [ "$phase" = fresh ]; then
    expect stop_owner
    kill -KILL "$pid"
    status=0
    wait "$pid" 2>/dev/null || status=$?
    pid=
    if [ "$status" -ne 137 ]; then
        printf 'owner %s exit %s after KILL\n' "$slot" "$status" >&2
        exit 1
    fi
    echo "OWNER_STOPPED slot=$slot"
    expect restart_owner
    existing=1
    start
    echo "OWNER_REJOINED slot=$slot"
fi
stop() {
    kill -TERM "$pid"
    i=0
    while kill -0 "$pid" 2>/dev/null; do
        i=$((i+1))
        [ "$i" -lt 200 ] || exit 1
        sleep .1
    done
    wait "$pid"
    pid=
}
expect finish
stop
# Reopen the same disk on loopback after the router has exited. Published
# data must be on all three replicas. A failed third write can leave
# unreferenced bytes on the first two, never a visible router receipt.
addr=127.0.0.1
port=19090
FORGE_REQUIRE_EXISTING_STORE=1 forge-service /data/store "$port" >/tmp/audit 2>&1 &
pid=$!
i=0
until grep -Fxq "$addr:$port" /tmp/audit; do
    i=$((i+1))
    if [ "$i" -ge 150 ] || ! kill -0 "$pid" 2>/dev/null; then
        tail -c 2048 /tmp/audit
        exit 1
    fi
    sleep .1
done
timeout -k 2 30 quorum-probe owner-audit "$port" 0 24
if [ "$slot" = 3 ]; then mode=missing; else mode=owner-audit; fi
timeout -k 2 30 quorum-probe "$mode" "$port" 2147483648 24
if [ "$phase" = reopen ]; then
    for first in 10000 20000 30000; do
        timeout -k 2 30 quorum-probe owner-audit "$port" "$first" 8
    done
fi
stop
echo "OWNER_COMPLETE slot=$slot"
