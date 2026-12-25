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
pid= pid_start= logs=
fail() { printf 'owner %s: %s\n' "$slot" "$*" >&2; exit 1; }

# Match a direct child of this shell and its recorded /proc starttime.
child_start() {
    case "$1" in ''|*[!0-9]*) return 1 ;; esac
    IFS= read -r stat 2>/dev/null <"/proc/$1/stat" || return 1
    [ "${stat%% *}" = "$1" ] || return 1
    set -- ${stat##*) }
    [ "$#" -ge 20 ] && [ "$2" = "$$" ] || return 1
    case "${20}" in ''|*[!0-9]*) return 1 ;; esac
    state=$1
    birth=${20}
}
owned_child() {
    [ -n "$pid_start" ] && child_start "$pid" && [ "$birth" = "$pid_start" ]
}
same_child() {
    owned_child || return 1
    case "$state" in Z|X|x) return 1 ;; esac
}
can_reap() {
    owned_child || ! kill -0 "$pid" 2>/dev/null
}
wait_stopped() {
    polls=0
    while same_child; do
        [ "$polls" -lt "$1" ] || return 1
        polls=$((polls+1))
        sleep .1
    done
}
cleanup() {
    result=$?
    trap - EXIT
    trap '' HUP INT TERM
    if [ -n "$pid" ]; then
        if same_child; then kill -KILL "$pid" 2>/dev/null || :; fi
        if wait_stopped 10 && can_reap; then
            wait "$pid" 2>/dev/null || :
        else
            result=1
        fi
    fi
    if [ -n "$logs" ]; then rm -rf -- "$logs" || result=1; fi
    exit "$result"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
logs=$(mktemp -d /tmp/forge-quorum-owner.XXXXXX)

start() {
    log=$logs/$1
    shift
    : >"$log"
    # Defer termination only until the new child is registered for cleanup.
    interrupted=0
    trap 'interrupted=1' HUP INT TERM
    FORGE_REQUIRE_EXISTING_STORE=$existing forge-service "$@" >>"$log" 2>&1 &
    pid=$!
    pid_start=
    if child_start "$pid"; then pid_start=$birth; fi
    trap 'exit 1' HUP INT TERM
    [ "$interrupted" -eq 0 ] || exit 1
    i=0
    while :; do
        if ! same_child || [ "$i" -ge 150 ]; then
            tail -c 2048 "$log" >&2
            fail "listener $addr:$port did not start"
        fi
        if grep -Fxq "$addr:$port" "$log" && same_child; then
            break
        fi
        i=$((i+1))
        sleep .1
    done
}
expect() {
    i=0
    until [ -f "/host/$1" ]; do
        i=$((i+1))
        [ "$i" -lt 2600 ] || exit 1
        [ -z "$pid" ] || same_child || fail 'service exited or changed'
        sleep .1
    done
}
stop() {
    case "$1" in
        TERM) limit=200 expected=0 ;;
        KILL) limit=50 expected=137 ;;
        *) fail 'unexpected owner stop signal' ;;
    esac
    same_child || fail "service exited or changed before $1"
    kill "-$1" "$pid" || fail "cannot send $1 to service"
    wait_stopped "$limit" || fail "service did not exit after $1"
    can_reap || fail 'service identity changed before wait'
    status=0
    wait "$pid" 2>/dev/null || status=$?
    pid= pid_start=
    [ "$status" -eq "$expected" ] || fail "service exit $status after $1"
}

start service guest-owner /data/store "$port"
echo "OWNER_READY slot=$slot"
if [ "$slot" = 3 ] && [ "$phase" = fresh ]; then
    expect stop_owner
    stop KILL
    echo "OWNER_STOPPED slot=$slot"
    expect restart_owner
    existing=1
    start service guest-owner /data/store "$port"
    echo "OWNER_REJOINED slot=$slot"
fi
expect finish
stop TERM
# Reopen the same disk on loopback after the router has exited. Published
# data must be on all three replicas. A failed third write can leave
# unreferenced bytes on the first two, never a visible router receipt.
addr=127.0.0.1
port=19090
existing=1
start audit /data/store "$port"
timeout -k 2 30 quorum-probe owner-audit "$port" 0 24
if [ "$slot" = 3 ]; then mode=missing; else mode=owner-audit; fi
timeout -k 2 30 quorum-probe "$mode" "$port" 2147483648 24
if [ "$phase" = reopen ]; then
    for first in 10000 20000 30000; do
        timeout -k 2 30 quorum-probe owner-audit "$port" "$first" 8
    done
fi
stop TERM
echo "OWNER_COMPLETE slot=$slot"
