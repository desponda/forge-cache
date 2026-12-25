#!/bin/sh
# Only inside the offline seven-guest quorum lab. The supervisor delivers
# markers after observing the corresponding guest's process transition.
set -eu
phase=$1
cfg=/data/quorum.conf
a=19000
b=19001
pa= pb= pa_start= pb_start= logs=
fail() { echo "$*" >&2; exit 1; }
# /proc stat fields after the last ") " start at state, parent PID and
# eventually starttime (field 22). Check both ownership and process lifetime.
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
    [ -n "$2" ] && child_start "$1" && [ "$birth" = "$2" ]
}
same_child() {
    owned_child "$1" "$2" || return 1
    case "$state" in Z|X|x) return 1 ;; esac
}
can_reap() {
    owned_child "$1" "$2" || ! kill -0 "$1" 2>/dev/null
}
wait_stopped() {
    polls=0
    while same_child "$1" "$2"; do
        [ "$polls" -lt "$3" ] || return 1
        polls=$((polls+1))
        sleep .1
    done
}
stop() {
    case "$1" in
        TERM) limit=150 expected=0 ;;
        KILL) limit=50 expected=137 ;;
        *) fail 'unexpected router stop signal' ;;
    esac
    same_child "$2" "$3" || fail "router $4 exited or changed before $1"
    kill "-$1" "$2" || fail "cannot send $1 to router $4"
    wait_stopped "$2" "$3" "$limit" || fail "router $4 did not exit after $1"
    can_reap "$2" "$3" || fail "router $4 identity changed before wait"
    status=0
    wait "$2" 2>/dev/null || status=$?
    [ "$status" -eq "$expected" ] || fail "router $4 exit $status after $1"
}
reap() {
    [ -n "$1" ] || return 0
    wait_stopped "$1" "$2" 10 || return 1
    can_reap "$1" "$2" || return 1
    wait "$1" 2>/dev/null || :
}
cleanup() {
    result=$?
    trap - EXIT
    trap '' HUP INT TERM
    if same_child "$pa" "$pa_start"; then kill -KILL "$pa" 2>/dev/null || :; fi
    if same_child "$pb" "$pb_start"; then kill -KILL "$pb" 2>/dev/null || :; fi
    reap "$pa" "$pa_start" || result=1
    reap "$pb" "$pb_start" || result=1
    if [ -n "$logs" ]; then rm -rf -- "$logs" || result=1; fi
    exit "$result"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
logs=$(mktemp -d /tmp/forge-quorum-router.XXXXXX)

check_routers() {
    [ -z "$pa" ] || same_child "$pa" "$pa_start" || fail "router $a exited or changed"
    [ -z "$pb" ] || same_child "$pb" "$pb_start" || fail "router $b exited or changed"
}
expect() {
    i=0
    until [ -f "/host/$1" ]; do
        check_routers
        i=$((i+1))
        [ "$i" -lt 650 ] || fail "missing supervisor event $1"
        sleep .1
    done
}
start() {
    case "$1" in "$a"|"$b") ;; *) fail 'unexpected router listen port' ;; esac
    log=$logs/router.$1
    : >"$log"
    # Defer termination only until the new child is registered for cleanup.
    interrupted=0
    trap 'interrupted=1' HUP INT TERM
    forge-service guest-quorum-router "$cfg" "$1" >>"$log" 2>&1 &
    child=$!
    started=
    if child_start "$child"; then started=$birth; fi
    case "$1" in
        "$a") pa=$child pa_start=$started ;;
        "$b") pb=$child pb_start=$started ;;
    esac
    trap 'exit 1' HUP INT TERM
    [ "$interrupted" -eq 0 ] || exit 1
    i=0
    while :; do
        if ! same_child "$child" "$started" || [ "$i" -ge 160 ]; then
            tail -c 2048 "$log" >&2
            fail "router $1 did not start"
        fi
        if grep -Fxq "127.0.0.1:$1" "$log" && same_child "$child" "$started"; then
            break
        fi
        i=$((i+1))
        sleep .1
    done
    echo "ROUTER_READY port=$1"
}
probe() {
    timeout -k 2 50 quorum-probe "$@"
    check_routers
}

expect go
case "$phase" in
    fresh)
        timeout -k 2 35 forge-service guest-quorum-init "$cfg"
        cp "$cfg" /data/initial
        sync
        ;;
    reopen) cmp /data/initial "$cfg" ;;
    *) fail 'expected fresh or reopen' ;;
esac
fingerprint=$(sha256sum "$cfg")
echo "CONFIG_SHA256=${fingerprint%% *}"
start "$a"
start "$b"
if [ "$phase" = fresh ]; then
    probe seed "$a" 0 12
    probe verify "$b" 0 12
    echo REQUEST_DOWN1
    expect stopped1
    probe seed "$a" 12 12
    probe verify "$b" 0 24
    stop KILL "$pa" "$pa_start" "$a"; pa= pa_start=
    start "$a"
    probe verify "$a" 0 24
    echo REQUEST_DOWN2
    expect stopped2
    probe unavailable "$a" 24 4
    echo REQUEST_RESTORE
    expect restored
    probe missing "$b" 24 4
    probe verify "$b" 0 24
    echo REQUEST_OWNER_STOP
    expect owner_stopped
    probe read-only "$a" 0 24
    echo REQUEST_OWNER_RESTORE
    expect owner_restored
fi
for port in "$a" "$b"; do
    probe verify "$port" 0 24
    probe missing "$port" 24 4
    probe missing "$port" 2147483648 24
done
# Query one row beyond each expected namespace size. Any extra row or a
# truncated snapshot fails the independent auditor.
audit_catalog() {
    limit=$1
    shift
    (
        ulimit -f 256
        timeout -k 2 10 etcdctl --endpoints=http://198.51.100.4:19203 \
            --command-timeout=6s --write-out=json get /forge/v1/ --prefix \
            --consistency=l --limit="$limit"
    ) >/tmp/snapshot
    timeout -k 2 10 quorum-audit "$cfg" "$@" </tmp/snapshot
}
audit_catalog 99
if [ "$phase" = reopen ]; then
    probe race "$a" "$b" 8
    audit_catalog 179 --post-race
fi
cmp /data/initial "$cfg"
stop TERM "$pa" "$pa_start" "$a"; pa= pa_start=
stop TERM "$pb" "$pb_start" "$b"; pb= pb_start=
echo "ROUTER_COMPLETE phase=$phase"
