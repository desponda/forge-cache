#!/bin/sh
# Only inside the offline seven-guest quorum lab. The supervisor delivers
# markers after observing the corresponding guest's process transition.
set -eu
phase=$1
cfg=/data/quorum.conf
a=19000
b=19001
pa= pb=
fail() { echo "$*" >&2; exit 1; }
stop() {
    kill -TERM "$1"
    i=0
    while kill -0 "$1" 2>/dev/null; do
        i=$((i+1))
        [ "$i" -lt 150 ] || fail 'router did not stop'
        sleep .1
    done
    wait "$1"
}
cleanup() {
    for child in "$pa" "$pb"; do
        if [ -n "$child" ]; then
            kill -KILL "$child" 2>/dev/null || :
            wait "$child" 2>/dev/null || :
        fi
    done
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
expect() {
    i=0
    until [ -f "/host/$1" ]; do
        i=$((i+1))
        [ "$i" -lt 650 ] || fail "missing supervisor event $1"
        sleep .1
    done
}
start() {
    forge-service guest-quorum-router "$cfg" "$1" >"/tmp/router.$1" 2>&1 &
    child=$!
    i=0
    until grep -Fxq "127.0.0.1:$1" "/tmp/router.$1"; do
        i=$((i+1))
        if [ "$i" -ge 160 ] || ! kill -0 "$child" 2>/dev/null; then
            tail -c 2048 "/tmp/router.$1"
            fail "router $1 did not start"
        fi
        sleep .1
    done
    echo "ROUTER_READY port=$1"
}
probe() {
    timeout -k 2 50 quorum-probe "$@"
    kill -0 "$pa"
    kill -0 "$pb"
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
start "$a"; pa=$child
start "$b"; pb=$child
if [ "$phase" = fresh ]; then
    probe seed "$a" 0 12
    probe verify "$b" 0 12
    echo REQUEST_DOWN1
    expect stopped1
    probe seed "$a" 12 12
    probe verify "$b" 0 24
    kill -KILL "$pa"
    status=0
    wait "$pa" 2>/dev/null || status=$?
    pa=
    [ "$status" -eq 137 ] || fail "router $a exit $status after KILL"
    start "$a"; pa=$child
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
stop "$pa"; pa=
stop "$pb"; pb=
echo "ROUTER_COMPLETE phase=$phase"
