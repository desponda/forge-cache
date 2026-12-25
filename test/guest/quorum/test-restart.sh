#!/bin/sh
# Offline shell regression. Substitute private paths and synthetic proc rows;
# the fake services are direct child processes and open no sockets.
set -eu
umask 077
export LC_ALL=C
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
suite=$(mktemp -d /tmp/forge-quorum-restart-test.XXXXXX)
trap 'rm -rf -- "$suite"' EXIT
trap 'exit 1' HUP INT TERM

fail() {
    printf '%s\n' "$*" >&2
    if [ -n "${fixture-}" ]; then
        tail -c 2048 "$fixture/out" "$fixture/err" >&2
    fi
    exit 1
}

mkdir "$suite/bin"
cat >"$suite/bin/mock-proc" <<'SH'
#!/bin/sh
set -eu
pid=$1 parent=$2
kill -0 "$pid" 2>/dev/null || exit 1
token=$FIXTURE/proc/$pid.token
if [ ! -f "$token" ]; then
    count=$(cat "$FIXTURE/launch-count")
    count=$((count+1))
    printf '%s\n' "$count" >"$FIXTURE/launch-count"
    printf '%s\n' "$pid" >>"$FIXTURE/children"
    printf '%s\n' "$count" >"$token"
    case "$SCENARIO:$count" in router-cancel:2|owner-cancel:1) kill -TERM "$parent" ;; esac
fi
birth=$(cat "$token")
if [ "$SCENARIO" = identity-changed ] && [ "$birth" -eq 1 ] && [ -f "$FIXTURE/probe-called" ]; then
    birth=999
fi
{
    printf '%s (mock ) forge service) S %s' "$pid" "$parent"
    n=0
    while [ "$n" -lt 17 ]; do printf ' 0'; n=$((n+1)); done
    printf ' %s 0\n' "$birth"
} >"$FIXTURE/proc/$pid.stat"
SH

cat >"$suite/bin/forge-service" <<'SH'
#!/bin/sh
set -eu
case "$1" in
    guest-quorum-init) printf 'config\n' >"$2"; exit 0 ;;
    guest-quorum-router) addr="127.0.0.1:$3" ;;
    guest-owner) addr="192.0.2.10:$3" ;;
    *) addr="127.0.0.1:$2" ;;
esac
printf '%s %s\n' "$$" "$addr" >>"$FIXTURE/services"
trap 'printf "TERM %s\n" "$$" >>"$FIXTURE/signals"; exit 0' TERM
case "$SCENARIO:$addr" in
    router-cancel:127.0.0.1:19001|router-timeout:127.0.0.1:19001|audit-timeout:127.0.0.1:19090) ;;
    router-stale:127.0.0.1:19000|owner-stale:192.0.2.10:19103)
        # The restarted process deliberately prints nothing.
        set -- $(awk -v addr="$addr" '$2 == addr {n++} END {print n}' "$FIXTURE/services")
        if [ "$1" -eq 1 ]; then printf '%s\n' "$addr"; fi
        ;;
    *) printf '%s\n' "$addr" ;;
esac
while [ -d "$FIXTURE" ] && [ ! -e "$FIXTURE/abort" ]; do
    /bin/sleep .02 </dev/null >/dev/null 2>&1
done
SH

cat >"$suite/bin/timeout" <<'SH'
#!/bin/sh
set -eu
[ "$1" = -k ]
shift 3
exec "$@"
SH

cat >"$suite/bin/quorum-probe" <<'SH'
#!/bin/sh
touch "$FIXTURE/probe-called"
printf '%s\n' "$*" >>"$FIXTURE/probes"
SH

cat >"$suite/bin/etcdctl" <<'SH'
#!/bin/sh
echo snapshot
SH

cat >"$suite/bin/quorum-audit" <<'SH'
#!/bin/sh
[ "$(cat)" = snapshot ]
SH

cat >"$suite/bin/sync" <<'SH'
#!/bin/sh
exit 0
SH

cat >"$suite/bin/sleep" <<'SH'
#!/bin/sh
[ "$*" = .1 ] && exec /bin/sleep .004
exec /bin/sleep "$@"
SH
chmod +x "$suite/bin/"*

prepare() {
    fixture=$suite/$1
    mkdir -p "$fixture/host" "$fixture/data" "$fixture/tmp" "$fixture/proc"
    touch "$fixture/host/go" "$fixture/host/stopped1" "$fixture/host/stopped2" \
        "$fixture/host/restored" "$fixture/host/owner_stopped" "$fixture/host/owner_restored" \
        "$fixture/host/stop_owner" "$fixture/host/restart_owner" "$fixture/host/finish"
    printf '0\n' >"$fixture/launch-count"
    printf 'config\n' >"$fixture/data/quorum.conf"
    cp "$fixture/data/quorum.conf" "$fixture/data/initial"
    # Redirect only fixture paths. Inject proc observations before the real
    # parser so the same lifecycle test can run on hosts without Linux procfs.
    sed -e "s|/tmp/|$fixture/tmp/|g" -e "s|/host/|$fixture/host/|g" \
        -e "s|/data/|$fixture/data/|g" -e "s|/proc/\(.*\)/stat|$fixture/proc/\1.stat|" \
        -e '/IFS= read -r stat/i\
    mock-proc "$1" "$$" || return 1
' "$here/$2.sh" >"$fixture/role.sh"
}

run() {
    scenario=$1
    shift
    env PATH="$suite/bin:$PATH" FIXTURE="$fixture" SCENARIO="$scenario" \
        sh "$fixture/role.sh" "$@" >"$fixture/out" 2>"$fixture/err" &
    runner=$!
    (
        i=0
        while [ ! -e "$fixture/done" ] && [ "$i" -lt 200 ]; do
            /bin/sleep .04
            i=$((i+1))
        done
        if [ ! -e "$fixture/done" ]; then
            touch "$fixture/late" "$fixture/abort"
            kill -TERM "$runner" 2>/dev/null || :
        fi
    ) &
    watchdog=$!
    result=0
    wait "$runner" || result=$?
    touch "$fixture/done"
    wait "$watchdog"
    [ ! -e "$fixture/late" ] || fail 'fixture exceeded its test deadline'
}

expect_failure() {
    [ "$result" -ne 0 ] || fail 'expected role failure'
    if grep -Eq '^(ROUTER_COMPLETE|OWNER_COMPLETE)' "$fixture/out"; then
        fail 'failed role emitted a completion receipt'
    fi
}

expect_reaped() {
    [ -s "$fixture/children" ] || fail 'mock never observed a child'
    while read -r child; do
        if kill -0 "$child" 2>/dev/null; then fail 'fixture child was left running'; fi
    done <"$fixture/children"
}

prepare router-cancel router
run router-cancel reopen
expect_failure
[ "$(cat "$fixture/launch-count")" = 2 ] || fail 'second start was not exercised'
[ "$(grep -c '^ROUTER_READY ' "$fixture/out")" = 1 ] || fail 'unready second router was announced'
expect_reaped

prepare owner-cancel owner
run owner-cancel 3 reopen
expect_failure
[ "$(cat "$fixture/launch-count")" = 1 ] || fail 'owner startup cancellation was not exercised'
[ ! -s "$fixture/out" ] || fail 'cancelled owner was announced'
expect_reaped

prepare router-timeout router
run router-timeout reopen
expect_failure
grep -Fq 'router 19001 did not start' "$fixture/err" || fail 'second startup timeout was not exercised'
expect_reaped

prepare router-stale router
run router-stale fresh
expect_failure
[ "$(cat "$fixture/launch-count")" = 3 ] || fail 'router restart was not exercised'
[ "$(grep -c '^ROUTER_READY port=19000$' "$fixture/out")" = 1 ] || fail 'stale router readiness was reused'
expect_reaped

prepare owner-stale owner
run owner-stale 3 fresh
expect_failure
grep -Fxq 'OWNER_STOPPED slot=3' "$fixture/out" || fail 'owner restart was not exercised'
if grep -Fxq 'OWNER_REJOINED slot=3' "$fixture/out"; then fail 'stale owner readiness was reused'; fi
expect_reaped

prepare audit-timeout owner
run audit-timeout 3 reopen
expect_failure
grep -Fq 'listener 127.0.0.1:19090 did not start' "$fixture/err" || fail 'audit startup timeout was not exercised'
[ ! -f "$fixture/probes" ] || fail 'audit probed a listener before readiness'
expect_reaped

prepare identity-changed router
run identity-changed reopen
expect_failure
grep -Fq 'router 19000 exited or changed' "$fixture/err" || fail 'process identity mismatch was not exercised'
first=$(sed -n '1p' "$fixture/children")
kill -0 "$first" 2>/dev/null || fail 'cleanup signaled a mismatched process'
touch "$fixture/abort"

for role in router owner; do
    prepare "healthy-$role" "$role"
    if [ "$role" = router ]; then
        run healthy reopen
        grep -Fxq 'ROUTER_COMPLETE phase=reopen' "$fixture/out" || fail 'missing router completion'
    else
        run healthy 3 reopen
        grep -Fxq 'OWNER_COMPLETE slot=3' "$fixture/out" || fail 'missing owner completion'
    fi
    [ "$result" -eq 0 ] || fail 'healthy role failed'
    expect_reaped
done

printf '%s\n' 'PASS test-restart: startup cancellation and timeout, stale readiness, identity mismatch, and clean completion'
