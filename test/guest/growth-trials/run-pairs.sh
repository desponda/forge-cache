#!/bin/sh
set -eu

fail() { echo "$*" >&2; exit 1; }
check=false
if [ "${1-}" = --check ]; then check=true; shift; fi
[ "$#" = 6 ] || fail 'Usage: run-pairs.sh [--check] small|wide ABS_NEW_CAPTURE ABS_LAUNCHER ABS_TOOLS ABS_UNPACED ABS_PACED'
profile=$1 capture=$2 launcher=$3 tools=$4 unpaced=$5 paced=$6
case "$profile" in small|wide) ;; *) fail "Unknown profile $profile";; esac
for path in "$capture" "$launcher" "$tools" "$unpaced" "$paced"; do
    case "$path" in /*) ;; *) fail "Expected an absolute path: $path";; esac
done
case "$capture" in */|*/.|*/..) fail 'Capture path must end in a new directory name';; esac
[ ! -e "$capture" ] && [ ! -L "$capture" ] || fail "Capture already exists: $capture"
parent=${capture%/*}
[ -d "${parent:-/}" ] && [ -w "${parent:-/}" ] || fail "Capture parent is unavailable: $parent"
for binary in "$launcher" "$unpaced" "$paced" "$tools/guest-load" "$tools/guest-usage" "$tools/disk-deltas"; do
    [ -f "$binary" ] && [ -x "$binary" ] || fail "Expected an executable file: $binary"
done
fixture=$(dirname "$0")/guest.sh
[ -f "$fixture" ] && [ -r "$fixture" ] || fail "Missing guest script beside $0"
if command -v timeout >/dev/null 2>&1; then watchdog=timeout
elif command -v gtimeout >/dev/null 2>&1; then watchdog=gtimeout
else fail 'timeout or gtimeout is required'; fi
"$watchdog" -k 1s 2s /bin/sh -c 'exit 0' || fail 'timeout must support a kill-after interval'

if command -v sha256sum >/dev/null 2>&1; then
    checksum() { sha256sum <"$1"; }
elif command -v shasum >/dev/null 2>&1; then
    checksum() { shasum -a 256 <"$1"; }
else
    fail 'sha256sum or shasum is required'
fi
digest() {
    sum=$(checksum "$1") || return 1
    printf '%s\n' "${sum%% *}"
}

record_tool() {
    fingerprint=$(digest "$2") || fail "Cannot fingerprint tool: $2"
    printf '%s %s\n' "$1" "$fingerprint"
}

stage_tools() {
    while IFS=' ' read -r name expected_hash; do
        cp "$1/$name" "$2/$name"
        [ "$(digest "$2/$name")" = "$expected_hash" ] || fail "Tool changed during capture: $name"
    done <<EOF
$tool_hashes
EOF
}

unpaced_sha=$(digest "$unpaced")
paced_sha=$(digest "$paced")
[ "$unpaced_sha" != "$paced_sha" ] || fail 'Both service binaries have the same fingerprint'
if "$check"; then
    echo "Preflight passed for $profile"
    exit 0
fi

umask 077
mkdir "$capture"
identity_path=$(mktemp -d "$capture/.capture.XXXXXXXX")
identity=${identity_path##*.}
rmdir "$identity_path"
printf '%s\n' "$identity" >"$capture/capture-id"
mkdir "$capture/tools"
tool_hashes=$(
    for tool in guest-load guest-usage disk-deltas; do
        record_tool "$tool" "$tools/$tool"
    done
    record_tool run.sh "$fixture"
)
for tool in guest-load guest-usage disk-deltas; do
    cp "$tools/$tool" "$capture/tools/$tool"
done
cp "$fixture" "$capture/tools/run.sh"

watchdog_pid=
interrupted=0
stop_requested=false
stop_watchdog() {
    if [ -n "$watchdog_pid" ] && ! "$stop_requested"; then
        stop_requested=true
        # The watchdog owns the launcher's process group and kill-after interval.
        kill -TERM "$watchdog_pid" 2>/dev/null || :
    fi
}
interrupt() {
    interrupted=$1
    trap '' HUP INT TERM
    stop_watchdog
}
check_interrupt() {
    if [ "$interrupted" != 0 ]; then
        echo "Interrupted ($interrupted) in $out" >&2
        exit "$interrupted"
    fi
}
trap 'interrupt 129' HUP
trap 'interrupt 130' INT
trap 'interrupt 143' TERM

bounded_log() {
    [ -f "$1" ] && [ ! -L "$1" ] && [ "$(wc -c <"$1")" -le 65536 ]
}

# Serial output can carry one terminal CR. Keep all other bytes and let
# the exit-marker check reject any earlier marker, including CRLF markers.
normalize_guest_log() {
    bounded_log "$1" || return 1
    cr=$(printf '\r')
    sed "s/${cr}\$//" "$1" >"$1.normalized" || return 1
    mv "$1.normalized" "$1"
}

for trial in u1 p1 p2 u2 u3 p3; do
    case "$trial" in
        u*) service=$unpaced expected=$unpaced_sha ;;
        p*) service=$paced expected=$paced_sha ;;
    esac
    printf '%s  bin/forge-service\n' "$expected" >>"$capture/trials.log"
    previous=-
    for phase in exp re au; do
        out=$capture/$trial$phase
        check_interrupt
        mkdir "$out" "$out/bin"
        stage_tools "$capture/tools" "$out/bin"
        cp "$service" "$out/bin/forge-service"
        [ "$(digest "$out/bin/forge-service")" = "$expected" ] || fail 'Service binary changed during capture'
        printf '%s\n' "$phase" "$profile" "$trial" "$identity" >"$out/bin/settings"
        echo "Running $trial$phase"
        check_interrupt
        launcher_status=0
        (
            cd "$out"
            exec "$watchdog" -k 10s 600s "$launcher" "$out" "$previous"
        ) >"$out/host.log" 2>"$out/launcher.stderr" &
        watchdog_pid=$!
        # A trap can run between spawning the watchdog and recording its PID.
        if [ "$interrupted" != 0 ]; then stop_watchdog; fi
        wait "$watchdog_pid" || launcher_status=$?
        finished_pid=$watchdog_pid
        watchdog_pid=
        # A trapped signal can interrupt wait before the watchdog has exited.
        if [ "$interrupted" != 0 ]; then wait "$finished_pid" || :; fi
        invalid_log=
        for node in 1 2 3 4 5 6 7; do
            log=$out/node$node.log
            normalize_guest_log "$log" || invalid_log=$log
        done
        check_interrupt
        [ "$launcher_status" = 0 ] || fail "Launcher failed ($launcher_status) in $out"
        [ -z "$invalid_log" ] || fail "Missing, oversized or invalid guest log: $invalid_log"
        bounded_log "$out/host.log" || fail "Invalid host log in $out"
        [ "$(awk '/^LAN sent=[0-9]+ dropped=[0-9]+ retries=[0-9]+$/ {n++} END {if (NR == 2) print n+0}' "$out/host.log")" = 2 ] ||
            fail "Expected two LAN counters in $out/host.log"
        for node in 1 2 3 4 5 6 7; do
            log=$out/node$node.log
            [ "$(tail -n 1 "$log")" = FORGE_VM_EXIT=0 ] &&
                [ "$(awk '/^FORGE_VM_EXIT=/ {n++} END {print n+0}' "$log")" = 1 ] ||
                fail "Guest failed or failed to exit: $log"
        done
        check_interrupt
        printf '%s complete\n' "$trial$phase" >>"$capture/trials.log"
        previous=$out
    done
done
check_interrupt
