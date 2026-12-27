#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() {
    cat <<'HELP'
Usage: read-pressure.sh ABS_BASELINE ABS_CANDIDATE ABS_ROUTER_HOT ABS_SCRATCH

On unprivileged Linux, run two independent one-owner disposable routers.
Use prebuilt trusted binaries and a writable local scratch directory. All
listeners use OS-assigned IPv4 loopback ports. Both arms run with RAM
disabled. The driver labels baseline "off" and candidate "on".

Compare matching pair, scenario and client-count rows in cells.jsonl.
Read verified goodput and latency alongside capacity refusals. The driver
verifies returned bytes and reverses arm order in the second pair. Owner
stores are fresh at setup and warmed by the driver before each cell.
The evidence directory is retained on success and failure.
HELP
}

fail() { printf 'disposable read pressure: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 4 ]]; then usage >&2; exit 2; fi
[[ $(uname -s) == Linux && $EUID != 0 ]] || fail 'requires unprivileged Linux'

baseline=$1 candidate=$2 driver=$3 scratch=$4
for binary in "$baseline" "$candidate" "$driver"; do
    [[ $binary == /* && -f $binary && -x $binary ]] || fail 'use absolute executable paths'
done
[[ $scratch == /* && -d $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
[[ $scratch != / ]] || fail 'refusing the filesystem root as scratch'

run=$(mktemp -d -- "$scratch/forge-read-pressure.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
mkdir -- "$run"/{home,tmp,off,on}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp" TOKIO_WORKER_THREADS=2)
owner_pids=() router_pids=()
watchdog_pid=
launching=0 signal_status=0

stop_jobs() {
    local grace=$1 group=$2 pid deadline failed=0
    shift 2
    if (($# == 0)); then return 0; fi
    for pid in "$@"; do kill -TERM "$pid" 2>/dev/null || :; done
    deadline=$((SECONDS + grace))
    for pid in "$@"; do
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Trial child %s exceeded shutdown deadline.\n' "$pid" >&2
            # GNU timeout's command belongs to its process group.
            if [[ $group == watchdog ]]; then kill -KILL -- "-$pid" 2>/dev/null || :; fi
            kill -KILL "$pid" 2>/dev/null || :
            failed=1
        fi
    done
    deadline=$((SECONDS + 2))
    for pid in "$@"; do
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Trial child %s survived forced shutdown.\n' "$pid" >&2
            failed=1
        else
            wait "$pid" || failed=1
        fi
    done
    return "$failed"
}

cleanup() {
    local rc=$? failed=0
    trap '' INT TERM HUP
    trap - EXIT
    stop_jobs 4 watchdog ${watchdog_pid:+"$watchdog_pid"} || failed=1
    stop_jobs 12 service "${router_pids[@]+"${router_pids[@]}"}" || failed=1
    stop_jobs 12 service "${owner_pids[@]+"${owner_pids[@]}"}" || failed=1
    if ((rc == 0)); then rc=$failed; fi
    if ((rc)); then printf 'Trial failed. Evidence retained at %s\n' "$run" >&2; fi
    exit "$rc"
}

interrupted() {
    if ((signal_status == 0)); then signal_status=$1; fi
    if ((launching == 0)); then exit "$signal_status"; fi
}

trap cleanup EXIT
trap 'interrupted 130' INT
trap 'interrupted 143' TERM
trap 'interrupted 129' HUP

launch() {
    local kind=$1 stdout=$2 stderr=$3 pid
    shift 3
    # Exit only after the new child is registered for ordered cleanup.
    launching=1
    "$@" >"$stdout" 2>"$stderr" &
    pid=$!
    case $kind in
        owner) owner_pids+=("$pid") ;;
        router) router_pids+=("$pid") ;;
        watchdog) watchdog_pid=$pid ;;
    esac
    launching=0
    if ((signal_status)); then exit "$signal_status"; fi
}

wait_watchdog() {
    local rc=0
    wait "$watchdog_pid" || rc=$?
    watchdog_pid=
    return "$rc"
}

control() {
    local stdout=$1 stderr=$2
    shift 2
    launch watchdog "$stdout" "$stderr" timeout -k 2s 15s "${clean[@]}" "$@"
    wait_watchdog
}

printf 'off=baseline\non=candidate\npairs=2\nram=disabled\n' >"$run/config"
sha256sum -- "$baseline" "$candidate" "$driver" >"$run/binaries.sha256"

start() {
    local role=$1 log=$2 pid deadline line
    shift 2
    launch "$role" "$log.out" "$log.err" "${clean[@]}" "$@"
    pid=$!
    deadline=$((SECONDS + 12))
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "${log#"$run/"} exited before readiness"
        if [[ -s $log.out ]] && IFS= read -r -n 32 line <"$log.out"; then
            [[ $line =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ ]] ||
                fail "${log#"$run/"} announced an invalid listener"
            port=${BASH_REMATCH[1]}
            ((port <= 65535)) || fail "${log#"$run/"} announced an invalid port"
            return
        fi
        sleep .05
    done
    fail "${log#"$run/"} readiness expired"
}

start_arm() {
    local dir=$run/$1 binary=$2 owner
    mkdir -- "$dir"/{owner,authority}
    control "$dir/prepare.out" "$dir/prepare.err" "$binary" prepare-member "$dir/owner"
    start owner "$dir/owner" FORGE_REQUIRE_EXISTING_STORE=1 "$binary" "$dir/owner" 0
    owner=$port
    control "$dir/setup.out" "$dir/setup.err" "$binary" disposable-init "$dir/authority" "$owner"
    start router "$dir/router" "$binary" disposable-router "$dir/authority" 0
    printf 'arm=%s owner_port=%s router_port=%s\n' "$1" "$owner" "$port" >>"$run/config"
}

start_arm off "$baseline"
off=$port
start_arm on "$candidate"
on=$port

status=0
launch watchdog "$run/cells.jsonl" "$run/client.err" \
    timeout -k 2s 240s "${clean[@]}" "$driver" "$off" "$on" 2
wait_watchdog || status=$?
printf '%s\n' "$status" >"$run/client.status"
sha256sum -c -- "$run/binaries.sha256" >"$run/binaries.check" 2>&1 ||
    fail 'binary digest changed during the trial'
((status == 0)) || fail "router-hot exited $status"
# The driver checks cell contents. Its header and 24 cells must all be present.
[[ $(wc -l <"$run/cells.jsonl") -eq 25 ]] || fail 'router-hot output is incomplete'
for pid in "${router_pids[@]}" "${owner_pids[@]}"; do
    kill -0 "$pid" 2>/dev/null || fail 'service exited during measurement'
done
printf 'Per-cell timings and outcomes %s\n' "$run/cells.jsonl"
