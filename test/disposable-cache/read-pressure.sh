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
pids=()
client_pid=

cleanup() {
    local rc=$? pid deadline
    trap - EXIT
    trap '' INT TERM HUP
    if [[ -n $client_pid ]]; then
        pids+=("$client_pid")
    fi
    for pid in "${pids[@]+"${pids[@]}"}"; do kill -TERM "$pid" 2>/dev/null || :; done
    deadline=$((SECONDS + 12))
    for pid in "${pids[@]+"${pids[@]}"}"; do
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Trial child %s exceeded shutdown deadline.\n' "$pid" >&2
            kill -KILL "$pid" 2>/dev/null || :
            rc=1
        fi
    done
    deadline=$((SECONDS + 2))
    for pid in "${pids[@]+"${pids[@]}"}"; do
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Trial child %s survived forced shutdown.\n' "$pid" >&2
            rc=1
        else
            wait "$pid" || rc=1
        fi
    done
    if ((rc)); then printf 'Trial failed. Evidence retained at %s\n' "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

printf 'off=baseline\non=candidate\npairs=2\nram=disabled\n' >"$run/config"
sha256sum -- "$baseline" "$candidate" "$driver" >"$run/binaries.sha256"

start() {
    local log=$1 pid deadline line
    shift
    "${clean[@]}" "$@" >"$log.out" 2>"$log.err" &
    pid=$!
    pids+=("$pid")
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
    timeout -k 2s 15s "${clean[@]}" "$binary" prepare-member "$dir/owner" \
        >"$dir/prepare.out" 2>"$dir/prepare.err"
    start "$dir/owner" FORGE_REQUIRE_EXISTING_STORE=1 "$binary" "$dir/owner" 0
    owner=$port
    timeout -k 2s 15s "${clean[@]}" "$binary" disposable-init "$dir/authority" "$owner" \
        >"$dir/setup.out" 2>"$dir/setup.err"
    start "$dir/router" "$binary" disposable-router "$dir/authority" 0
    printf 'arm=%s owner_port=%s router_port=%s\n' "$1" "$owner" "$port" >>"$run/config"
}

start_arm off "$baseline"
off=$port
start_arm on "$candidate"
on=$port

status=0
timeout -k 2s 240s "${clean[@]}" "$driver" "$off" "$on" 2 \
    >"$run/cells.jsonl" 2>"$run/client.err" &
client_pid=$!
wait "$client_pid" || status=$?
client_pid=
printf '%s\n' "$status" >"$run/client.status"
sha256sum -c -- "$run/binaries.sha256" >"$run/binaries.check" 2>&1 ||
    fail 'binary digest changed during the trial'
((status == 0)) || fail "router-hot exited $status"
# The driver checks cell contents. Its header and 24 cells must all be present.
[[ $(wc -l <"$run/cells.jsonl") -eq 25 ]] || fail 'router-hot output is incomplete'
for pid in "${pids[@]}"; do
    kill -0 "$pid" 2>/dev/null || fail 'service exited during measurement'
done
printf 'Per-cell timings and outcomes %s\n' "$run/cells.jsonl"
