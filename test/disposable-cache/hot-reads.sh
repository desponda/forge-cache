#!/usr/bin/env bash
# Isolated healthy-owner A/B using the prebuilt router-hot example.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin

usage() {
    printf '%s\n' 'Usage: hot-reads.sh ABS_FORGE_SERVICE ABS_ROUTER_HOT ABS_SCRATCH router|edge|rolling [BASE_PORT]'
    printf '%s\n' 'Run on unprivileged Linux with ten free loopback ports (default 19000–19009).'
}

fail() { printf 'disposable hot reads: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 4 && $# != 5 ]]; then usage >&2; exit 2; fi
(( BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4) )) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 ]] || fail 'requires unprivileged Linux'
forge=$1 driver=$2 scratch=$3 role=$4 base=${5:-19000}
[[ $role == router || $role == edge || $role == rolling ]] || fail 'choose router, edge or rolling'
for executable in "$forge" "$driver"; do
    [[ $executable == /* && -f $executable && -x $executable ]] || fail 'use absolute executable paths'
done
[[ $scratch == /* && -d $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
[[ $scratch != / ]] || fail 'refusing the filesystem root as scratch'
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65526)) ||
    fail 'base port must be in 1024..65526'

port_closed() {
    local port=$1 error rc=0
    error=$(timeout -k 1s 1s /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$port" 2>&1) || rc=$?
    [[ $rc == 1 && $error == *'Connection refused'* ]]
}
for ((port = base; port < base + 10; port++)); do
    port_closed "$port" || fail "loopback port $port is unavailable"
done

run=$(mktemp -d -- "$scratch/forge-hot-reads.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
mkdir -- "$run"/{home,tmp,off,on}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp" TOKIO_WORKER_THREADS=2)
declare -A jobs
printf 'role=%s\npairs=2\nram_on_bytes=2097152\nram_on_admission=second-hit\nram_on_coalesce=0\n' "$role" >"$run/config"
sha256sum -- "$forge" "$driver" >"$run/binaries.sha256"

stop_jobs() {
    local grace=$1 actor pid deadline failed=0
    shift
    for actor in "$@"; do
        pid=${jobs[$actor]-}
        [[ -z $pid ]] || kill -TERM "$pid" 2>/dev/null || :
    done
    deadline=$((SECONDS + grace))
    for actor in "$@"; do
        pid=${jobs[$actor]-}
        [[ -n $pid ]] || continue
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            # GNU timeout owns the driver's process group. Escalate there
            # too so killing the watchdog cannot leave its command behind.
            if [[ $actor == driver ]]; then kill -KILL -- "-$pid" 2>/dev/null || :; fi
            kill -KILL "$pid" 2>/dev/null || :
            failed=1
        fi
    done
    deadline=$((SECONDS + 2))
    for actor in "$@"; do
        pid=${jobs[$actor]-}
        [[ -n $pid ]] || continue
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Trial child %s did not exit.\n' "$pid" >&2
            failed=1
        else
            wait "$pid" || failed=1
        fi
    done
    return "$failed"
}

cleanup() {
    local rc=$? failed=0
    trap - EXIT
    trap '' INT TERM HUP
    stop_jobs 4 driver || failed=1
    stop_jobs 12 off-front on-front || failed=1
    stop_jobs 12 off-action-a off-action-b on-action-a on-action-b off-owner on-owner || failed=1
    if ((rc == 0)); then rc=$failed; fi
    if ((rc)); then printf 'Trial failed. Evidence retained at %s\n' "$run" >&2; fi
    exit "$rc"
}

launching=0 signal_status=0
interrupted() {
    if ((signal_status == 0)); then signal_status=$1; fi
    if ((launching == 0)); then exit "$signal_status"; fi
}

trap cleanup EXIT
trap 'interrupted 130' INT
trap 'interrupted 143' TERM
trap 'interrupted 129' HUP

launch() {
    local actor=$1 stdout=$2 stderr=$3
    shift 3
    # Defer exit until the just-spawned child is registered for cleanup.
    launching=1
    "$@" >"$stdout" 2>"$stderr" &
    jobs[$actor]=$!
    launching=0
    if ((signal_status)); then exit "$signal_status"; fi
}

control() {
    timeout -k 2s 15s "${clean[@]}" "$forge" "$@"
}

prepare() {
    local dir=$1 pin
    mkdir -- "$dir"
    control prepare-member "$dir" >"$dir.pin" 2>"$dir.prepare.err"
    pin=$(<"$dir.pin")
    [[ $(wc -l <"$dir.pin") == 1 && $pin =~ ^[0-9a-f]{64}$ ]] ||
        fail "invalid prepared member receipt at $dir.pin"
    [[ $pin != "$(printf '%064d' 0)" ]] || fail "zero member pin at $dir.pin"
    printf '%s\n' "$pin"
}

start() {
    local actor=$1 expected=$2 pid deadline line log=$run/$1
    shift 2
    launch "$actor" "$log.out" "$log.err" "${clean[@]}" "$@"
    pid=${jobs[$actor]}
    deadline=$((SECONDS + 12))
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "$actor exited before readiness"
        if [[ -s $log.out ]] && IFS= read -r line <"$log.out"; then
            [[ $line == "$expected" ]] || fail "$actor announced a different listener"
            return
        fi
        sleep .05
    done
    fail "$actor readiness expired"
}

# Both roots enroll, but only one frontend carries client traffic in each
# arm. Keep placement fixed for the duration of the measurement.
rolling_fleet() {
    local dir=$1 id fleet i
    local -a ids=()
    for i in 0 1; do
        control disposable-live-init "$dir/layout" "$dir/root-$i" --rolling 2 \
            >"$dir/root-$i.id" 2>"$dir/init-$i.err"
        id=$(<"$dir/root-$i.id")
        [[ $(wc -l <"$dir/root-$i.id") == 1 && $id =~ ^[0-9a-f]{64}$ ]] || fail 'invalid rolling root ID'
        ids+=("$id")
    done
    [[ ${ids[0]} != "${ids[1]}" ]] || fail 'rolling root IDs agree'
    if [[ ${ids[0]} > ${ids[1]} ]]; then ids=("${ids[1]}" "${ids[0]}"); fi
    for i in 0 1; do
        control disposable-live-bind "$dir/layout" "$dir/root-$i" "${ids[0]},${ids[1]}" \
            >"$dir/fleet-$i" 2>"$dir/bind-$i.err"
    done
    fleet=$(<"$dir/fleet-0")
    [[ $(wc -l <"$dir/fleet-0") == 1 && $fleet =~ ^[0-9a-f]{64}$ ]] &&
        cmp -s -- "$dir/fleet-0" "$dir/fleet-1" || fail 'rolling root bindings disagree'
}

start_arm() {
    local arm=$1 slot=$2 dir=$run/$1 owner_port metrics_port front_port cas_pin ac_a ac_b ac_pin_a ac_pin_b
    local -a ram=()
    owner_port=$((base + slot))
    metrics_port=$((base + 2 + slot))
    front_port=$((base + 4 + slot))
    cas_pin=$(prepare "$dir/cas")
    start "$arm-owner" "127.0.0.1:$owner_port inventory=127.0.0.1:$metrics_port" \
        FORGE_REQUIRE_EXISTING_STORE=1 FORGE_INVENTORY_PORT="$metrics_port" \
        "$forge" "$dir/cas" "$owner_port"
    if [[ $arm == on ]]; then
        ram=(FORGE_FRONTEND_RAM_BYTES=2097152 FORGE_FRONTEND_RAM_ADMISSION=second-hit FORGE_FRONTEND_RAM_COALESCE=0)
    fi
    if [[ $role == router ]]; then
        mkdir -- "$dir/authority"
        control disposable-init "$dir/authority" "$owner_port" >"$dir/setup.out" 2>"$dir/setup.err"
        start "$arm-front" "127.0.0.1:$front_port" "${ram[@]}" \
            "$forge" disposable-router "$dir/authority" "$front_port"
        return
    fi

    ac_a=$((base + 6 + 2 * slot))
    ac_b=$((ac_a + 1))
    ac_pin_a=$(prepare "$dir/action-a")
    ac_pin_b=$(prepare "$dir/action-b")
    control disposable-layout "$dir/layout" "$owner_port=$cas_pin" "$ac_a=$ac_pin_a,$ac_b=$ac_pin_b" \
        >"$dir/setup.out" 2>"$dir/setup.err"
    control disposable-bind "$dir/layout" "$ac_a" "$dir/action-a" >>"$dir/setup.out" 2>>"$dir/setup.err"
    control disposable-bind "$dir/layout" "$ac_b" "$dir/action-b" >>"$dir/setup.out" 2>>"$dir/setup.err"
    start "$arm-action-a" "127.0.0.1:$ac_a" "$forge" disposable-actions "$dir/layout" "$ac_a" "$dir/action-a"
    start "$arm-action-b" "127.0.0.1:$ac_b" "$forge" disposable-actions "$dir/layout" "$ac_b" "$dir/action-b"
    if [[ $role == rolling ]]; then
        local fleet
        rolling_fleet "$dir"
        fleet=$(<"$dir/fleet-0")
        start "$arm-front" "127.0.0.1:$front_port" "${ram[@]}" \
            "$forge" disposable-live-edge "$dir/layout" "$dir/root-0" "$front_port" --fleet "$fleet"
    else
        start "$arm-front" "127.0.0.1:$front_port" "${ram[@]}" "$forge" disposable-edge "$dir/layout" "$front_port"
    fi
}

start_arm off 0
start_arm on 1

launch driver "$run/cells.jsonl" "$run/client.err" \
    timeout -k 2s 240s "${clean[@]}" "$driver" "$((base + 4))" "$((base + 5))" 2 \
    --owners "$((base + 2))" "$((base + 3))"
driver_rc=0
wait "${jobs[driver]}" || driver_rc=$?
unset 'jobs[driver]'
if ((driver_rc)); then
    printf 'router-hot exited %s. Tail of stdout and stderr follows.\n' "$driver_rc" >&2
    for capture in "$run/cells.jsonl" "$run/client.err"; do
        printf '  %s\n' "${capture##*/}" >&2
        tail -c 4096 -- "$capture" >&2 || :
        printf '\n' >&2
    done
    exit "$driver_rc"
fi
[[ -s $run/cells.jsonl ]] || fail 'router-hot completed without cells.jsonl'
printf 'Per-cell timings and outcomes %s\n' "$run/cells.jsonl"
