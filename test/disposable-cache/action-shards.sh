#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin

usage() {
    printf '%s\n' 'Usage: action-shards.sh ABS_FORGE_SERVICE ABS_QUORUM_PROBE ABS_SCRATCH [BASE_PORT]'
    printf '%s\n' 'Run on unprivileged Linux with six free loopback ports (default 19000–19005).'
}

fail() { printf 'disposable action shards: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 ]] || fail 'requires unprivileged Linux'
forge=$1 probe=$2 scratch=$3 base=${4:-19000}
for path in "$forge" "$probe"; do
    [[ $path == /* && -f $path && -x $path ]] || fail 'use absolute executable paths'
done
[[ $scratch == /* && -d $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
[[ $scratch != / ]] || fail 'refusing the filesystem root as scratch'
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65530)) ||
    fail 'base port must be in 1024..65530'
edge_ports=("$base" "$((base + 1))")
cas_ports=("$((base + 2))" "$((base + 3))")
action_ports=("$((base + 4))" "$((base + 5))")

dial() {
    timeout -k 1s 1s env -i PATH=/usr/bin:/bin LC_ALL=C \
        /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}

closed() {
    local err rc=0
    err=$(dial "$1" 2>&1) || rc=$?
    [[ $rc == 1 && $err == *'Connection refused'* ]] || fail "expected closed loopback port $1"
}

for port in "${edge_ports[@]}" "${cas_ports[@]}" "${action_ports[@]}"; do closed "$port"; done
run=$(mktemp -d -- "$scratch/forge-action-shards.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
mkdir -- "$run"/{home,tmp}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp")
layout=$run/layout
declare -A jobs ports pins seen
stage=initial

cleanup() {
    local rc=$? pid deadline killed
    trap - EXIT
    trap '' HUP INT TERM
    if [[ -n ${jobs[*]-} ]]; then
        for pid in "${jobs[@]}"; do kill -TERM "$pid" 2>/dev/null || :; done
        deadline=$((SECONDS + 20))
        for pid in "${jobs[@]}"; do
            while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
            if kill -0 "$pid" 2>/dev/null; then
                kill -KILL "$pid" 2>/dev/null || :
                rc=1
                killed=$((SECONDS + 2))
                while kill -0 "$pid" 2>/dev/null && ((SECONDS < killed)); do sleep .1; done
                if kill -0 "$pid" 2>/dev/null; then
                    printf 'Trial child %s did not exit.\n' "$pid" >&2
                    continue
                fi
            fi
            wait "$pid" || rc=1
        done
    fi
    if ((rc)); then printf 'Trial failed in %s. Evidence retained at %s\n' "$stage" "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

start() {
    local actor=$1 port=$2 pid address deadline log=$run/$stage-$1
    shift 2
    closed "$port"
    "${clean[@]}" "$@" >"$log.out" 2>"$log.err" &
    pid=$!
    jobs[$actor]=$pid
    ports[$actor]=$port
    deadline=$((SECONDS + 15))
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "$actor exited before readiness"
        if [[ -s $log.out ]] && IFS= read -r address <"$log.out"; then
            [[ $address == "127.0.0.1:$port" ]] || fail "$actor announced an unexpected listener"
            if dial "$port" 2>/dev/null && kill -0 "$pid" 2>/dev/null; then return; fi
        fi
        sleep .1
    done
    fail "$actor readiness expired"
}

stop() {
    local actor=$1 pid=${jobs[$1]} deadline=$((SECONDS + 20))
    kill -TERM "$pid" || fail "$actor exited before stop"
    while kill -0 "$pid" 2>/dev/null; do
        ((SECONDS < deadline)) || fail "$actor did not stop"
        sleep .1
    done
    unset 'jobs[$actor]'
    wait "$pid" || fail "$actor did not stop cleanly"
    closed "${ports[$actor]}"
}

prepare() {
    local actor=$1 pin
    mkdir -- "$run/$actor"
    timeout -k 2s 15s "${clean[@]}" "$forge" prepare-member "$run/$actor" \
        >"$run/$actor.pin" 2>"$run/$actor.prepare.err"
    pin=$(<"$run/$actor.pin")
    [[ $(wc -l <"$run/$actor.pin") == 1 && $pin =~ ^[0-9a-f]{64}$ && ! ${seen[$pin]+x} ]] ||
        fail 'expected four distinct prepared member pins'
    seen[$pin]=1
    pins[$actor]=$pin
}

start_cas() {
    start "cas$1" "${cas_ports[$1]}" FORGE_REQUIRE_EXISTING_STORE=1 "$forge" "$run/cas$1" "${cas_ports[$1]}"
}

start_action() {
    start "action$1" "${action_ports[$1]}" "$forge" disposable-actions "$layout" "${action_ports[$1]}" "$run/action$1"
}

start_edges() {
    local slot
    for slot in 0 1; do
        start "edge$slot" "${edge_ports[$slot]}" "$forge" disposable-edge "$layout" "${edge_ports[$slot]}"
    done
}

stop_edges() { stop edge0; stop edge1; }

point() {
    local mode=$1 port=$2 id=$3 bytes=$4 rc=0
    local command=$mode log=$run/$stage-$mode-$port-$id
    if [[ $mode == miss ]]; then command=action-miss; fi
    timeout -k 2s 30s "${clean[@]}" "$probe" "$command" "$port" "$id" 1 \
        >"$log.json" 2>"$log.err" || rc=$?
    [[ $rc == 0 && ! -s $log.err ]] &&
        grep -Eq "\"mode\":\"$command\"[,}]" "$log.json" &&
        grep -Eq "\"first\":$id[,}]" "$log.json" &&
        grep -Eq "\"port\":$port[,}]" "$log.json" ||
        fail "$command failed for record $id through $port"
    if [[ $mode == miss ]]; then
        grep -Eq '"missing_records":1[,}]' "$log.json" &&
            grep -Eq '"verified_records":0[,}]' "$log.json" &&
            grep -Eq '"verified_bytes":0[,}]' "$log.json" ||
            fail "expected ActionCache NotFound for record $id through $port"
    else
        grep -Eq '"verified_records":1[,}]' "$log.json" &&
            grep -Eq "\"verified_bytes\":$bytes[,}]" "$log.json" ||
            fail "$mode did not verify record $id through $port"
    fi
}

# Point records from quorum-probe-v1. Each row has three CAS dependencies
# on the listed owner. All four action-slot/CAS-slot combinations occur.
ids=(1 2 8 12)
actions=(0 1 1 0)
owners=(0 1 0 1)
sizes=(143641 156056 172554 184722)

check_edges() {
    local outage=$1 slot port i mode
    for slot in 0 1; do
        port=${edge_ports[$slot]}
        for i in "${!ids[@]}"; do
            mode=verify
            if [[ $outage == action && ${actions[$i]} == 0 ||
                  $outage == cas && ${owners[$i]} == 0 ]]; then
                mode=miss
            fi
            point "$mode" "$port" "${ids[$i]}" "${sizes[$i]}"
        done
    done
}

# Keep an incidental raw device observation only when this scratch filesystem
# has a readable whole-block-device counter. It is shared by the whole trial.
device=$(stat -c '%Hd:%Ld' -- "$run")
device=/sys/dev/block/$device
sample_device() {
    if [[ -r $device/stat && ! -e $device/partition ]]; then
        cat -- "$device/stat" >"$run/device-$1.stat"
    fi
}

sample_device before
sha256sum -- "$forge" "$probe" >"$run/executables.sha256"
for slot in 0 1; do prepare "cas$slot"; prepare "action$slot"; done
cas_members="${cas_ports[0]}=${pins[cas0]},${cas_ports[1]}=${pins[cas1]}"
action_members="${action_ports[0]}=${pins[action0]},${action_ports[1]}=${pins[action1]}"
timeout -k 2s 15s "${clean[@]}" "$forge" disposable-layout "$layout" "$cas_members" "$action_members" \
    >"$run/layout.out" 2>"$run/layout.err"
sha256sum -- "$layout" >"$run/layout.sha256"
for slot in 0 1; do
    timeout -k 2s 15s "${clean[@]}" "$forge" disposable-bind "$layout" "${action_ports[$slot]}" "$run/action$slot" \
        >"$run/bind-$slot.out" 2>"$run/bind-$slot.err"
done
for slot in 0 1; do start_cas "$slot"; done
for slot in 0 1; do start_action "$slot"; done
start_edges
for i in "${!ids[@]}"; do
    digest=$(printf 'forge-quorum-probe-v1 action %s' "${ids[$i]}" | sha256sum)
    ((16#${digest:2:2}${digest:0:2} % 2 == actions[i])) || fail 'unexpected action fixture placement'
    point seed "${edge_ports[${owners[$i]}]}" "${ids[$i]}" "${sizes[$i]}"
done
check_edges healthy

# Use fresh edge connections in each outage. This tests opening disconnect
# classification without attributing an in-flight truncation to a clean miss.
stop_edges
stop action0
stage=action-down
start_edges
check_edges action
for i in "${!ids[@]}"; do
    slot=${owners[$i]}
    port=${cas_ports[$slot]}
    point owner-audit "$port" "${ids[$i]}" "${sizes[$i]}"
    grep -Fq "\"owner_identity\":\"${pins[cas$slot]}\"" "$run/$stage-owner-audit-$port-${ids[$i]}.json" ||
        fail 'CAS owner audit did not use the original pin'
done
closed "${action_ports[0]}"

stop_edges
stage=cas-down
start_action 0
stop cas0
start_edges
check_edges cas
closed "${cas_ports[0]}"

stop_edges
stop cas1
stop action0
stop action1
stage=reopened
sha256sum --check --status "$run/layout.sha256" || fail 'layout changed during the trial'
for slot in 0 1; do start_cas "$slot"; start_action "$slot"; done
start_edges
check_edges healthy
stop_edges
for slot in 0 1; do stop "action$slot"; stop "cas$slot"; done
sample_device after
printf 'FORGE_DISPOSABLE_ACTION_SHARDS_PASS %s\n' "$run"
