#!/usr/bin/env bash
# Isolated healthy-owner A/B using the prebuilt router-hot example.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin

usage() {
    printf '%s\n' 'Usage: hot-reads.sh ABS_FORGE_SERVICE ABS_ROUTER_HOT ABS_SCRATCH router|edge [BASE_PORT]'
    printf '%s\n' 'Run on unprivileged Linux with ten free loopback ports (default 19000–19009).'
}

fail() { printf 'disposable hot reads: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 4 && $# != 5 ]]; then usage >&2; exit 2; fi
(( BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4) )) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 ]] || fail 'requires unprivileged Linux'
forge=$1 driver=$2 scratch=$3 role=$4 base=${5:-19000}
[[ $role == router || $role == edge ]] || fail 'choose router or edge'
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

cleanup() {
    local rc=$? pid deadline
    trap - EXIT
    trap '' INT TERM HUP
    if [[ -n ${jobs[*]-} ]]; then
        for pid in "${jobs[@]}"; do kill -TERM "$pid" 2>/dev/null || :; done
        deadline=$((SECONDS + 12))
        for pid in "${jobs[@]}"; do
            while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
        done
        for pid in "${jobs[@]}"; do
            if kill -0 "$pid" 2>/dev/null; then
                kill -KILL "$pid" 2>/dev/null || :
                rc=1
            fi
        done
        deadline=$((SECONDS + 2))
        for pid in "${jobs[@]}"; do
            while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
            if kill -0 "$pid" 2>/dev/null; then
                printf 'Trial child %s did not exit.\n' "$pid" >&2
                rc=1
            else
                wait "$pid" || rc=1
            fi
        done
    fi
    if ((rc)); then printf 'Trial failed. Evidence retained at %s\n' "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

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
    "${clean[@]}" "$@" >"$log.out" 2>"$log.err" &
    pid=$!
    jobs[$actor]=$pid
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
    start "$arm-front" "127.0.0.1:$front_port" "${ram[@]}" "$forge" disposable-edge "$dir/layout" "$front_port"
}

sample() {
    local key=$1 port=$2 raw_bytes
    # Plain HTTP metrics on loopback. Cap the capture before parsing and
    # require a complete response and exactly one sample for each counter.
    timeout -k 1s 3s /bin/bash -c '
        set -e
        exec 3<>/dev/tcp/127.0.0.1/"$1"
        printf "GET /metrics HTTP/1.0\r\nHost: 127.0.0.1:%s\r\nConnection: close\r\n\r\n" "$1" >&3
        head -c 17409 <&3
    ' bash "$port" >"$run/$key.http"
    raw_bytes=$(wc -c <"$run/$key.http")
    ((raw_bytes < 17409)) || fail 'owner metrics response exceeded capture bound'
    awk -v raw_bytes="$raw_bytes" '
        { total += length($0) + 1 }
        NR == 1 && $0 !~ /^HTTP\/1\.[01] 200 / { exit 1 }
        !body && tolower($1) == "content-length:" {
            sub(/\r$/, "", $2)
            if ($2 !~ /^(0|[1-9][0-9]*)$/ || ++header != 1) exit 1
            length_expected = $2
        }
        !body && $0 == "\r" { body = 1; next }
        body {
            bytes += length($0) + 1
            if ($1 == "forge_cache_bytestream_reads_total{role=\"origin\"}" ||
                $1 ~ /^forge_cache_batch_read_blobs_calls_total\{outcome="(ok|error)"\}$/) {
                if (NF != 2 || $2 !~ /^(0|[1-9][0-9]*)$/ || length($2) > 9 || ++seen[$1] != 1) exit 1
                value[$1] = $2
            }
        }
        END {
            if (!body || header != 1 || bytes != length_expected || total != raw_bytes ||
                !seen["forge_cache_bytestream_reads_total{role=\"origin\"}"] ||
                !seen["forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"}"] ||
                !seen["forge_cache_batch_read_blobs_calls_total{outcome=\"error\"}"]) exit 1
            print value["forge_cache_bytestream_reads_total{role=\"origin\"}"],
                  value["forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"}"],
                  value["forge_cache_batch_read_blobs_calls_total{outcome=\"error\"}"]
        }
    ' "$run/$key.http" >"$run/$key.counts"
}

start_arm off 0
start_arm on 1
sample off-before "$((base + 2))"
sample on-before "$((base + 3))"

# Two pairs reverse cell order. The client checks exact full, range and
# batch bytes and reports refusals separately from verified goodput.
timeout -k 2s 240s "${clean[@]}" "$driver" "$((base + 4))" "$((base + 5))" 2 \
    >"$run/cells.jsonl" 2>"$run/client.err" &
jobs[driver]=$!
rc=0
wait "${jobs[driver]}" || rc=$?
unset 'jobs[driver]'
sample off-after "$((base + 2))"
sample on-after "$((base + 3))"
((rc == 0)) || fail "router-hot exited $rc"

awk '
    BEGIN {
        bytes_per_call["\"bytestream_full\""] = 131072
        bytes_per_call["\"bytestream_range\""] = 4096
        bytes_per_call["\"cas_batch\""] = 524288
    }
    function field(name,    suffix) {
        if (!match($0, "\"" name "\":[^,}]+")) exit 1
        suffix = substr($0, RSTART + length(name) + 3, RLENGTH - length(name) - 3)
        return suffix
    }
    NR == 1 {
        if (field("workload") != "\"forge-router-hot-v1\"" || field("pairs") != 2 ||
            field("keys") != 8 || field("object_bytes") != 131072) exit 1
        next
    }
    {
        pair = field("pair"); role = field("ram"); sub(/^"/, "", role); sub(/"$/, "", role)
        scenario = field("scenario"); clients = field("clients")
        calls = field("calls"); verified = field("verified_calls"); failed = field("failed_calls")
        logical = field("verified_bytes")
        key = pair SUBSEP role SUBSEP scenario SUBSEP clients
        if (field("workload") != "\"forge-router-hot-v1\"" || field("valid_measurement") != "true" ||
            pair !~ /^[12]$/ || role !~ /^(off|on)$/ || clients !~ /^(4|16)$/ ||
            field("integrity_failures") != 0 || failed != field("capacity_refusals") ||
            calls != 128 * clients || verified < 1 || verified + failed != calls || ++seen[key] != 1) exit 1
        if (!(scenario in bytes_per_call) || logical != bytes_per_call[scenario] * verified) exit 1
        totals[role] += logical
        refused[role] += failed
    }
    END {
        if (NR != 25 || !totals["off"] || !totals["on"]) exit 1
        printf "arm\tverified_bytes\tcapacity_refusals\n"
        printf "off\t%.0f\t%.0f\n", totals["off"], refused["off"]
        printf "on\t%.0f\t%.0f\n", totals["on"], refused["on"]
    }
' "$run/cells.jsonl" >"$run/verified.tsv" || fail 'incomplete or inconsistent router-hot cells'

# Owner totals span seed, per-cell warmups and measured calls together.
printf 'arm\tbytestream_origin\tbatch_ok\tbatch_error\n' >"$run/origin.tsv"
for arm in off on; do
    read -r initial_origin initial_ok initial_error <"$run/$arm-before.counts"
    read -r final_origin final_ok final_error <"$run/$arm-after.counts"
    ((final_origin >= initial_origin && final_ok >= initial_ok && final_error >= initial_error)) ||
        fail "$arm owner counters reset"
    if [[ $arm == off ]]; then
        ((final_origin > initial_origin && final_ok > initial_ok)) ||
            fail 'RAM-off owner counters did not witness both read paths'
    fi
    printf '%s\t%s\t%s\t%s\n' "$arm" "$((final_origin - initial_origin))" \
        "$((final_ok - initial_ok))" "$((final_error - initial_error))" >>"$run/origin.tsv"
done
cat "$run/verified.tsv" "$run/origin.tsv"
printf 'Per-cell timings and outcomes %s\n' "$run/cells.jsonl"
