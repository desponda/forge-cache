#!/usr/bin/env bash
# Trusted local Linux trial with six free loopback ports and Bazel 7.6.1.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() { printf '%s\n' 'Usage: bash live-growth.sh ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]'; }
fail() { printf 'disposable live growth: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 && -r /proc/self/stat ]] ||
    fail 'requires unprivileged Linux with procfs'

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/fixture.sh"
forge=$1 bazel=$2 scratch=$3 base=${4:-19000}
for path in "$forge" "$bazel"; do
    [[ $path == /* && -f $path && -x $path ]] || fail "expected an absolute executable path: $path"
done
[[ $scratch == /* && -d $scratch && ! -L $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
contents=$(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit) || fail 'cannot list scratch'
[[ $scratch != / && -z $contents ]] || fail 'scratch must be empty'
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65530)) ||
    fail 'base port must be in 1024..65530'
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 1048576)) || fail 'scratch needs 1 GiB free'
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected a standalone Linux Bazel binary'

declare -A ports=(
    [edge0]=$base [edge1]=$((base + 1)) [cas0]=$((base + 2)) [cas1]=$((base + 3))
    [ac0]=$((base + 4)) [ac1]=$((base + 5))
)
declare -A jobs pins seen identities
dial() {
    timeout -k 1s 1s env -i PATH=/usr/bin:/bin LC_ALL=C \
        /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}
closed() {
    local err rc=0
    err=$(dial "$1" 2>&1) || rc=$?
    [[ $rc == 1 && $err == *'Connection refused'* ]] || fail "expected closed loopback port $1"
}
for port in "${ports[@]}"; do closed "$port"; done

run=$(mktemp -d -- "$scratch/forge-disposable-growth.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
workspace=$run/workspace layout=$run/layout state=$run/growth phase=setup
mkdir -- "$run"/{home,tmp,workspace}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp")

cleanup() {
    local rc=$? pid limit killed
    trap - EXIT
    trap '' HUP INT TERM
    for pid in "${jobs[@]}"; do kill -TERM "$pid" 2>/dev/null || :; done
    limit=$((SECONDS + 20))
    for pid in "${jobs[@]}"; do
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < limit)); do sleep .1; done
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
    if ((rc)); then printf 'Trial failed in %s. Evidence retained at %s\n' "$phase" "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

identity() {
    local info pid=$1
    local -a fields
    IFS= read -r info <"/proc/$pid/stat" || return 1
    read -r -a fields <<<"${info##*) }"
    [[ ${fields[0]} != Z && ${fields[19]} =~ ^[0-9]+$ ]] || return 1
    printf '%s:%s\n' "$pid" "${fields[19]}"
}
start() {
    local actor=$1 port=${ports[$1]} address deadline
    shift
    closed "$port"
    "${clean[@]}" "$@" >"$run/$actor.out" 2>"$run/$actor.err" &
    jobs[$actor]=$!
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        kill -0 "${jobs[$actor]}" 2>/dev/null || fail "$actor exited before readiness"
        if [[ -s $run/$actor.out ]] && IFS= read -r address <"$run/$actor.out"; then
            [[ $address == "127.0.0.1:$port" ]] || fail "$actor announced an unexpected listener"
            if dial "$port" 2>/dev/null && identities[$actor]=$(identity "${jobs[$actor]}"); then
                return
            fi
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
same_processes() {
    local actor now
    for actor; do
        now=$(identity "${jobs[$actor]}") && [[ $now == "${identities[$actor]}" ]] &&
            dial "${ports[$actor]}" 2>/dev/null || fail "$actor did not remain live"
        printf '%s\t%s\n' "$actor" "$now"
    done
}
operator() {
    local label=$1
    shift
    timeout -k 2s 20s "${clean[@]}" "$forge" "$@" >"$run/$label.out" 2>"$run/$label.err" ||
        fail "$label command failed"
    [[ ! -s $run/$label.err ]] || fail "$label command emitted diagnostics"
}
prepare() {
    local actor=$1 pin
    mkdir -- "$run/$actor"
    operator "prepare-$actor" prepare-member "$run/$actor"
    pin=$(<"$run/prepare-$actor.out")
    [[ $(wc -l <"$run/prepare-$actor.out") == 1 && $pin =~ ^[0-9a-f]{64}$ &&
        $pin != 0000000000000000000000000000000000000000000000000000000000000000 && ! ${seen[$pin]+x} ]] ||
        fail 'expected a fresh distinct member pin'
    seen[$pin]=1
    pins[$actor]=$pin
    printf '%s\t%s\t%s\n' "$actor" "${ports[$actor]}" "$pin" >>"$run/members.tsv"
}
start_cas() {
    start "$1" FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 "$forge" "$run/$1" "${ports[$1]}"
}
digest() {
    local hash
    hash=$(sha256sum <"$1") || return 1
    printf '%s\n' "${hash%% *}"
}
placement() {
    local label=$1 expected=$2 stage=$3 owners=$4 moved=$5 got
    [[ $(wc -l <"$run/$label.out") == 1 ]] || fail "$label expected one placement report"
    got=$(<"$run/$label.out")
    [[ $got == \{*\} ]] || fail "$label invalid placement report"
    got=${got#\{} got=${got%\}}
    cmp -s <(printf '%s\n' "$got" | tr ',' '\n' | sort) <(
        printf '%s\n' "\"base_sha256\":\"$base_sha\"" "\"moved_buckets\":$moved" '"original_owners":1' \
            "\"phase\":\"$expected\"" "\"stage_sha256\":$stage" "\"target_owners\":$owners" '"total_buckets":65536' | sort
    ) || fail "$label placement evidence differs"
}
active_capacity() {
    local label=$1 expectation=$2
    local -a counts
    operator "$label" disposable-live-capacity "$layout" "$state" --require-writable
    grep -Fq '"schema":"forge-disposable-capacity-v1"' "$run/$label.out" &&
        grep -Fq '"complete":true' "$run/$label.out" &&
        grep -Fq '"observed_owners":2' "$run/$label.out" || fail "$label missing pinned CAS samples"
    mapfile -t counts < <(grep -oE '"objects":\{[^}]+\}' "$run/$label.out" |
        sed -nE 's/.*"used":"([0-9]+)".*/\1/p')
    [[ ${#counts[@]} == 2 && ${counts[0]} =~ ^[1-9][0-9]*$ && ${counts[1]} =~ ^[0-9]+$ ]] ||
        fail "$label missing per-owner object counts"
    if [[ $expectation == empty ]]; then
        [[ ${counts[1]} == 0 ]] || fail 'the added owner received data during a read-only phase'
    else
        ((counts[1] >= 2)) || fail 'the added owner did not receive both edited outputs'
    fi
}

# Golden destinations for the 1 -> 2 equal-weight append. Sorting all
# 65,536 ranks independently gives first moved rank 0x7fd2c84c65248085.
# The first column here is the final slot, rather than the fixture's
# original modulo-four slot. The cold build writes every output to cas0.
outputs() {
    local name size sha slot
    while read -r _ size sha name; do
        case $name in
            affected-a|healthy-b) slot=1 ;;
            *) slot=0 ;;
        esac
        if [[ $1 == edited ]]; then
            case $name in
                affected-a) slot=1 size=36 sha=1d1626f4b211b60f703da9cf5f3c80460bdcfd0d79f8d6a0ebbe0a407eaa32f3 ;;
                affected-b) slot=1 size=36 sha=c54d7c9af1db51df485630c69b13a988a89317cbdb7652b48a9856890aeac75e ;;
            esac
        fi
        printf '%s %s %s %s\n' "$slot" "$size" "$sha" "$name"
    done < <(expected_outputs)
}
build() {
    local label=$1 edge=$2 upload=$3 hits=$4 locals=$5 reference=$6 changed=$7 data=$8 selection=$9
    local out output_base=$run/base-$1 slot size sha name grep_status=0 records=2 before_only=0
    local -a targets=(//:affected //:healthy)
    if [[ $selection == affected ]]; then
        targets=(//:affected)
        records=1 before_only=1
    fi
    phase=$label
    [[ ! -e $output_base && ! -L $output_base ]] || fail "$label would reuse its output base"
    (
        cd -- "$workspace"
        timeout -k 5s 120s "${clean[@]}" "$bazel" --batch --ignore_all_rc_files \
            --host_jvm_args=-Xmx512m --output_user_root="$run/bazel" --output_base="$output_base" \
            build "${targets[@]}" --noenable_bzlmod --repository_disable_download \
            --jobs=2 --color=no --curses=no --noshow_progress --spawn_strategy=local \
            --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
            --remote_cache="grpc://127.0.0.1:${ports[$edge]}" --remote_accept_cached \
            --noremote_local_fallback --remote_retries=0 "$upload" --noexperimental_remote_cache_async \
            --noremote_cache_compression --remote_download_outputs=all \
            --execution_log_json_file="$run/$label.json"
    ) >"$run/$label.log" 2>&1 || fail "$label Bazel build failed"
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' "$run/$label.log" || grep_status=$?
    [[ $grep_status == 1 ]] || fail "$label reported a cache/build error"
    out=$(realpath -e -- "$workspace/bazel-bin") || fail "$label has no Bazel output"
    [[ $out == "$output_base/"* ]] || fail "$label outputs escaped the fresh base"
    while read -r slot size sha name; do
        [[ $selection == both || $name == affected-* ]] || continue
        check_bytes "$out/$name.bin" "$size" "$sha" || fail "$label materialized wrong bytes for $name"
        printf '%s\t%s\t%s\t%s.bin\n' "$slot" "$size" "$sha" "$name"
    done < <(outputs "$data") >"$run/$label.outputs.tsv"
    operator "$label-explain" explain "$run/$reference.json" "$run/$label.json"
    local explanation=$run/$label-explain.out
    grep -Fxq "Records before/after: 2/$records | unkeyed: 0/0 | explicitly noncacheable: 0/0" "$explanation" &&
        grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $locals | remote executions: 0 | unknown outcomes: 0" "$explanation" &&
        grep -Fxq "Keys matched: $records | changed: $changed | incomplete evidence: 0 | ambiguous: 0 | before only: $before_only | after only: 0" "$explanation" ||
        fail "$label action outcomes or identities differed"
    printf '%s on %s verified with %d remote hits and %d local executions\n' "$label" "$edge" "$hits" "$locals"
}

timeout -k 2s 15s "${clean[@]}" "$bazel" --version >"$run/bazel-version" 2>&1
grep -Fxq 'bazel 7.6.1' "$run/bazel-version" || fail 'expected Bazel 7.6.1'
cp -- "$here/BUILD.bazel" "$workspace/BUILD.bazel"
write_fixture "$workspace"
check_fixture "$workspace" || fail 'fixture contents or digests differ'
for actor in cas0 ac0 ac1; do prepare "$actor"; done
ac_members="${ports[ac0]}=${pins[ac0]},${ports[ac1]}=${pins[ac1]}"
operator layout disposable-layout "$layout" "${ports[cas0]}=${pins[cas0]}" "$ac_members"
base_sha=$(digest "$layout")
for actor in ac0 ac1; do
    operator "bind-$actor" disposable-bind "$layout" "${ports[$actor]}" "$run/$actor"
    # Startup checks the prepared pin and exact layout binding before readiness.
    start "$actor" "$forge" disposable-actions "$layout" "${ports[$actor]}" "$run/$actor"
done
start_cas cas0
operator init disposable-live-init "$layout" "$state"
operator base-status disposable-live-status "$layout" "$state"
placement base-status base null 1 0
for edge in edge0 edge1; do
    start "$edge" "$forge" disposable-live-edge "$layout" "$state" "${ports[$edge]}"
done

build seed edge0 --remote_upload_local_results 0 2 seed 0 original both
build base-warm edge1 --noremote_upload_local_results 2 0 seed 0 original both
phase=prepare
prepare cas1
start_cas cas1
addition="${ports[cas1]}=${pins[cas1]}"
# Compute the stage ID from the requested layout and pin independently of
# the CLI report. The digest covers the complete checksummed plan.
stage_body=$run/stage-body
printf 'forge-disposable-live-stage-v1\nbase %s\nadd %s\n' "$base_sha" "$addition" >"$stage_body"
{ cat "$stage_body"; printf 'sha256 %s\n' "$(digest "$stage_body")"; } >"$run/expected.stage"
stage_sha=$(digest "$run/expected.stage")
operator prepared disposable-live-prepare "$layout" "$state" "$addition"
placement prepared prepared "\"$stage_sha\"" 2 32768
build prepared-warm edge0 --noremote_upload_local_results 2 0 seed 0 original both

phase=activate
same_processes edge0 edge1 cas0 cas1 ac0 ac1 >"$run/before-activate.pids"
operator active disposable-live-activate "$layout" "$state" "$stage_sha"
placement active active "\"$stage_sha\"" 2 32768
operator active-status disposable-live-status "$layout" "$state"
cmp -s -- "$run/active.out" "$run/active-status.out" || fail 'activation and status disagree'
active_capacity active-before-read empty
# affected-a and healthy-b now select cas1 first. It is empty, so the
# successful read-only build proves fallback to their original owner.
build active-old-warm edge1 --noremote_upload_local_results 2 0 seed 0 original both
active_capacity active-after-read empty
cmp -s -- "$run/seed.outputs.tsv" "$run/active-old-warm.outputs.tsv" || fail 'old outputs changed'

printf '%s\n' 'forge disposable live growth edit 2' >"$workspace/affected-a.txt"
printf '%s\n' 'forge disposable live growth edit 3' >"$workspace/affected-b.txt"
build edit-upload edge0 --remote_upload_local_results 1 1 seed 1 edited both
build edit-warm edge1 --noremote_upload_local_results 2 0 edit-upload 0 edited both
active_capacity active-after-edit populated
same_processes edge0 edge1 cas0 cas1 ac0 ac1 >"$run/after-edit.pids"
cmp -s -- "$run/before-activate.pids" "$run/after-edit.pids" || fail 'a process changed during growth'

# With cas0 stopped, both edited outputs must come from cas1. Both edges
# and both action stores remain on their original processes.
phase=target-only
stop cas0
build target-only edge1 --noremote_upload_local_results 1 0 edit-upload 0 edited affected
same_processes edge0 edge1 cas1 ac0 ac1 >"$run/target-only.pids"
[[ $(digest "$layout") == "$base_sha" ]] || fail 'the original layout file changed'
phase=cleanup
for actor in edge0 edge1 ac0 ac1 cas1; do stop "$actor"; done
printf 'FORGE_DISPOSABLE_LIVE_GROWTH_PASS %s\n' "$run"
