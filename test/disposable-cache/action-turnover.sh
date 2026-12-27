#!/usr/bin/env bash
# Prove action-only turnover with unchanged CAS payloads through cold reopen.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() { printf '%s\n' 'Usage: action-turnover.sh ABS_FORGE ABS_BAZEL EMPTY_SCRATCH [BASE_PORT]'; }
fail() { printf 'disposable action turnover: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 && -r /proc/self/stat ]] ||
    fail 'requires unprivileged Linux with procfs'
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/fixture.sh"

forge=$1 bazel=$2 scratch=$3 base=${4:-19000}
for bin in "$forge" "$bazel"; do
    [[ $bin == /* && -f $bin && -x $bin ]] || fail 'use absolute executable paths'
done
[[ $scratch == /* && -d $scratch && ! -L $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
contents=$(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit) || fail 'cannot inspect scratch'
[[ $scratch != / && -z $contents ]] || fail 'scratch must be empty'
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65530)) ||
    fail 'base port must be in 1024..65530'
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 1048576)) || fail 'scratch needs 1 GiB free'
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected a standalone Linux Bazel binary'

declare -A ports=([edge0]=$base [edge1]=$((base+1)) [ac0]=$((base+2))
    [ac1]=$((base+3)) [cas0]=$((base+4)) [cas1]=$((base+5)))
actors=(edge0 edge1 ac0 ac1 cas0 cas1)
dial() {
    timeout -k 1s 1s env -i PATH=/usr/bin:/bin LC_ALL=C \
        /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}
closed() {
    local error rc=0
    error=$(dial "$1" 2>&1) || rc=$?
    [[ $rc == 1 && $error == *'Connection refused'* ]]
}
for port in "${ports[@]}"; do closed "$port" || fail "expected closed loopback port $port"; done

run=$(mktemp -d -- "$scratch/forge-action-turnover.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
mkdir -- "$run"/{home,tmp,workspace}
layout=$run/layout
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp" TOKIO_WORKER_THREADS=2)
declare -A jobs=() born=() pins=() seen=() seen_actions=()
phase=initial launching=0 interrupted=0
identity() {
    local stat
    local -a fields
    { IFS= read -r stat <"/proc/$1/stat"; } 2>/dev/null || return 1
    read -r -a fields <<<"${stat##*) }"
    [[ ${fields[1]-} == "$$" && ${fields[0]-} != [ZXx] && ${fields[19]-} =~ ^[0-9]+$ ]] ||
        return 1
    printf '%s\n' "${fields[19]}"
}
owned() { [[ ${born[$1]-} && $(identity "${jobs[$1]}") == "${born[$1]}" ]]; }
stop() {
    local actor=$1 pid=${jobs[$1]-} deadline=$((SECONDS + 15)) rc=0
    [[ $pid ]] || return 0
    if owned "$actor"; then kill -TERM "$pid" || rc=1; else rc=1; fi
    while owned "$actor" && ((SECONDS < deadline)); do sleep .1; done
    if owned "$actor"; then
        kill -KILL "$pid" || :
        rc=1
        deadline=$((SECONDS + 2))
        while owned "$actor" && ((SECONDS < deadline)); do sleep .1; done
        owned "$actor" && return 1
    fi
    # A live unidentified PID is not a safe target or a bounded wait.
    if kill -0 "$pid" 2>/dev/null && [[ $(identity "$pid") != "${born[$actor]-}" ]]; then return 1; fi
    wait "$pid" || rc=1
    unset 'jobs[$actor]' 'born[$actor]'
    closed "${ports[$actor]}" || rc=1
    return "$rc"
}
cleanup() {
    local rc=$? actor
    trap - EXIT
    trap '' HUP INT TERM
    for actor in "${actors[@]}"; do stop "$actor" || rc=1; done
    if ((rc)); then printf 'Trial failed in %s. Evidence retained at %s\n' "$phase" "$run" >&2; fi
    exit "$rc"
}
on_signal() { if ((launching)); then interrupted=$1; else exit "$1"; fi; }
trap cleanup EXIT
trap 'on_signal 129' HUP
trap 'on_signal 130' INT
trap 'on_signal 143' TERM

start() {
    local actor=$1 port=${ports[$1]} log=$run/$phase-$1 address deadline=$((SECONDS + 15))
    shift
    closed "$port" || fail "expected closed loopback port $port"
    launching=1
    "${clean[@]}" "$@" >"$log.stdout" 2>"$log.stderr" &
    jobs[$actor]=$!
    born[$actor]=$(identity "${jobs[$actor]}") || fail "$actor exited during launch"
    launching=0
    if ((interrupted)); then exit "$interrupted"; fi
    while ((SECONDS < deadline)); do
        owned "$actor" || fail "$actor exited before readiness"
        if [[ -s $log.stdout ]] && IFS= read -r address <"$log.stdout"; then
            [[ $address == "127.0.0.1:$port" ]] || fail "$actor announced an unexpected listener"
            if dial "$port" 2>/dev/null && owned "$actor"; then return; fi
        fi
        sleep .1
    done
    fail "$actor readiness expired"
}
operator() {
    local tag=$1
    shift
    timeout -k 2s 15s "${clean[@]}" "$forge" "$@" >"$run/$tag.out" 2>"$run/$tag.err" ||
        fail "$tag failed"
    [[ ! -s $run/$tag.err ]] || fail "$tag emitted diagnostics"
}
stack() {
    local slot actor
    for slot in 0 1; do
        actor=cas$slot
        start "$actor" FORGE_REQUIRE_EXISTING_STORE=1 "$forge" "$run/$actor" "${ports[$actor]}"
        actor=ac$slot
        start "$actor" "$forge" disposable-actions "$layout" "${ports[$actor]}" "$run/$actor" \
            --turnover 1 1048576
    done
    for slot in 0 1; do start "edge$slot" "$forge" disposable-edge "$layout" "${ports[edge$slot]}"; done
}

# Bazel 7.6.1's single spawn record names the top-level REAPI action digest.
# Ignore file digests. Require canonical contents and exactly one such row.
action_digest() {
    awk '
        /^  "digest": \{$/ {
            count++
            if ((getline hash) != 1 || (getline size) != 1 || (getline kind) != 1 || (getline end) != 1) exit 1
            if (hash !~ /^    "hash": "[0-9a-f]+",$/ || size !~ /^    "sizeBytes": "[1-9][0-9]*",$/ ||
                kind != "    \"hashFunctionName\": \"SHA256\"" || end !~ /^  \},?$/) exit 1
            split(hash, h, "\""); split(size, s, "\"")
            if (length(h[4]) != 64) exit 1
            key = h[4] "/" s[4]
        }
        END { if (count != 1 || !key) exit 1; print key }
    ' "$1"
}
hashes=(
    b2d4572e1892147427a157ef84f5c4f06cdbd8f08dff80cc2d3f29e9cb931b68
    9b08a0fbe4d513a015230a94f77f483aee4b5da34d283ea061efd0d690f2883c
    47d264f7e74f340f4802d06166cbffd2249458e6203c6e50d1e945b3546facf8
)
build() {
    local tag=$1 i=$2 edge=$3 uploads=$4 hit=$5 base_dir=$run/base-$1 out rc=0
    printf 'forge turnover v1 revision %s\n' "$((i + 1))" >input.txt
    [[ ! -e $base_dir && ! -L $base_dir ]] || fail "$tag would reuse an output base"
    (ulimit -f 262144; exec timeout -k 5s 90s "${clean[@]}" "$bazel" --batch --ignore_all_rc_files \
        --host_jvm_args=-Xmx512m --output_user_root="$run/bazel" --output_base="$base_dir" \
        build //:artifact --noenable_bzlmod --repository_disable_download --jobs=2 \
        --color=no --curses=no --noshow_progress --spawn_strategy=local \
        --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
        --remote_cache="grpc://127.0.0.1:${ports[edge$edge]}" --remote_accept_cached \
        --noremote_local_fallback --remote_retries=0 "$uploads" --noexperimental_remote_cache_async \
        --noremote_cache_compression --remote_download_outputs=all \
        --execution_log_json_file="$run/$tag.json") >"$run/$tag.log" 2>&1 || fail "$tag Bazel failed"
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' "$run/$tag.log" || rc=$?
    [[ $rc == 1 ]] || fail "$tag reported a cache or build error"
    out=$(realpath -e -- bazel-bin) || fail "$tag has no Bazel output"
    [[ $out == "$base_dir/"* ]] && check_bytes "$out/artifact.bin" 29 "${hashes[i]}" ||
        fail "$tag produced wrong output"
    printf '%s 29 artifact.bin\n' "${hashes[i]}" >"$run/$tag.output"
    operator "$tag-explain" explain "$run/seed-$i.json" "$run/$tag.json"
    grep -Fxq 'Records before/after: 1/1 | unkeyed: 0/0 | explicitly noncacheable: 0/0' "$run/$tag-explain.out" &&
        grep -Fxq 'Keys matched: 1 | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0' "$run/$tag-explain.out" &&
        grep -Fxq "After outcomes | remote hits: $hit | disk hits: 0 | local executions: $((1-hit)) | remote executions: 0 | unknown outcomes: 0" "$run/$tag-explain.out" ||
        fail "$tag action identity or outcome differed"
    key=$(action_digest "$run/$tag.json") || fail "$tag missing exact action digest"
    printf '%s\t%s\t%s\t%s\n' "$tag" "$edge" "$key" "$hit" >>"$run/builds.tsv"
}

cd -- "$run/workspace"
timeout -k 2s 15s "${clean[@]}" "$bazel" --version >"$run/bazel-version" 2>&1
grep -Fxq 'bazel 7.6.1' "$run/bazel-version" || fail 'expected Bazel 7.6.1'
sha256sum -- "$forge" "$bazel" >"$run/executables.sha256"
: >WORKSPACE
cat >BUILD.bazel <<'BUILD'
genrule(name = "artifact", srcs = ["input.txt"], outs = ["artifact.bin"], cmd = "cp $< $@")
BUILD
for actor in cas0 cas1 ac0 ac1; do
    mkdir -- "$run/$actor"
    operator "pin-$actor" prepare-member "$run/$actor"
    pin=$(<"$run/pin-$actor.out")
    [[ $(wc -c <"$run/pin-$actor.out") == 65 && $pin =~ ^[0-9a-f]{64}$ &&
       $pin =~ [1-9a-f] && ! ${seen[$pin]+x} ]] || fail "invalid or repeated pin for $actor"
    seen[$pin]=1 pins[$actor]=$pin
done
member() { printf '%s=%s' "${ports[$1]}" "${pins[$1]}"; }
operator layout disposable-layout "$layout" "$(member cas0),$(member cas1)" "$(member ac0),$(member ac1)"
for actor in ac0 ac1; do operator "bind-$actor" disposable-bind "$layout" "${ports[$actor]}" "$run/$actor"; done
sha256sum -- "$layout" >"$run/layout.sha256"
segments=("$run"/cas{0,1}/payload.v1.seg)
stack
keys=() placements=() newest=(-1 -1)
for i in 0 1 2; do
    build "seed-$i" "$i" "$((i % 2))" --remote_upload_local_results 0
    [[ ! ${seen_actions[$key]+x} ]] || fail 'edit did not create a distinct action digest'
    seen_actions[$key]=1 keys[i]=$key
    placements[i]=$((16#${key:0:2} % 2))
    newest[${placements[i]}]=$i
    sha256sum -- "${segments[@]}" >"$run/segments.sha256"
    build "warm-$i" "$i" "$((1 - i % 2))" --noremote_upload_local_results 1
    [[ $key == "${keys[i]}" ]] || fail 'warm action digest changed'
    sha256sum -c --status "$run/segments.sha256" || fail 'warm read changed a CAS segment'
done
for file in "${segments[@]}"; do [[ -s $file ]] || fail 'expected payload on both CAS owners'; done
for phase in turnover reopen; do
    lane=0
    if [[ $phase == reopen ]]; then
        for actor in "${actors[@]}"; do stop "$actor" || fail "$actor did not stop cleanly"; done
        stack
        lane=1
    fi
    for i in 0 1 2; do
        hit=0
        if ((newest[placements[i]] == i)); then hit=1; fi
        build "$phase-$i" "$i" "$((i % 2 ^ lane))" --noremote_upload_local_results "$hit"
        [[ $key == "${keys[i]}" ]] || fail "$phase changed the action digest"
    done
    sha256sum -c --status "$run/segments.sha256" || fail "$phase changed a CAS segment"
done
for actor in "${actors[@]}"; do stop "$actor" || fail "$actor did not stop cleanly"; done
sha256sum -c --status "$run/segments.sha256" "$run/layout.sha256" "$run/executables.sha256" ||
    fail 'final evidence identity changed'
printf 'FORGE_DISPOSABLE_ACTION_TURNOVER_PASS %s\n' "$run"
