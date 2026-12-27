#!/usr/bin/env bash
# Trusted Linux loopback trial with standalone Bazel 7.6.1.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() { printf '%s\n' 'Usage: bash cas-turnover.sh ABS_FORGE ABS_BAZEL EXISTING_EMPTY_SCRATCH [BASE_PORT]'; }
fail() { printf 'disposable CAS turnover: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 && -r /proc/self/stat ]] ||
    fail 'requires unprivileged Linux with procfs'

forge=$1 bazel=$2 scratch=$3 base=${4:-19000}
for executable in "$forge" "$bazel"; do
    [[ $executable == /* && -f $executable && -x $executable ]] ||
        fail "expected an absolute executable path: $executable"
done
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected a standalone Linux Bazel binary'
[[ $scratch == /* && -d $scratch && ! -L $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an existing owned writable absolute directory'
scratch=$(realpath -e -- "$scratch") || fail 'cannot resolve scratch'
contents=$(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit) || fail 'cannot list scratch'
[[ $scratch != / && -z $contents ]] || fail 'scratch must be empty'
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 1048576)) || fail 'scratch needs 1 GiB free'
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65532)) ||
    fail 'base port must be in 1024..65532'

declare -A ports=([edge]=$base [cas]=$((base + 1)) [ac0]=$((base + 2)) [ac1]=$((base + 3)))
declare -A jobs pins seen
actors=(edge ac0 ac1 cas)

dial() {
    timeout -k 1s 1s env -i PATH=/usr/bin:/bin LC_ALL=C /bin/bash \
        -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}
closed() {
    local error rc=0
    error=$(dial "$1" 2>&1) || rc=$?
    [[ $rc == 1 && $error == *'Connection refused'* ]] || fail "expected closed loopback port $1"
}
for actor in "${actors[@]}"; do closed "${ports[$actor]}"; done

run=$(mktemp -d -- "$scratch/forge-cas-turnover.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
workspace=$run/workspace layout=$run/layout phase=setup
mkdir -- "$run"/{home,tmp,workspace}
clean=(env -i LC_ALL=C PATH=/usr/bin:/bin HOME="$run/home" TMPDIR="$run/tmp")

child_live() {
    local pid=$1 stat state parent rest
    { IFS= read -r stat <"/proc/$pid/stat"; } 2>/dev/null || return 1
    read -r state parent rest <<<"${stat##*) }"
    [[ $state != Z && $parent == "$$" ]]
}
cleanup() {
    local rc=$? actor pid deadline
    trap - EXIT
    trap '' HUP INT TERM
    for actor in "${actors[@]}"; do
        pid=${jobs[$actor]-}
        if [[ $pid ]] && child_live "$pid"; then kill -TERM "$pid" 2>/dev/null || :; fi
    done
    deadline=$((SECONDS + 20))
    for actor in "${actors[@]}"; do
        pid=${jobs[$actor]-}
        [[ $pid ]] || continue
        while child_live "$pid" && ((SECONDS < deadline)); do sleep .1; done
        if child_live "$pid"; then
            kill -KILL "$pid" 2>/dev/null || :
            printf 'Forced stop of %s (PID %s).\n' "$actor" "$pid" >&2
            rc=1
            local reap_by=$((SECONDS + 2))
            while child_live "$pid" && ((SECONDS < reap_by)); do sleep .1; done
            if child_live "$pid"; then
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
trap 'exit 143' HUP TERM

start() {
    local actor=$1 port=${ports[$1]} log=$run/$phase-$1 deadline address pid
    shift
    closed "$port"
    (ulimit -f 262144; exec "${clean[@]}" "$forge" "$@") >"$log.out" 2>"$log.err" &
    pid=$!
    jobs[$actor]=$pid
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        child_live "$pid" || fail "$actor exited before readiness"
        if [[ -s $log.out ]] && IFS= read -r address <"$log.out"; then
            [[ $address == "127.0.0.1:$port" ]] || fail "$actor announced an unexpected listener"
            if dial "$port" 2>/dev/null && child_live "$pid"; then return; fi
        fi
        sleep .1
    done
    fail "$actor readiness expired"
}
stop() {
    local actor=$1 pid=${jobs[$1]} deadline=$((SECONDS + 20))
    child_live "$pid" && kill -TERM "$pid" || fail "$actor exited before stop"
    while child_live "$pid"; do
        ((SECONDS < deadline)) || fail "$actor did not stop"
        sleep .1
    done
    unset 'jobs[$actor]'
    wait "$pid" || fail "$actor did not stop cleanly"
    closed "${ports[$actor]}"
}
operator() {
    local label=$1
    shift
    (ulimit -f 262144; exec timeout -k 2s 20s "${clean[@]}" "$forge" "$@") \
        >"$run/$label.out" 2>"$run/$label.err" || fail "$label command failed"
    [[ ! -s $run/$label.err ]] || fail "$label emitted diagnostics"
}
prepare() {
    local actor=$1 pin
    shift
    mkdir -- "$run/$actor"
    operator "prepare-$actor" prepare-member "$@" "$run/$actor"
    pin=$(<"$run/prepare-$actor.out")
    [[ $(wc -l <"$run/prepare-$actor.out") == 1 && $pin =~ ^[0-9a-f]{64}$ &&
       $pin =~ [1-9a-f] && ! ${seen[$pin]+x} ]] || fail "invalid or duplicate pin for $actor"
    pins[$actor]=$pin
    seen[$pin]=1
}
start_cas() {
    start cas disposable-owner "$run/cas" "${ports[cas]}" 1048576 2 16
}
start_frontends() {
    local actor
    for actor in ac0 ac1; do
        start "$actor" disposable-actions "$layout" "${ports[$actor]}" "$run/$actor"
    done
    start edge disposable-edge "$layout" "${ports[edge]}"
}
digest() {
    local hash
    hash=$(sha256sum <"$1") || return 1
    printf '%s\n' "${hash%% *}"
}

# Each output is 384 KiB of one distinct ASCII byte. Three such objects
# exceed the two-object limit.
declare -A hashes=(
    [A]=373172090330ac102438b8da23d86dd1481cbb86f678e6d66740e55dd7fdeb3a
    [B]=068d8ba5af2c379309ddc92d9e7ce106ed641b1add391ae801e969c4e11f5347
    [C]=e54f140853c9bc68d0c4807c19365faa6e492cda28fde73a2152599be25569a2
)
build() {
    local label=$1 variant=$2 upload=$3 reference=$4 changed=$5 expected=$6
    local output_base=$run/base-$1 report=$run/$1-explain.out out grep_status=0
    phase=$label
    printf '%s\n' "$variant" >"$workspace/variant.txt"
    [[ ! -e $output_base && ! -L $output_base ]] || fail "$label would reuse its output base"
    (
        cd -- "$workspace"
        ulimit -f 262144
        exec timeout -k 5s 120s "${clean[@]}" "$bazel" --batch --ignore_all_rc_files \
            --host_jvm_args=-Xmx512m --output_user_root="$run/bazel" --output_base="$output_base" \
            build //:artifact --noenable_bzlmod --repository_disable_download --jobs=1 \
            --color=no --curses=no --noshow_progress --spawn_strategy=local \
            --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
            --remote_cache="grpc://127.0.0.1:${ports[edge]}" --remote_accept_cached \
            --noremote_local_fallback --remote_retries=0 "$upload" --noexperimental_remote_cache_async \
            --noremote_cache_compression --remote_download_outputs=all \
            --execution_log_json_file="$run/$label.json"
    ) >"$run/$label.log" 2>&1 || fail "$label Bazel build failed"
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' \
        "$run/$label.log" || grep_status=$?
    [[ $grep_status == 1 ]] || fail "$label logged a cache or build error"
    out=$(realpath -e -- "$workspace/bazel-bin") || fail "$label has no Bazel output tree"
    [[ $out == "$output_base/"* ]] || fail "$label output escaped the fresh base"
    out=$out/artifact.bin
    [[ -f $out && ! -L $out && $(stat -c '%s' -- "$out") == 393216 &&
       $(digest "$out") == "${hashes[$variant]}" ]] || fail "$label materialized incorrect bytes"

    operator "$label-explain" explain "$run/$reference.json" "$run/$label.json"
    grep -Fxq 'Records before/after: 1/1 | unkeyed: 0/0 | explicitly noncacheable: 0/0' "$report" &&
        grep -Fxq "Keys matched: 1 | changed: $changed | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0" "$report" ||
        fail "$label did not prove the expected action identity comparison"
    if grep -Fxq 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0 | remote executions: 0 | unknown outcomes: 0' "$report"; then
        outcome=hit
    elif grep -Fxq 'After outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0' "$report"; then
        outcome=local
    else
        fail "$label has an unexpected build outcome"
    fi
    [[ $expected == either || $outcome == "$expected" ]] || fail "$label expected $expected, got $outcome"
    printf '%s\t%s\t%s\t%s\t%s\n' "$label" "$variant" "$outcome" 393216 "${hashes[$variant]}" >>"$run/builds.tsv"
}

timeout -k 2s 15s "${clean[@]}" "$bazel" --version >"$run/bazel-version" 2>&1
grep -Fxq 'bazel 7.6.1' "$run/bazel-version" || fail 'expected Bazel 7.6.1'
sha256sum -- "$forge" "$bazel" >"$run/executables.sha256"
: >"$workspace/WORKSPACE"
cat >"$workspace/BUILD.bazel" <<'BUILD'
genrule(
    name = "artifact",
    srcs = ["variant.txt"],
    outs = ["artifact.bin"],
    cmd = "dd if=/dev/zero bs=393216 count=1 status=none | tr '\\000' \"$$(cat $(location variant.txt))\" > $@",
)
BUILD

prepare cas --disposable
prepare ac0
prepare ac1
start_cas
operator layout disposable-turnover-layout "$layout" "${ports[cas]}=${pins[cas]}" \
    "${ports[ac0]}=${pins[ac0]},${ports[ac1]}=${pins[ac1]}"
sha256sum -- "$layout" >"$run/layout.sha256"
for actor in ac0 ac1; do
    operator "bind-$actor" disposable-bind "$layout" "${ports[$actor]}" "$run/$actor"
done
start_frontends

# A hit after each upload proves the result and its exact dependency were
# available before the next edit. Read-only checks cannot refill a miss.
for variant in A B C; do
    changed=1
    [[ $variant != A ]] || changed=0
    build "seed-$variant" "$variant" --remote_upload_local_results seed-A "$changed" local
    build "warm-$variant" "$variant" --noremote_upload_local_results "seed-$variant" 0 hit
done
old_miss=
for variant in A B; do
    build "pressure-$variant" "$variant" --noremote_upload_local_results "seed-$variant" 0 either
    if [[ $outcome == local && -z $old_miss ]]; then old_miss=$variant; fi
done
[[ $old_miss ]] || fail 'both older actions still hit despite the two-object CAS cap'
printf '%s\n' "$old_miss" >"$run/evicted-variant"

phase=restart
stat -c '%d:%i %n' -- "$run"/{cas,ac0,ac1} >"$run/stores.before"
for actor in "${actors[@]}"; do stop "$actor"; done
start_cas
start_frontends
stat -c '%d:%i %n' -- "$run"/{cas,ac0,ac1} >"$run/stores.after"
cmp -s -- "$run/stores.before" "$run/stores.after" || fail 'a store root changed identity'
sha256sum --check --status "$run/layout.sha256" || fail 'the pinned layout changed'
build reopen-miss "$old_miss" --noremote_upload_local_results "seed-$old_miss" 0 local
build reopen-hit C --noremote_upload_local_results seed-C 0 hit

phase=cleanup
for actor in "${actors[@]}"; do stop "$actor"; done
printf 'FORGE_DISPOSABLE_CAS_TURNOVER_PASS %s\n' "$run"
