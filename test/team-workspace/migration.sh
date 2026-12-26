#!/usr/bin/env bash
# Real partial-warm migration across two private Linux loopback caches.
set -euo pipefail
set +m
export LC_ALL=C
umask 077
unset CDPATH

usage() {
    printf 'usage: %s --disposable BAZEL RUSTC FORGE_SERVICE SCRATCH_PARENT\n' "$0"
}
fail() { printf 'workspace migration failed: %s\n' "$*" >&2; exit 1; }

if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
[[ $# == 5 && $1 == --disposable ]] || { usage >&2; exit 2; }
[[ $(uname -s) == Linux && -r /proc/self/stat ]] || fail 'expected Linux with procfs'
for binary in "$2" "$3" "$4"; do
    [[ $binary == /* && -f $binary && -x $binary ]] || fail 'expected absolute executable paths'
done
[[ $5 == /* && -d $5 && ! -L $5 && -O $5 ]] || fail 'expected an owned absolute scratch directory'
bazel=$(realpath -e -- "$2")
rustc=$(realpath -e -- "$3")
forge=$(realpath -e -- "$4")
parent=$(realpath -e -- "$5")
free=$(df -Pk -- "$parent" | awk 'END {print $4}')
[[ $free =~ ^[0-9]+$ && $free -ge 2097152 ]] || fail 'need 2 GiB of free scratch'
fixture=$(cd -- "$(dirname -- "$0")" && pwd -P)
run=$(mktemp -d -- "$parent/forge-workspace-migration.XXXXXXXX")
mkdir -- "$run/"{home,tmp,existing,destination}
clean=(env -i HOME="$run/home" TMPDIR="$run/tmp" PATH=/usr/bin:/bin LC_ALL=C)
declare -A owners
phase=setup

signal_group() { kill "-$1" -- "-$2" 2>/dev/null || kill "-$1" -- "$2" 2>/dev/null || :; }
owner_live() { kill -0 -- "$1" 2>/dev/null || kill -0 -- "-$1" 2>/dev/null; }

cleanup() {
    local code=$? pid deadline deadline_after_kill
    trap - EXIT
    trap '' INT TERM HUP
    for pid in "${owners[@]}"; do signal_group TERM "$pid"; done
    deadline=$((SECONDS + 10))
    for pid in "${owners[@]}"; do
        while owner_live "$pid" && ((SECONDS < deadline)); do sleep .05; done
        if owner_live "$pid"; then
            code=1
            signal_group KILL "$pid"
        fi
        deadline_after_kill=$((SECONDS + 3))
        while owner_live "$pid" && ((SECONDS < deadline_after_kill)); do sleep .05; done
        if owner_live "$pid"; then
            printf 'Owner group %s did not exit after SIGKILL.\n' "$pid" >&2
        else
            wait "$pid" || :
        fi
    done
    if ((code)); then printf 'Stopped in phase %s.\n' "$phase" >&2; fi
    printf 'Migration evidence retained at %s\n' "$run"
    exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

start_owner() {
    local slot=$1 ready deadline=$((SECONDS + 20))
    (
        ulimit -f 131072
        exec setsid "${clean[@]}" TOKIO_WORKER_THREADS=2 FORGE_MAX_BYTES=67108864 \
            FORGE_MAX_OBJECTS=256 FORGE_MAX_PARTS=4096 "$forge" "$run/$slot" 0
    ) >"$run/$slot.stdout" 2>"$run/$slot.stderr" &
    owners[$slot]=$!
    until IFS= read -r ready <"$run/$slot.stdout"; do
        owner_live "${owners[$slot]}" && ((SECONDS < deadline)) || fail "$slot did not become ready"
        sleep .05
    done
    [[ $ready =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ && ${BASH_REMATCH[1]} -le 65535 ]] ||
        fail "$slot gave invalid readiness"
    url="grpc://$ready"
}

stop_owner() {
    local slot=$1 pid=${owners[$1]} deadline=$((SECONDS + 15))
    owner_live "$pid" || fail "$slot exited before the test stopped it"
    signal_group TERM "$pid"
    while owner_live "$pid"; do
        ((SECONDS < deadline)) || fail "$slot did not stop cleanly"
        sleep .05
    done
    unset 'owners[$slot]'
    wait "$pid" || fail "$slot exited unsuccessfully"
}

store_fingerprint() (
    cd -- "$run/$1"
    # Reads may update atime. Keep identity, size, mtime, ctime and contents.
    stat -c '%n %d:%i %s %y %z' payload.v1.seg index.v1.redb
    timeout -k 2s 20s sha256sum -- payload.v1.seg index.v1.redb
)

bounded() {
    [[ -f $1 && ! -L $1 && $(stat -c %s -- "$1") -le $2 ]] ||
        fail "missing, linked, or oversized ${1##*/}"
}

# Reuse the original fixture's staging, exact artifact oracle and verification.
# Its unique run ID and compiler receipt stay fixed in every migration phase.
phase=reference
start_owner existing
previous=$url
reference_started=$SECONDS
(
    ulimit -f 262144
    exec "${clean[@]}" FORGE_WORKSPACE_MANAGED=1 timeout -k 8s 340s /bin/bash \
        "$fixture/run.sh" --disposable-cache "$previous" "$bazel" "$rustc" "$forge" "$run"
) >"$run/reference.log" 2>&1 || fail 'reference workspace rehearsal failed'
printf '%s\n' "$((SECONDS - reference_started))" >"$run/reference.seconds"
bounded "$run/reference.log" $((1024 * 1024))
shopt -s nullglob
prior_runs=("$run"/forge-team-workspace.*)
[[ ${#prior_runs[@]} == 1 ]] || fail 'expected one reference workspace'
work=${prior_runs[0]}
evidence=$work/evidence
[[ -d $evidence && ! -L $evidence && -d $work/workspace && ! -L $work/workspace ]] ||
    fail 'reference workspace is incomplete'
bounded "$evidence/cold.json" $((1024 * 1024))
bounded "$evidence/warm.json" $((1024 * 1024))
bounded "$evidence/warm.hashes" 4096
# The reference rehearsal ends with one deliberately changed snapshot. Restore
# the exact original fixture input used by its cold and warm phases.
cmp -s "$work/workspace/fixtures/after.stat" \
    <(printf '%s\n' '2 0 103 24 4 0 214 35 0 44 60 4 5 6 7 10 11') ||
    fail 'reference edit differs from the staged fixture'
printf '%s\n' '2 0 103 24 4 0 210 35 0 44 60 4 5 6 7 10 11' >"$work/workspace/fixtures/after.stat"
store_fingerprint existing >"$run/existing.before"
build_env=(env -i HOME="$work/home" TMPDIR="$work/tmp" PATH=/usr/bin:/bin LC_ALL=C)
all_outputs=(
    capacity.bin capacity.tests.bin cutover.bin cutover.tests.bin disk.bin disk.tests.bin
    capacity.tests.ok cutover.tests.ok disk.tests.ok
    capacity.report cutover.report disk.report release.report
)
seed_outputs=(capacity.bin capacity.tests.bin capacity.tests.ok capacity.report)

build() {
    local name=$1 endpoint=$2 target=$3 accept=$4 upload=$5 fallback=$6 budget=$7
    local started=$SECONDS statuses
    phase=$name
    build_exit=0
    (
        cd -- "$work/workspace" || exit 125
        ulimit -f 262144 || exit 125
        timeout -k 5s "$budget" "${build_env[@]}" "$bazel" --batch --ignore_all_rc_files \
            --host_jvm_args=-Xmx512m --output_user_root="$work/bazel" --output_base="$work/base-$name" \
            build "$target" --noenable_bzlmod --repository_disable_download --jobs=2 --local_resources=cpu=2 \
            --color=no --curses=no --remote_cache="$endpoint" --remote_instance_name= \
            --remote_executor= --disk_cache= "$accept" "$upload" "$fallback" \
            --noexperimental_remote_cache_async --noremote_cache_compression --remote_download_outputs=all \
            --action_env="RUSTC=$rustc" --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
            --execution_log_json_file="$run/$name.json" 2>&1 |
            head -c $((1024 * 1024 + 1))
        statuses=("${PIPESTATUS[@]}")
        ((statuses[1] == 0)) || exit 125
        exit "${statuses[0]}"
    ) >"$run/$name.log" || build_exit=$?
    bounded "$run/$name.log" $((1024 * 1024))
    if [[ -e $run/$name.json || -L $run/$name.json ]]; then
        bounded "$run/$name.json" $((1024 * 1024))
    fi
    printf '%s\n' "$build_exit" >"$run/$name.exit"
    printf '%s\n' "$((SECONDS - started))" >"$run/$name.seconds"
}

outputs() (
    local name=$1 bin path hash
    shift
    cd -- "$work/workspace"
    bin=$(realpath -e -- bazel-bin) || fail "$name: no materialized output directory"
    [[ ${bin#"$work/base-$name/"} != "$bin" ]] || fail "$name: stale output base"
    path=${bin#"$work/base-$name/"}
    [[ $path =~ ^execroot/[a-zA-Z0-9_+-]+/bazel-out/[a-zA-Z0-9_+-]+-fastbuild/bin$ ]] ||
        fail "$name: unexpected output directory"
    cd -- "$bin"
    for path in "$@"; do
        bounded "$path" $((8 * 1024 * 1024))
        hash=$(sha256sum -- "./$path")
        grep -Fxq -- "$hash" "$evidence/warm.hashes" || fail "$name: wrong bytes for $path"
        printf '%s\n' "$hash"
    done
)

explain() {
    local name=$1
    shift
    timeout -k 2s 10s "${clean[@]}" "$forge" explain "$@" >"$run/$name.report" ||
        fail "$name: Forge explanation failed"
    bounded "$run/$name.report" $((64 * 1024))
}

check_build() {
    local name=$1 hits=$2 local_builds=$3 records=$(( $2 + $3 ))
    shift 3
    ((build_exit == 0)) || fail "$name: Bazel exited $build_exit"
    if grep -Eiq 'warning:.*(cache|rpc|upload|remote)|fallback.*local|local.*fallback|falling back to local|error:|fatal:' "$run/$name.log"; then
        fail "$name: unexpected cache warning or build error"
    fi
    bounded "$run/$name.json" $((1024 * 1024))
    outputs "$name" "$@" >"$run/$name.hashes"
    explain "$name" "$evidence/cold.json" "$run/$name.json"
    grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $local_builds | remote executions: 0 | unknown outcomes: 0" "$run/$name.report" ||
        fail "$name: incorrect remote/local outcomes"
    grep -Fxq "Records before/after: 13/$records | unkeyed: 0/0 | explicitly noncacheable: 0/0" "$run/$name.report" ||
        fail "$name: unexpected log coverage"
    grep -Fxq "Keys matched: $records | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: $((13 - records)) | after only: 0" "$run/$name.report" ||
        fail "$name: action inputs differ from reference"
}

check_canary_hit_roster() {
    local value hits expected
    # Comparing to local cold spawns emits all 13 detail rows. Extract the
    # after-side remote hits for the four exact outputs, even if a spawn
    # lacks a positive duration and earns no weighted credit.
    grep -Fxq 'Detail rows omitted: 0' "$run/canary.report" || fail 'canary details truncated'
    hits=$(sed -nE 's/^"\/\/:[^"]+" "[^"]+" outputs "[^"]*\/([^"/]+)": .* → \[runner=remote cache hit, cacheable=yes, logged cacheHit=true\]$/\1/p'         "$run/canary.report" | sort)
    expected=$(printf '%s\n' "${seed_outputs[@]}" | sort)
    [[ $hits == "$expected" ]] || fail 'canary hits differ from the four seeded outputs'
}

phase=destination-start
start_owner destination
destination=$url
[[ $destination != "$previous" ]] || fail 'same cache endpoint'
build seed "$destination" //:capacity --noremote_accept_cached --remote_upload_local_results --noremote_local_fallback 75s
check_build seed 0 4 "${seed_outputs[@]}"
store_fingerprint destination >"$run/destination.before"

build canary "$destination" //:reports --remote_accept_cached --noremote_upload_local_results --noremote_local_fallback 75s
check_build canary 4 9 "${all_outputs[@]}"
store_fingerprint destination >"$run/destination.after"
cmp -s "$run/destination.before" "$run/destination.after" || fail 'read-only canary changed the destination'
check_canary_hit_roster
# Retain weighted reuse separately from the exact per-action acceptance
# above. The weighted tool credits only eligible timed local reference rows.
explain paired-full --weighted-compare "$evidence/cold.json" "$evidence/warm.json" "$run/canary.json"

phase=destination-stop
stop_owner destination
port=${destination##*:}
probe_exit=0
timeout -k 1s 3s /bin/bash -c 'exec 3<>"/dev/tcp/127.0.0.1/$1"' _ "$port" \
    >"$run/destination-closed.log" 2>&1 || probe_exit=$?
[[ $probe_exit == 1 ]] && grep -Fq 'Connection refused' "$run/destination-closed.log" ||
    fail 'could not prove the stopped destination refused new connections'

build outage "$destination" //:reports --remote_accept_cached --noremote_upload_local_results --remote_local_fallback 45s
fallback=bazel-error
local_actions=null
if ((build_exit == 0)); then
    bounded "$run/outage.json" $((1024 * 1024))
    outputs outage "${all_outputs[@]}" >"$run/outage.hashes"
    explain outage "$evidence/cold.json" "$run/outage.json"
    grep -Fxq 'After outcomes | remote hits: 0 | disk hits: 0 | local executions: 13 | remote executions: 0 | unknown outcomes: 0' "$run/outage.report" ||
        fail 'successful outage build did not execute all actions locally'
    grep -Fxq 'Keys matched: 13 | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0' "$run/outage.report" ||
        fail 'outage build action identities changed'
    fallback=local-completed
    local_actions=13
elif ((build_exit < 124)); then
    grep -Eiq 'UNAVAILABLE|connection refused|failed to connect' "$run/outage.log" ||
        fail 'Bazel error lacked a remote connection failure'
    if [[ -s $run/outage.json ]]; then
        if timeout -k 2s 10s "${clean[@]}" "$forge" explain "$evidence/cold.json" "$run/outage.json" \
            >"$run/outage.report" 2>"$run/outage.explain.err"; then
            bounded "$run/outage.report" $((64 * 1024))
            outcomes=$(sed -n 's/^After outcomes | //p' "$run/outage.report")
            if [[ $outcomes =~ ^remote\ hits:\ 0\ \|\ disk\ hits:\ 0\ \|\ local\ executions:\ (0|[1-9][0-9]*)\ \|\ remote\ executions:\ 0\ \|\ unknown\ outcomes:\ (0|[1-9][0-9]*)$ ]]; then
                local_actions=${BASH_REMATCH[1]}
                ((local_actions <= 13)) || fail 'unexpected outage local execution count'
                if ((local_actions > 0)); then fallback=bazel-error-after-local-execution; fi
            else
                fail 'closed destination reported an unexplained cache or execution outcome'
            fi
        fi
    fi
else
    fail "outage probe timed out, was interrupted, or exceeded its capture: $build_exit"
fi
printf '{"outcome":"%s","bazel_exit":%s,"observed_local_actions":%s}\n' \
    "$fallback" "$build_exit" "$local_actions" >"$run/outage-verdict.json"

build rollback "$previous" //:reports --remote_accept_cached --noremote_upload_local_results --noremote_local_fallback 75s
check_build rollback 13 0 "${all_outputs[@]}"
store_fingerprint existing >"$run/existing.after"
cmp -s "$run/existing.before" "$run/existing.after" || fail 'the previous cache changed after migration began'
stop_owner existing
phase=complete
printf '%s\n' 'FORGE_WORKSPACE_PARTIAL_MIGRATION_PASS baseline_hits=13 candidate_hits=4 candidate_local=9 rollback_hits=13'
