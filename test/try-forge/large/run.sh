#!/bin/bash
# Opt-in Linux test of the two persistent large-cache launcher modes.
set -euo pipefail
umask 077
export LC_ALL=C CARGO_NET_OFFLINE=true
unset CDPATH

fail() { printf 'large launcher acceptance: %s\n' "$*" >&2; exit 1; }
[[ $# == 0 && $(uname -s) == Linux ]] || fail 'run without arguments on Linux'
fixture=$(cd -- "$(dirname -- "$0")" && pwd -P)
repo=$(cd -- "$fixture/../../.." && pwd -P)
scratch=$(realpath -e -- "${TMPDIR:-/tmp}")
target_dir=${CARGO_TARGET_DIR:-"$repo/native/service/target"}
case $target_dir in /*) ;; *) target_dir=$PWD/$target_dir ;; esac
export CARGO_TARGET_DIR="$target_dir"

bazel=$(command -v -- "${BAZEL:-bazel}") || fail 'set BAZEL to a standalone Bazel 7.6.1 binary'
bazel=$(realpath -e -- "$bazel")
[[ -f $bazel && -x $bazel ]] || fail 'Bazel path is not a regular executable'
magic=$(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]')
[[ $magic == 7f454c46 ]] && grep -aFq 'A-server.jar' "$bazel" ||
    fail 'expected a standalone Linux Bazel executable'

free_kib=$(df -Pk -- "$scratch" | awk 'NR == 2 {print $4}')
[[ $free_kib =~ ^[0-9]+$ ]] && ((free_kib >= 2621440)) ||
    fail 'need 2.5 GiB free in TMPDIR, plus space for the Cargo target'
run=$(mktemp -d "$scratch/forge-large-launcher.XXXXXXXX")
pid=
phase=
router=19092
owners=(19101 19102 19103)
cache='large cache with spaces'
spool='dedicated scratch'
artifact_size=134217728
artifact_sha=bbb10cc5eeae8eb20b4cf6474af9a94c4c1304b87d17eb23a611960db85df43c
companion_sha=3b37dfc249b1f6a13a981414097b13e374ab17df591eecb8f0b71d595e3dcfa5
cleanup() {
    local rc=$? deadline
    trap - EXIT
    trap '' HUP INT TERM
    if [[ -n $pid ]]; then
        kill -TERM -- "-$pid" 2>/dev/null || kill -TERM -- "$pid" 2>/dev/null || :
        deadline=$((SECONDS + 40))
        while kill -0 -- "-$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep 0.2; done
        kill -KILL -- "-$pid" 2>/dev/null || :
        kill -KILL -- "$pid" 2>/dev/null || :
        deadline=$((SECONDS + 2))
        while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep 0.1; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Process %s did not reap after forced shutdown.\n' "$pid" >&2
        else
            wait "$pid" 2>/dev/null || :
        fi
    fi
    if ((rc == 0)); then
        cd /
        if rm -rf -- "$run"; then
            printf 'Large launcher acceptance passed: 128 MiB plus companion, strict reopen and closed listeners.\n'
        else
            rc=1
            printf 'Cannot remove acceptance directory %s.\n' "$run" >&2
        fi
    else
        printf 'Acceptance artifacts retained in %s\n' "$run" >&2
        if [[ -n $phase && -s $phase.stderr ]]; then tail -c 4096 -- "$phase.stderr" >&2; fi
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
cd "$run"
mkdir home tmp project "$spool"
export TMPDIR="$run/tmp"

# Bypass the user's Bazel configuration and shared client caches.
bazel_run() {
    local limit=$1
    shift
    timeout -k 10 "$limit" env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$run/home" TMPDIR="$TMPDIR" \
        "$bazel" --ignore_all_rc_files --batch --host_jvm_args=-Xmx512m "$@"
}
version=$(timeout -k 2 20 env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$run/home" TMPDIR="$TMPDIR" "$bazel" --version)
[[ $version == 'bazel 7.6.1' ]] || fail 'expected Bazel 7.6.1'
host=$(cd "$repo" && rustc -vV | sed -n 's/^host: //p')
[[ $host =~ ^[A-Za-z0-9_-]+$ ]] || fail 'cannot determine Rust host target'
service="$CARGO_TARGET_DIR/$host/release/forge-service"
(cd "$repo" && timeout -k 5 60 rustc --edition 2024 -C opt-level=2 "$fixture/artifact.rs" -o "$run/project/artifactgen")
printf 'workspace(name = "forge_large_launcher")\n' >project/WORKSPACE
cat >project/BUILD <<'BUILD'
genrule(
    name = "fixture",
    outs = ["artifact.bin", "companion.txt"],
    tools = [":artifactgen"],
    cmd = "$(execpath :artifactgen) $(@D)/artifact.bin $(@D)/companion.txt",
)
BUILD
printf '%s  artifact.bin\n%s  companion.txt\n' "$artifact_sha" "$companion_sha" >expected.sha256

spool_id=$(stat -c '%d:%i' -- "$spool")
check_spool() {
    local entry
    [[ -d $spool && ! -L $spool && $(stat -c '%d:%i' -- "$spool") == "$spool_id" ]] ||
        fail 'the private spool directory changed'
    entry=$(find "$spool" -mindepth 1 -maxdepth 1 -print -quit) || fail 'cannot inspect spool'
    [[ -z $entry ]] || fail 'unexpected named entry in the private spool'
}
check_ports() {
    local expected=$1 port result details
    shift
    for port in "$router" "${owners[@]}" "$@"; do
        result=0
        details=$(timeout -k 1 2 /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$port" 2>&1) || result=$?
        case $expected:$result in
            open:0) ;;
            closed:1) [[ $details == *'Connection refused'* ]] || fail "cannot verify closure of $port" ;;
            *) fail "expected loopback port $port to be $expected" ;;
        esac
    done
}
start() {
    local mode=$1 deadline=$((SECONDS + $2)) line expected_policy policy
    phase=$mode
    check_spool
    : >"$phase.stdout"
    # Keep the launcher and any build subprocess in a private group.
    # Forge supervises its serving children once the launcher execs it.
    setsid "$repo/try-forge" "--$mode" "$cache" "$spool" >"$phase.stdout" 2>"$phase.stderr" &
    pid=$!
    while ((SECONDS < deadline)); do
        kill -0 "$pid" 2>/dev/null || fail "$phase exited before readiness"
        if IFS= read -r line <"$phase.stdout"; then
            [[ $line =~ ^127\.0\.0\.1:19092\ inventory=127\.0\.0\.1:([1-9][0-9]{0,4})$ ]] ||
                fail "$phase returned unexpected readiness"
            inventory=${BASH_REMATCH[1]}
            ((inventory <= 65535 && inventory != router && (inventory < 19101 || inventory > 19103))) ||
                fail 'invalid inventory port'
            [[ $(wc -l <"$phase.stdout") == 1 && $(stat -c %a -- "$cache") == 700 ]] ||
                fail 'expected one readiness line and a private cache root'
            check_ports open "$inventory"
            if [[ $mode == new-large-cache ]]; then
                expected_policy=FORGE_LOCAL_CREATE_NEW=1
            else
                expected_policy=FORGE_REQUIRE_EXISTING_STORE=1
            fi
            for policy in FORGE_MIRROR_ACKS=2 "FORGE_CLUSTER_SPOOL_DIR=$run/$spool" "$expected_policy"; do
                tr '\0' '\n' <"/proc/$pid/environ" | grep -Fx -- "$policy" >/dev/null ||
                    fail "$phase missing $policy"
            done
            return
        fi
        sleep 0.2
    done
    fail "$phase readiness deadline expired"
}
stop() {
    local deadline=$((SECONDS + 40))
    kill -TERM "$pid"
    while kill -0 "$pid" 2>/dev/null; do
        ((SECONDS < deadline)) || fail "$phase shutdown deadline expired"
        sleep 0.2
    done
    wait "$pid" || fail "$phase shutdown failed"
    if kill -0 -- "-$pid" 2>/dev/null; then fail "$phase left a process group"; fi
    pid=
    check_ports closed "$inventory"
    check_spool
}
refuse() {
    local label=$1 diagnostic=$2 result=0
    shift 2
    timeout -k 5 90 "$repo/try-forge" "$@" >"$label.stdout" 2>"$label.stderr" || result=$?
    ((result > 0 && result < 124)) && [[ ! -s $label.stdout ]] &&
        grep -Eq -- "$diagnostic" "$label.stderr" ||
        fail "$label did not fail closed, see $label.stderr"
    check_ports closed
}

lookup() {
    local label=$1 copies=$2 size=$3 receipt="$1.http"
    timeout -k 2 12 /bin/bash -ec '
        exec 3<>/dev/tcp/127.0.0.1/"$1"
        printf "GET /api/lookup?hash=%s HTTP/1.1\r\nHost: 127.0.0.1:%s\r\nConnection: close\r\n\r\n" "$2" "$1" >&3
        head -c 65537 <&3
    ' bash "$inventory" "$artifact_sha" >"$receipt"
    [[ $(wc -c <"$receipt") -le 65536 ]] &&
        head -n 1 "$receipt" | tr -d '\r' | grep -Fx 'HTTP/1.1 200 OK' >/dev/null &&
        grep -Fq '"available":[true,true,true]' "$receipt" &&
        grep -Fq '"complete":true' "$receipt" &&
        grep -Fq '"hash":"'"$artifact_sha"'"' "$receipt" &&
        grep -Fq '"copies":['"$copies"']' "$receipt" &&
        grep -Eq '"size":'"$size"'[,}]' "$receipt" ||
        fail "$label inventory did not match, see $receipt"
}
build() {
    local sample=$1 uploads=$2 output sibling
    [[ ! -e $sample && ! -L $sample ]] || fail "used Bazel output base $sample"
    (
        cd project
        bazel_run 240 --output_user_root="$run/bazel-user" --output_base="$run/$sample" build \
            --noenable_bzlmod --repository_disable_download --jobs=1 --noshow_progress --color=no \
            --remote_cache="grpc://127.0.0.1:$router" "$uploads" --noremote_cache_compression \
            --noexperimental_remote_cache_async --remote_download_outputs=all \
            --execution_log_json_file="$run/$sample.json" //:fixture
    ) >"$sample.log" 2>&1 || fail "$sample Bazel build failed, see $sample.log"
    output=$(realpath -e -- project/bazel-bin/artifact.bin)
    sibling=$(realpath -e -- project/bazel-bin/companion.txt)
    [[ $output == "$run/$sample/"* && $sibling == "${output%/*}/companion.txt" ]] ||
        fail "$sample did not materialize both outputs in its fresh base"
    [[ $(stat -c %s -- "$output") == "$artifact_size" && $(stat -c %s -- "$sibling") == 31 ]] ||
        fail "$sample output sizes differ"
    (cd "${output%/*}" && sha256sum -c "$run/expected.sha256") >"$sample.digests" ||
        fail "$sample output hashes differ"
}
check_build_log() {
    if grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' "$1.log" >&2; then
        fail "$1 Bazel reported a cache or build error"
    fi
}
verify_hit() {
    local before=$1 after=$2
    timeout -k 2 12 "$service" explain "$before.json" "$after.json" >"$after.explain"
    grep -Eq '^Records before/after: 1/1 ' "$after.explain" &&
        grep -Fxq 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0 | remote executions: 0 | unknown outcomes: 0' "$after.explain" ||
        fail "$after did not record exactly one remote hit and zero fallbacks"
    if [[ $before == cold ]]; then
        grep -Fxq 'Before outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0' "$after.explain" ||
            fail 'expected one local cold execution'
    fi
    printf '%s: one remote hit, zero local executions, both output hashes verified.\n' "$after"
}

check_ports closed
refuse missing-spool-new '^try-forge: spool must be an existing real directory:' \
    --new-large-cache "$cache" 'missing scratch'
[[ ! -e $cache && ! -L $cache && ! -e 'missing scratch' && ! -L 'missing scratch' ]] ||
    fail 'missing spool initialized a path'

start new-large-cache 900
lookup before-seed false,false,false null
build cold --remote_upload_local_results
# This 128 MiB digest exceeds the 3 MiB batch budget. The only writer was
# Bazel and all three entries must appear after its synchronous upload.
lookup after-seed true,true,true "$artifact_size"
check_build_log cold
build warm --noremote_upload_local_results
check_build_log warm
verify_hit cold warm
stop

find "$cache" -printf '%y %D %i %m %s %T@ %C@ %p\n' | sort >cache.before
refuse missing-spool-resume '^try-forge: spool must be an existing real directory:' \
    --resume-large-cache "$cache" 'missing scratch'
[[ ! -e 'missing scratch' && ! -L 'missing scratch' ]] || fail 'resume created scratch'
refuse wrong-profile '^local-cluster:.*different index format' --resume-cache "$cache"
find "$cache" -printf '%y %D %i %m %s %T@ %C@ %p\n' | sort >cache.after
cmp -s cache.before cache.after || fail 'refused reopen changed the cache volume'

start resume-large-cache 90
lookup before-reopened-build true,true,true "$artifact_size"
build reopened --noremote_upload_local_results
check_build_log reopened
verify_hit warm reopened
stop
